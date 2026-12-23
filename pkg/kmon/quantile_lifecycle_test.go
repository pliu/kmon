package kmon

import (
	"context"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/pliu/kmon/internal/stats"
	"github.com/pliu/kmon/pkg/config"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestQuantileLifecycle(t *testing.T) {
	t.Run("withdraw during refresh and shrink", func(t *testing.T) { testQuantileHandoff(t, 2) })
	t.Run("withdraw after refresh and replace in place", func(t *testing.T) { testQuantileHandoff(t, 3) })
	t.Run("withdraw before start", testQuantilePreStartWithdrawal)
	t.Run("standalone cancellation before close", testQuantileStop)
	for _, phase := range []string{"before start", "during warmup", "before first tick"} {
		t.Run(phase, func(t *testing.T) { testEarlyQuantileStop(t, phase) })
	}
	t.Run("last live writer owns each pair", testQuantileOwnership)
}

func standaloneQuantiles(t *testing.T) (*monitorHarness, *manualClock, *controlledQuantileTicker) {
	t.Helper()
	client := newProbeClient()
	client.holdCallbacks()
	m := NewMonitorWithClients(client, "source", client, "standalone", 1, time.Hour, time.Minute, false)
	t.Cleanup(m.retireGauges)
	warming, timer := controlWarmup(t, m)
	ctx, cancel := context.WithCancel(context.Background())
	h := &monitorHarness{
		monitor: m, producer: client, consumer: client, warming: warming, timer: timer, ctx: ctx, cancel: cancel,
	}
	return h, useQuantileClock(m), controlQuantileTicker(m)
}

func testQuantileStop(t *testing.T) {
	h, clock, ticker := standaloneQuantiles(t)
	m := h.monitor
	closing, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	h.producer.onClose = func() {
		close(closing)
		<-release
	}

	_, counts := gatherMeasurements(t)
	done := h.start(t)
	require.Equal(t, 3*time.Second, await(t, h.warming))
	require.Zero(t, gatherProcessMetrics(t).present, "standalone warmup")
	initial := await(t, h.producer.probes)
	initial.complete(&initial.record, kgo.ErrMaxBuffered)
	counts[counterSeries{produceFailureMetric, "0"}]++
	require.Empty(t, ticker.started)

	clock.advance(t, 3*time.Second)
	h.timer.Reset(0)
	await(t, h.consumer.polling)
	require.Equal(t, time.Second, await(t, ticker.started))
	m.publishProbe(h.ctx, 0)
	probe := await(t, h.producer.probes)
	probe.complete(&probe.record, nil)
	probe.record.Timestamp = wireTime(t, probe).Add(-2 * time.Millisecond)
	clock.advance(t, 5*time.Millisecond)
	h.consumer.sendFetches(t, kgo.Fetches{namedFetch("source",
		kgo.FetchPartition{Partition: 0, Records: []*kgo.Record{&probe.record}},
		kgo.FetchPartition{Partition: 0, Err: kerr.RequestTimedOut},
	)})
	await(t, h.consumer.polling)
	counts[counterSeries{producedMetric, "0"}]++
	counts[counterSeries{consumedMetric, "0"}]++
	counts[counterSeries{consumeFailureMetric, "0"}]++
	requireMeasurements(t, latencyGauges{}, counts)

	want := latencyGauges{}
	want.pair(ackMetric, "0", 0, 0)
	want.pair(p2bMetric, "0", -2, -2)
	want.pair(b2cMetric, "0", 7, 7)
	want.pair(e2eMetric, "0", 5, 5)
	ticker.tick(t, clock.Now())
	// The unbuffered ticker can only accept another tick after the first
	// pass finishes. The windows are unchanged for this second pass.
	ticker.tick(t, clock.Now())
	requireMeasurements(t, want, counts)

	h.cancel()
	await(t, closing)
	await(t, ticker.stopped)
	requireRetired(t, m)
	requireMeasurements(t, latencyGauges{}, counts)
	unblock()
	await(t, done)
	h.producer.requireClosed(t, [3]int{2})
	requireMeasurements(t, latencyGauges{}, counts)
}

func testEarlyQuantileStop(t *testing.T, phase string) {
	h, _, ticker := standaloneQuantiles(t)
	_, counts := gatherMeasurements(t)
	var calls [3]int
	if phase == "before start" {
		h.cancel()
	}
	done := h.start(t)
	if phase != "before start" {
		require.Equal(t, 3*time.Second, await(t, h.warming))
		await(t, h.producer.probes)
		calls[0]++
	}
	if phase == "before first tick" {
		h.timer.Reset(0)
		await(t, h.consumer.polling)
		require.Equal(t, time.Second, await(t, ticker.started))
	}
	h.cancel()
	await(t, done)
	if phase == "before first tick" {
		await(t, ticker.stopped)
	}
	require.Empty(t, ticker.started)
	require.Empty(t, h.warming)
	h.producer.requireClosed(t, calls)
	requireRetired(t, h.monitor)
	// Early teardown permanently disallows publication even with a fresh context.
	h.monitor.producerAckStats[0].Add(1)
	h.monitor.refreshQuantiles(context.Background())
	requireMeasurements(t, latencyGauges{}, counts)
}

func testQuantileOwnership(t *testing.T) {
	_, counts := gatherMeasurements(t)
	first := NewMonitorWithClients(nil, "source", nil, "first", 2, time.Hour, time.Minute, false)
	clock := useQuantileClock(first)
	ctx, stopFirst := startTestPublisher(t, first)
	first.producerAckStats[0].Add(10)
	clock.advance(t, time.Second)
	first.producerAckStats[1].Add(11)
	first.e2eStats[0].Add(12)
	first.e2eStats[1].Add(13)
	first.refreshQuantiles(ctx)
	want := latencyGauges{}
	want.pair(ackMetric, "0", 10, 10)
	want.pair(ackMetric, "1", 11, 11)
	want.pair(e2eMetric, "0", 12, 12)
	want.pair(e2eMetric, "1", 13, 13)
	requireMeasurements(t, want, counts)

	second := NewMonitorWithClients(nil, "source", nil, "second", 1, time.Hour, time.Minute, false)
	secondClock := useQuantileClock(second)
	live, stopSecond := startTestPublisher(t, second)
	for _, sample := range []int64{21, 22, 23, 24, 29} {
		second.producerAckStats[0].Add(sample)
	}
	cancelled, cancel := context.WithCancel(live)
	cancel()
	second.refreshQuantiles(cancelled)
	requireMeasurements(t, want, counts)
	second.refreshQuantiles(live)
	want.pair(ackMetric, "0", 23, 24)
	requireMeasurements(t, want, counts)
	first.refreshQuantiles(cancelled)
	requireMeasurements(t, want, counts)

	// Only the pair now owned by the second writer has expired on the first.
	clock.advance(t, 5*time.Second)
	first.refreshQuantiles(ctx)
	requireMeasurements(t, want, counts)

	// A cancelled refresh cannot delete a pair even if it owns it.
	secondClock.advance(t, 6*time.Second)
	second.refreshQuantiles(cancelled)
	requireMeasurements(t, want, counts)

	// Either child may already be absent when its owner stops.
	require.True(t, ProducerAckLatencyQuantile.DeleteLabelValues("1", "p50"))
	require.True(t, E2EMessageLatencyQuantile.DeleteLabelValues("0", "p99"))
	stopFirst()
	requireRetired(t, first)
	remaining := latencyGauges{}
	remaining.pair(ackMetric, "0", 23, 24)
	requireMeasurements(t, remaining, counts)
	first.retireGauges()
	first.refreshQuantiles(context.Background())
	requireMeasurements(t, remaining, counts)

	stopSecond()
	requireRetired(t, second)
	requireMeasurements(t, latencyGauges{}, counts)
	gaugesMu.Lock()
	defer gaugesMu.Unlock()
	require.Empty(t, quantileOwners)
}

// Only the selected window uses this clock. The test arms it once, after
// all probe callbacks and fetches have finished inserting their samples.
type pausedWindowClock struct {
	*manualClock
	arm, entered, release chan struct{}
}

func (c *pausedWindowClock) Now() time.Time {
	select {
	case <-c.arm:
		close(c.entered)
		<-c.release
	default:
	}
	return c.manualClock.Now()
}

type managedQuantiles struct {
	m       *Monitor
	client  *probeClient
	clock   *manualClock
	ticker  *controlledQuantileTicker
	closing chan struct{}
	calls   [3]int
}

func installQuantiles(t *testing.T, k *KMon, id string, partitions int, pause *pausedWindowClock, holdClose <-chan struct{}, counts messageCounters) *managedQuantiles {
	t.Helper()
	client := newProbeClient()
	client.holdCallbacks()
	h := &managedQuantiles{client: client, closing: make(chan struct{})}
	client.onClose = func() {
		close(h.closing)
		if holdClose != nil {
			<-holdClose
		}
	}
	var warming <-chan time.Duration
	var timer *time.Timer
	k.newMonitor = func(_ *config.KMonConfig, n int) (*Monitor, error) {
		m := NewMonitorWithClients(client, "source", client, id, n, time.Hour, 5*time.Second, false)
		h.m = m
		h.clock = useQuantileClock(m)
		if pause != nil {
			pause.manualClock = h.clock
			m.producerAckStats[0] = stats.NewStatsWithClock(5*time.Second, pause)
		}
		h.ticker = controlQuantileTicker(m)
		warming, timer = controlWarmup(t, m)
		return m, nil
	}
	k.doneReconcilingCallback(partitions)
	require.Same(t, h.m, k.currentMonitor())
	require.Equal(t, 3*time.Second, await(t, warming))
	require.Equal(t, 1.0, gatherProcessMetrics(t).present, "managed warmup")
	requireFreshness(t, make([]float64, partitions)...)
	requireMeasurements(t, latencyGauges{}, counts)
	for p, probe := range client.takeProbes(t, partitions) {
		probe.complete(&probe.record, kgo.ErrMaxBuffered)
		counts[counterSeries{produceFailureMetric, strconv.Itoa(p)}]++
		h.calls[p]++
	}
	h.clock.advance(t, 3*time.Second)
	timer.Reset(0)
	await(t, client.polling)
	require.Equal(t, time.Second, await(t, h.ticker.started))
	return h
}

// Send one successful probe per partition and include a fetch error for
// each in the same poll. The next poll leaves the windows idle for refresh.
func (h *managedQuantiles) publish(t *testing.T, base int, counts messageCounters) latencyGauges {
	t.Helper()
	want := latencyGauges{}
	for p := range h.m.partitions {
		h.m.publishProbe(h.m.parent, p)
		probe := await(t, h.client.probes)
		await(t, probe.returned)
		h.calls[p]++
		n := base + p
		h.clock.advance(t, time.Duration(n)*time.Millisecond)
		probe.complete(&probe.record, nil)
		probe.record.Timestamp = wireTime(t, probe).Add(time.Duration(2*n) * time.Millisecond)
		h.clock.advance(t, time.Duration(4*n)*time.Millisecond)
		h.client.sendFetches(t, kgo.Fetches{namedFetch("source",
			kgo.FetchPartition{Partition: int32(p), Records: []*kgo.Record{&probe.record}},
			kgo.FetchPartition{Partition: int32(p), Err: kerr.RequestTimedOut},
		)})
		await(t, h.client.polling)
		label := strconv.Itoa(p)
		for _, name := range []string{producedMetric, consumedMetric, consumeFailureMetric} {
			counts[counterSeries{name, label}]++
		}
		for name, value := range map[string]int{ackMetric: n, p2bMetric: 2 * n, b2cMetric: 3 * n, e2eMetric: 5 * n} {
			want.pair(name, label, float64(value), float64(value))
		}
	}
	h.m.refreshQuantiles(h.m.parent)
	requireMeasurements(t, want, counts)
	return want
}

func testQuantileHandoff(t *testing.T, nextPartitions int) {
	causes := gatherFailureCauses(t)
	ctx, cancel := context.WithCancel(context.Background())
	k := &KMon{rootCtx: ctx, topicManager: &TopicManager{}}
	t.Cleanup(func() {
		cancel()
		runPromptly(t, k.monitorWG.Wait)
	})

	_, counts := gatherMeasurements(t)
	pause := &pausedWindowClock{arm: make(chan struct{}, 1), entered: make(chan struct{}), release: make(chan struct{})}
	resume := sync.OnceFunc(func() { close(pause.release) })
	defer resume()
	a := installQuantiles(t, k, "A", 3, pause, nil, counts)
	// Each installation fails one warmup callback per physical partition.
	failures := failureSnapshot{0: {callbackErrors: 1}, 1: {callbackErrors: 1}, 2: {callbackErrors: 1}}
	causes.check(t, a.m, failures)
	a.publish(t, 10, counts)
	if nextPartitions < a.m.partitions {
		pause.arm <- struct{}{}
		a.ticker.tick(t, a.clock.Now())
		await(t, pause.entered)
	}

	// Stop also retires gauges. Hold cancellation so it cannot mask a
	// missing cleanup in the callback, even when the refresh has finished.
	childCancel := k.monitorCancelFunc
	beforeCancel := make(chan *Monitor, 1)
	forward := make(chan struct{})
	allowCancel := sync.OnceFunc(func() { close(forward) })
	k.monitorCancelFunc = func() {
		beforeCancel <- k.currentMonitor()
		<-forward
		childCancel()
	}
	withdrawn := make(chan struct{})
	t.Cleanup(func() {
		allowCancel()
		await(t, withdrawn)
	})
	go func() {
		defer close(withdrawn)
		k.topicManager.reconcileMu.Lock()
		defer k.topicManager.reconcileMu.Unlock()
		k.changeDetectedCallback()
	}()
	require.Nil(t, await(t, beforeCancel))
	require.Zero(t, gatherProcessMetrics(t).present)
	requireFreshness(t)
	requireMeasurements(t, latencyGauges{}, counts)
	requireRetired(t, a.m)
	allowCancel()
	await(t, withdrawn)
	require.Nil(t, k.currentMonitor())
	require.Nil(t, k.monitorCancelFunc)
	requireMeasurements(t, latencyGauges{}, counts)
	causes.check(t, a.m, failures)

	releaseClose := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(releaseClose) })
	defer unblock()
	b := installQuantiles(t, k, "B", nextPartitions, nil, releaseClose, counts)
	for p := range nextPartitions {
		failures[p] = causeCounts{callbackErrors: 2}
	}
	causes.check(t, b.m, failures)
	want := b.publish(t, 30, counts)
	resume()
	await(t, a.closing)
	await(t, a.ticker.stopped)
	requireMeasurements(t, want, counts)

	live := context.Background()
	a.m.commitQuantiles(live, ProducerAckLatencyQuantile, "0", []int64{1, 2}, true)
	requireMeasurements(t, want, counts)
	a.m.commitQuantiles(live, ProducerAckLatencyQuantile, "2", []int64{3, 4}, true)
	requireMeasurements(t, want, counts)
	a.m.commitQuantiles(live, ProducerAckLatencyQuantile, "0", nil, false)
	requireMeasurements(t, want, counts)
	a.m.retireGauges()
	require.Equal(t, 1.0, gatherProcessMetrics(t).present)
	requireMeasurements(t, want, counts)

	b.clock.advance(t, 6*time.Second)
	b.m.refreshQuantiles(b.m.parent)
	requireMeasurements(t, latencyGauges{}, counts)
	causes.check(t, b.m, failures)
	require.Equal(t, 1.0, gatherProcessMetrics(t).present, "all partitions stalled")
	b.publish(t, 50, counts)
	cancel()
	await(t, b.closing)
	require.Zero(t, gatherProcessMetrics(t).present)
	requireFreshness(t)
	await(t, b.ticker.stopped)
	require.Same(t, b.m, k.currentMonitor())
	requireRetired(t, b.m)
	requireMeasurements(t, latencyGauges{}, counts)
	unblock()
	runPromptly(t, k.monitorWG.Wait)
	a.client.requireClosed(t, a.calls)
	b.client.requireClosed(t, b.calls)
	requireMeasurements(t, latencyGauges{}, counts)
	causes.check(t, b.m, failures)
}

func testQuantilePreStartWithdrawal(t *testing.T) {
	_, counts := gatherMeasurements(t)
	k := &KMon{}
	k.changeDetectedCallback()
	h, _, ticker := standaloneQuantiles(t)
	defer h.cancel()
	// Model the gap between storing the pointer and running Start. Give
	// Start a live context to isolate permanent retirement from cancellation.
	k.publishMonitor(h.ctx, h.monitor)
	require.Equal(t, 1.0, gatherProcessMetrics(t).present)
	k.changeDetectedCallback()
	k.changeDetectedCallback()
	require.Nil(t, k.currentMonitor())
	requireRetired(t, h.monitor)
	done := h.start(t)
	await(t, h.warming)
	require.Zero(t, gatherProcessMetrics(t).present)
	requireFreshness(t)
	probe := await(t, h.producer.probes)
	probe.complete(&probe.record, nil)
	counts[counterSeries{producedMetric, "0"}]++
	h.timer.Reset(0)
	await(t, h.consumer.polling)
	require.Equal(t, time.Second, await(t, ticker.started))
	h.monitor.refreshQuantiles(h.ctx)
	requireMeasurements(t, latencyGauges{}, counts)
	h.cancel()
	await(t, done)
	await(t, ticker.stopped)
	h.producer.requireClosed(t, [3]int{1})
	requireRetired(t, h.monitor)
	requireMeasurements(t, latencyGauges{}, counts)
}
