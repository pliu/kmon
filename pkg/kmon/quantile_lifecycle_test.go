package kmon

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestQuantileLifecycle(t *testing.T) {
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
	t.Cleanup(m.retireQuantiles)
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
	first.retireQuantiles()
	first.refreshQuantiles(context.Background())
	requireMeasurements(t, remaining, counts)

	stopSecond()
	requireRetired(t, second)
	requireMeasurements(t, latencyGauges{}, counts)
	quantilesMu.Lock()
	defer quantilesMu.Unlock()
	require.Empty(t, quantileOwners)
}
