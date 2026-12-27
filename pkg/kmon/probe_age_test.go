package kmon

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pliu/kmon/pkg/clients"
	"github.com/pliu/kmon/pkg/config"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Gather without creating missing children. The expected ages are in
// partition order, with a single entry for a mirrored monitor.
func requireProbeAges(t *testing.T, ages ...float64) {
	t.Helper()
	want := make(map[string]float64)
	for p, age := range ages {
		want[strconv.Itoa(p)] = age
	}
	got := make(map[string]float64)
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != "kmon_oldest_outstanding_probe_age_seconds" {
			continue
		}
		for _, metric := range family.Metric {
			require.Len(t, metric.Label, 1)
			require.Equal(t, "partition", metric.Label[0].GetName())
			require.NotNil(t, metric.Gauge)
			got[metric.Label[0].GetValue()] = metric.Gauge.GetValue()
		}
	}
	require.Equal(t, want, got)
}

// One refresh without the loop, for tests that do not run Start.
func refreshProbeAges(ctx context.Context, m *Monitor) {
	m.commitProbeAges(ctx, m.oldestProbeAges())
}

// The unbuffered ticker accepts the second tick only after the first pass ends.
func completeAgeRefresh(t *testing.T, ticker *controlledTicker, clock *manualClock) {
	t.Helper()
	ticker.tick(t, clock.Now())
	ticker.tick(t, clock.Now())
}

func TestOldestProbeAge(t *testing.T) {
	t.Run("held callback and drain", testHeldProbeAge)
	t.Run("queued and blocked", testQueuedProbeAge)
	t.Run("next oldest after partial drain", testPartialDrainAge)
	t.Run("local rejection", testRejectedProbeAge)
	t.Run("clock moves back", testNegativeProbeAge)
	t.Run("mirror", testMirrorProbeAge)
	t.Run("ownership", testProbeAgeOwnership)
	t.Run("cancelled before start", testProbeAgePreCancelled)
	for _, how := range []string{"withdrawal", "root cancellation", "standalone stop"} {
		t.Run(how, func(t *testing.T) { testProbeAgeStop(t, how) })
	}
	t.Run("bounded work", testProbeAgeWork)
	t.Run("concurrent admission and callbacks", testProbeAgeConcurrency)
}

func testHeldProbeAge(t *testing.T) {
	h := newMonitorHarness(t, false)
	clock, ticker := useManualClock(h.monitor), controlAgeTicker(h.monitor)
	causes := gatherFailureCauses(t)
	done := h.start(t)
	require.Equal(t, time.Second, await(t, ticker.started))
	require.Equal(t, 3*time.Second, await(t, h.warming))
	probes := h.producer.takeProbes(t, 3)
	requireProbeAges(t, 0, 0, 0)
	for _, p := range []int{0, 2} {
		probe := probes[p]
		probe.complete(&probe.record, nil)
	}

	// Warmup never finishes, and the held probe expires at second 5.
	for second := 1; second <= 12; second++ {
		clock.advance(t, time.Second)
		completeAgeRefresh(t, ticker, clock)
		requireProbeAges(t, 0, float64(second), 0)
	}
	causes.check(t, h.monitor, failureSnapshot{1: {expirations: 1}})

	held := probes[1]
	held.complete(&held.record, nil)
	completeAgeRefresh(t, ticker, clock)
	requireProbeAges(t, 0, 0, 0)
	clock.advance(t, time.Second)
	held.complete(&held.record, kgo.ErrMaxBuffered)
	completeAgeRefresh(t, ticker, clock)
	requireProbeAges(t, 0, 0, 0)

	h.cancel()
	await(t, done)
	await(t, ticker.stopped)
	h.producer.requireClosed(t, [3]int{1, 1, 1})
	require.Zero(t, h.consumer.polls, "polled during warmup")
	requireProbeAges(t)
}

func testQueuedProbeAge(t *testing.T) {
	client := newProbeClient()
	client.mode[1] = blockSubmission
	m := NewMonitorWithClients(client, "source", client, "id", 3, time.Hour, time.Minute, false)
	clock := useManualClock(m)
	ctx, _ := startTestPublisher(t, m)
	m.publishProbe(ctx, 1)
	blocked := await(t, client.probes)
	clock.advance(t, time.Second)
	m.publishProbe(ctx, 1)
	requireReservations(t, m, 2, 1)
	clock.advance(t, 2*time.Second)
	refreshProbeAges(ctx, m)
	requireProbeAges(t, 0, 3, 0)

	// Expiry unblocks the first submission. The second was admitted at second
	// 1, but only leaves the queue now.
	clock.advance(t, 2*time.Second)
	await(t, blocked.returned)
	await(t, client.probes)
	requireReservations(t, m, 1, 0)
	refreshProbeAges(ctx, m)
	requireProbeAges(t, 0, 4, 0)
}

func testPartialDrainAge(t *testing.T) {
	client := newProbeClient()
	client.holdCallbacks()
	m := NewMonitorWithClients(client, "source", client, "id", 3, time.Hour, time.Minute, false)
	clock := useManualClock(m)
	ctx, _ := startTestPublisher(t, m)
	var held []capturedProbe
	for range 3 {
		m.publishProbe(ctx, 1)
		held = append(held, await(t, client.probes))
		clock.advance(t, time.Second)
	}
	for i, age := range []float64{3, 2, 1} {
		refreshProbeAges(ctx, m)
		requireProbeAges(t, 0, age, 0)
		held[i].complete(&held[i].record, nil)
	}
	refreshProbeAges(ctx, m)
	requireProbeAges(t, 0, 0, 0)
}

func testRejectedProbeAge(t *testing.T) {
	client := newProbeClient()
	client.holdCallbacks()
	m := newMonitorWithClients(client, "source", client, "id", 3, time.Hour, time.Minute, false, 7)
	require.Equal(t, 2, m.partitionLimit)
	clock := useManualClock(m)
	causes := gatherFailureCauses(t)
	ctx, _ := startTestPublisher(t, m)

	// Reject at enqueue while the partition holds nothing else.
	m.mu.Lock()
	queue := m.publishers[1].queue
	m.publishers[1].queue = make(chan *probeAttempt)
	m.mu.Unlock()
	m.publishProbe(ctx, 1)
	m.mu.Lock()
	m.publishers[1].queue = queue
	m.mu.Unlock()
	causes.check(t, m, failureSnapshot{1: {rejections: 1}})
	clock.advance(t, time.Second)
	refreshProbeAges(ctx, m)
	requireProbeAges(t, 0, 0, 0)

	var held []capturedProbe
	for range 2 {
		m.publishProbe(ctx, 1)
		held = append(held, await(t, client.probes))
	}
	for second := 1; second <= 3; second++ {
		clock.advance(t, time.Second)
		m.publishProbe(ctx, 1)
		refreshProbeAges(ctx, m)
		requireProbeAges(t, 0, float64(second), 0)
	}
	causes.check(t, m, failureSnapshot{1: {rejections: 4}})
	for _, probe := range held {
		probe.complete(&probe.record, nil)
	}
	clock.advance(t, time.Second)
	refreshProbeAges(ctx, m)
	requireProbeAges(t, 0, 0, 0)
}

func testNegativeProbeAge(t *testing.T) {
	client := newProbeClient()
	client.holdCallbacks()
	m := NewMonitorWithClients(client, "source", client, "id", 1, time.Hour, time.Minute, false)
	clock := useManualClock(m)
	ctx, _ := startTestPublisher(t, m)
	m.publishProbe(ctx, 0)
	clock.advance(t, -time.Second)
	refreshProbeAges(ctx, m)
	requireProbeAges(t, 0)
}

func testMirrorProbeAge(t *testing.T) {
	producer, old, next := newProbeClient(), newProbeClient(), newProbeClient()
	producer.holdCallbacks()
	m := NewMonitorWithClients(producer, "source", old, "id", 3, time.Hour, time.Minute, true)
	m.consumerTopic = "destination"
	m.consumerFactory = func() (clients.KgoClient, error) { return next, nil }
	clock := useManualClock(m)
	holdPollDelays(m)
	captureIncidents(m)
	ctx, _ := startTestPublisher(t, m)
	old.startConsumerLoop(m, ctx)
	await(t, old.polling)
	requireProbeAges(t, 0)

	// Physical partition 1 holds the older probe, between an idle source and
	// one with a younger probe.
	m.publishProbe(ctx, 1)
	older := await(t, producer.probes)
	clock.advance(t, time.Second)
	m.publishProbe(ctx, 2)
	younger := await(t, producer.probes)
	clock.advance(t, time.Second)
	refreshProbeAges(ctx, m)
	requireProbeAges(t, 2)

	// Renewing the consumer changes neither the gauge nor what it measures.
	old.sendFetches(t, kgo.Fetches{namedFetch("destination",
		kgo.FetchPartition{Partition: 0, Records: []*kgo.Record{{Key: []byte("foreign")}}},
		kgo.FetchPartition{Partition: 1, Err: kerr.UnknownTopicID},
	)})
	await(t, next.polling)
	requireProbeAges(t, 2)
	clock.advance(t, time.Second)
	refreshProbeAges(ctx, m)
	requireProbeAges(t, 3)

	older.complete(&older.record, nil)
	refreshProbeAges(ctx, m)
	requireProbeAges(t, 2)
	younger.complete(&younger.record, nil)
	refreshProbeAges(ctx, m)
	requireProbeAges(t, 0)
}

func testProbeAgeOwnership(t *testing.T) {
	start := func(id string, partitions int) (*Monitor, context.Context, func()) {
		client := newProbeClient()
		client.holdCallbacks()
		m := NewMonitorWithClients(client, "source", client, id, partitions, time.Hour, time.Minute, false)
		clock := useManualClock(m)
		ctx, stop := startTestPublisher(t, m)
		m.publishProbeBatch(ctx)
		clock.advance(t, 2*time.Second)
		return m, ctx, stop
	}

	a, ctx, stopA := start("A", 3)
	stale := a.oldestProbeAges()
	require.Equal(t, []time.Duration{2 * time.Second, 2 * time.Second, 2 * time.Second}, stale)
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	a.commitProbeAges(cancelled, stale)
	requireProbeAges(t, 0, 0, 0)
	a.commitProbeAges(ctx, stale)
	requireProbeAges(t, 2, 2, 2)

	b, liveB, stopB := start("B", 3)
	requireProbeAges(t, 0, 0, 0)
	a.commitProbeAges(ctx, stale)
	requireProbeAges(t, 0, 0, 0)
	refreshProbeAges(liveB, b)
	requireProbeAges(t, 2, 2, 2)

	// C takes over two labels, and partition 2 still belongs to B.
	stale = b.oldestProbeAges()
	stale[2] = 3 * time.Second
	_, _, stopC := start("C", 2)
	b.commitProbeAges(liveB, stale)
	requireProbeAges(t, 0, 0, 3)

	stopA()
	stopB()
	require.Nil(t, b.oldestProbeAges(), "a stopped monitor has no ages")
	requireProbeAges(t, 0, 0)
	for _, m := range []*Monitor{a, b} {
		// Retirement alone must discard the pass, without a cancelled context.
		m.commitProbeAges(context.Background(), stale)
		requireProbeAges(t, 0, 0)
	}
	stopC()
	requireProbeAges(t)
}

func testProbeAgePreCancelled(t *testing.T) {
	h := newMonitorHarness(t, false)
	ticker := controlAgeTicker(h.monitor)
	h.cancel()
	await(t, h.start(t))
	require.Empty(t, ticker.started)
	h.producer.requireClosed(t, [3]int{})
	requireProbeAges(t)
}

func testProbeAgeStop(t *testing.T, how string) {
	h := newMonitorHarness(t, false)
	m := h.monitor
	clock, ticker := useManualClock(m), controlAgeTicker(m)
	closing, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	h.producer.onClose = func() {
		close(closing)
		<-release
	}

	var done <-chan struct{}
	stop := h.cancel
	if how == "standalone stop" {
		done = h.start(t)
	} else {
		k := &KMon{rootCtx: h.ctx, topicManager: &TopicManager{}}
		k.newMonitor = func(*config.KMonConfig, int) (*Monitor, error) { return m, nil }
		k.doneReconcilingCallback(3)
		joined := make(chan struct{})
		go func() {
			defer close(joined)
			k.monitorWG.Wait()
		}()
		done = joined
		t.Cleanup(func() {
			h.cancel()
			await(t, joined)
		})
		if how == "withdrawal" {
			cancelChild := k.monitorCancelFunc
			k.monitorCancelFunc = func() {
				requireProbeAges(t) // Withdrawal cannot rely on the worker's stop.
				cancelChild()
			}
			stop = k.changeDetectedCallback
		}
	}
	await(t, ticker.started)
	await(t, h.warming)
	h.producer.takeProbes(t, 3)
	clock.advance(t, 2*time.Second)
	completeAgeRefresh(t, ticker, clock)
	requireProbeAges(t, 2, 2, 2)

	stop()
	await(t, closing)
	await(t, ticker.stopped)
	requireProbeAges(t)
	m.commitProbeAges(context.Background(), []time.Duration{1, 1, 1})
	requireProbeAges(t)
	unblock()
	await(t, done)
	requireProbeAges(t)
}

func testProbeAgeWork(t *testing.T) {
	client := newProbeClient()
	client.holdCallbacks()
	m := NewMonitorWithClients(client, "source", client, "id", 3, time.Hour, time.Minute, false)
	clock := useManualClock(m)
	var reads, nested atomic.Int64
	m.clock.now = func() time.Time {
		reads.Add(1)
		if gaugesMu.TryLock() {
			gaugesMu.Unlock()
		} else {
			nested.Add(1)
		}
		return clock.read()
	}
	ctx := client.startTestConsumer(t, m)
	m.publishProbeBatch(ctx)
	for _, probe := range client.takeProbes(t, 3) {
		await(t, probe.returned)
	}
	clock.advance(t, time.Second)

	usage := func() [2]int {
		client.mu.Lock()
		defer client.mu.Unlock()
		return [2]int{client.calls[0] + client.calls[1] + client.calls[2], client.polls}
	}
	require.Equal(t, [2]int{3, 1}, usage())
	reads.Store(0)
	for range 100 {
		refreshProbeAges(ctx, m)
	}
	requireProbeAges(t, 1, 1, 1)
	require.Equal(t, [2]int{3, 1}, usage())
	require.Equal(t, int64(300), reads.Load(), "one clock read per partition and pass")
	require.Zero(t, nested.Load(), "read ages while holding gaugesMu")
}

func testProbeAgeConcurrency(t *testing.T) {
	const rounds = 500
	client := newProbeClient()
	client.holdCallbacks()
	m := NewMonitorWithClients(client, "source", client, "id", 3, time.Hour, time.Minute, false)
	ctx, stop := startTestPublisher(t, m)
	published, drained := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(published)
		for range rounds {
			m.publishProbeBatch(ctx)
		}
	}()
	go func() {
		defer close(drained)
		for {
			select {
			case probe := <-client.probes:
				probe.complete(&probe.record, nil)
			case <-ctx.Done():
				return
			}
		}
	}()

	for running := true; running; {
		select {
		case <-published:
			running = false
		default:
		}
		ages := m.oldestProbeAges()
		require.Len(t, ages, 3)
		for _, age := range ages {
			require.GreaterOrEqual(t, age, time.Duration(0))
			require.Less(t, age, probeDeliveryBudget)
		}
		m.commitProbeAges(ctx, ages)
	}
	require.Eventually(t, func() bool {
		m.mu.Lock()
		defer m.mu.Unlock()
		for _, pub := range m.publishers {
			if len(pub.pending) > 0 {
				return false
			}
		}
		return true
	}, 2*time.Second, time.Millisecond)
	refreshProbeAges(ctx, m)
	requireProbeAges(t, 0, 0, 0)
	stop()
	await(t, drained)
}
