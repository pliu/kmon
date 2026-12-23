package kmon

import (
	"context"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/pliu/kmon/pkg/clients"
	"github.com/pliu/kmon/pkg/config"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestMonitoringReadiness(t *testing.T) {
	t.Run("blocked Kafka and handoff", testReadinessLifecycle)
	t.Run("eligible polls", testEligiblePolls)
	t.Run("mirror renewal", testMirrorReadiness)
	t.Run("ownership during check", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		k := &KMon{rootCtx: ctx}
		m := &Monitor{lastConsume: time.Unix(42, 0)}
		k.monitor.Store(m)
		m.clock.now = func() time.Time {
			k.monitor.Store(&Monitor{})
			return m.lastConsume
		}
		require.False(t, k.Ready())
		k.monitor.Store(m)
		m.clock.now = func() time.Time { cancel(); return m.lastConsume }
		require.False(t, k.Ready())
	})
	const limit = time.Duration(math.MaxInt64)
	for _, tc := range []struct {
		interval, ordinary, mirror time.Duration
	}{
		{100 * time.Millisecond, 30 * time.Second, 60 * time.Second},
		{20 * time.Second, 60 * time.Second, 90 * time.Second},
		{limit / 3, limit - 1, limit},
		{limit/3 + 1, limit, limit},
	} {
		for mirror, window := range map[bool]time.Duration{false: tc.ordinary, true: tc.mirror} {
			m := NewMonitorWithClients(nil, "source", nil, "id", 1, tc.interval, time.Minute, mirror)
			clock := useManualClock(m)
			k := &KMon{rootCtx: context.Background()}
			k.monitor.Store(m)
			require.Equal(t, window, m.readinessWindow())
			m.handleConsumedRecord(&kgo.Record{Key: []byte("id"), Value: []byte("1")}, clock.Now())
			clock.advance(t, -time.Nanosecond)
			require.False(t, k.Ready())
			clock.advance(t, time.Nanosecond)
			clock.advance(t, window)
			require.True(t, k.Ready())
			if window < limit {
				clock.advance(t, time.Nanosecond)
				require.False(t, k.Ready())
			}
		}
	}
}

func testReadinessLifecycle(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	s := newTopicScript()
	s.brokers = append(s.brokers, kadm.BrokerDetail{NodeID: 2})
	c := newProbeClient()
	c.mode[1], c.mode[2] = holdCallback, blockSubmission
	m := NewMonitorWithClients(c, identityTopic, c, "first", 3, time.Hour, time.Minute, false)
	clock := useManualClock(m)
	warming, timer := controlWarmup(t, m)
	controlQuantileTicker(m)
	k := &KMon{rootCtx: ctx, topicManager: s.tm}
	k.newMonitor = func(*config.KMonConfig, int) (*Monitor, error) { return m, nil }
	s.bindService(k)
	t.Cleanup(func() {
		cancel()
		runPromptly(t, k.monitorWG.Wait)
	})

	// Hold the first named read of a real pass. No automatic reconciliation
	// runs here and the monitor's sampling interval is one hour.
	blockedPass := func(progress func()) error {
		t.Helper()
		entered, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
		finish := sync.OnceFunc(func() {
			close(release)
			await(t, done)
		})
		defer finish()
		s.read = func(ctx context.Context, names ...string) (kadm.TopicDetails, error) {
			s.read = nil
			close(entered)
			select {
			case <-release:
				return s.defaultTopics(ctx, names...)
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		var err error
		go func() {
			defer close(done)
			err = s.tm.maybeReconcileTopic(ctx)
		}()
		await(t, entered)
		require.False(t, s.tm.reconcileMu.TryLock())
		type callCounts struct {
			reads, writes, events int
			produces              [3]int
			polls, active         int
		}
		counts := func() callCounts {
			c.mu.Lock()
			defer c.mu.Unlock()
			return callCounts{len(s.readLog), len(s.requests), len(s.events), c.calls, c.polls, c.active}
		}
		before := counts()
		check := func(fresh bool) {
			t.Helper()
			for range 3 {
				var ready bool
				runPromptly(t, func() { ready = k.Ready() })
				require.Equal(t, fresh, ready)
				metrics := gatherProcessMetrics(t)
				require.Equal(t, k.currentMonitor() != nil, metrics.present == 1)
			}
		}
		check(false)
		if progress != nil {
			require.Equal(t, 2, before.active, "Produce and PollFetches blocked")
			progress()
			check(true)
		}
		require.Equal(t, before, counts())
		finish()
		s.checkReads(t)
		return err
	}
	s.see(namedRead(visibleTopic(kadm.TopicID{1}, 3)), 5)
	s.configReplies = []configReply{matchingSettings()}
	require.NoError(t, blockedPass(nil))
	await(t, warming)
	initial := c.takeProbes(t, 3)
	await(t, initial[0].returned)
	await(t, initial[1].returned)
	warm := initial[1]
	warm.complete(&warm.record, nil)
	require.False(t, k.Ready())
	timer.Reset(0)
	await(t, c.polling)
	c.deliver(t, identityTopic, []*kgo.Record{&warm.record})
	require.False(t, k.Ready())

	issue := func() capturedProbe {
		t.Helper()
		m.publishProbe(ctx, 1)
		probe := await(t, c.probes)
		await(t, probe.returned)
		c.deliver(t, identityTopic, []*kgo.Record{&probe.record})
		return probe
	}
	p := issue()
	s.see(metadataRead{err: kerr.TopicAuthorizationFailed}, 1)
	err := blockedPass(func() { p.complete(&p.record, nil) })
	require.ErrorIs(t, err, kerr.TopicAuthorizationFailed)
	require.True(t, k.Ready())
	requireFreshness(t, 0, 1700000000, 0)
	clock.advance(t, time.Second)
	p = issue()
	p.complete(&p.record, nil)
	requireFreshness(t, 0, 1700000001, 0)
	require.True(t, k.Ready())

	late := issue()
	// Delay cancellation so the retired owner can still accept its callback.
	stopOld := k.monitorCancelFunc
	defer stopOld()
	k.monitorCancelFunc = nil
	k.changeDetectedCallback()
	require.False(t, k.Ready())
	nextClient := newProbeClient()
	next := NewMonitorWithClients(nextClient, identityTopic, nextClient, "next", 3, time.Hour, time.Minute, false)
	useManualClock(next)
	started, warmup := controlWarmup(t, next)
	controlQuantileTicker(next)
	k.newMonitor = func(*config.KMonConfig, int) (*Monitor, error) { return next, nil }
	k.doneReconcilingCallback(3)
	require.False(t, k.Ready())
	await(t, started)
	nextClient.takeProbes(t, 3)
	warmup.Reset(0)
	await(t, nextClient.polling)
	late.complete(&late.record, nil)
	require.False(t, k.Ready())
	next.publishProbe(ctx, 0)
	fresh := await(t, nextClient.probes)
	nextClient.deliver(t, identityTopic, []*kgo.Record{&fresh.record})
	require.True(t, k.Ready())
	cancel()
	require.False(t, k.Ready())
}

func testEligiblePolls(t *testing.T) {
	c := newProbeClient()
	c.holdCallbacks()
	m := NewMonitorWithClients(c, "source", c, "id", 3, 100*time.Millisecond, 5*time.Second, false)
	clock := useQuantileClock(m)
	ctx := c.startTestConsumer(t, m)
	k := &KMon{rootCtx: ctx}
	k.publishMonitor(ctx, m)
	send := func() capturedProbe {
		t.Helper()
		m.publishProbe(ctx, 2)
		return await(t, c.probes)
	}
	ack := send()
	ack.complete(&ack.record, nil)
	c.deliver(t, "source", []*kgo.Record{
		{Key: []byte("other"), Value: ack.record.Value},
		{Key: ack.record.Key, Value: []byte("bad")},
		{Key: ack.record.Key, Value: ack.record.Value, Partition: 3},
		{Key: ack.record.Key, Value: ack.record.Value, Partition: -1},
	})
	require.False(t, k.Ready())
	held := func() capturedProbe {
		t.Helper()
		probe := send()
		clock.advance(t, time.Millisecond)
		c.deliver(t, "source", []*kgo.Record{&probe.record})
		return probe
	}
	failed := held()
	failed.complete(&failed.record, kgo.ErrMaxBuffered)
	expired := held()
	clock.advance(t, probeDeliveryBudget)
	expired.complete(&expired.record, nil)
	c.deliver(t, "source", []*kgo.Record{&failed.record, &expired.record})
	first, second := held(), held()
	require.False(t, k.Ready())
	clock.advance(t, time.Second)
	second.complete(&second.record, nil)
	require.True(t, k.Ready())
	first.complete(&first.record, nil)
	m.refreshQuantiles(ctx)
	require.Equal(t, 2, m.e2eStats[2].Len())
	clock.advance(t, 6*time.Second)
	m.refreshQuantiles(ctx)
	require.Zero(t, m.e2eStats[2].Len())
	require.True(t, k.Ready())
	clock.advance(t, 23*time.Second)
	require.True(t, k.Ready())
	clock.advance(t, time.Nanosecond)
	require.False(t, k.Ready())
	c.deliver(t, "source", []*kgo.Record{&ack.record})
	require.True(t, k.Ready())
	m.retireGauges()
	require.False(t, k.Ready())
}

func testMirrorReadiness(t *testing.T) {
	producer, old, next := newProbeClient(), newProbeClient(), newProbeClient()
	m := NewMonitorWithClients(producer, "source", old, "id", 3, 100*time.Millisecond, time.Minute, true)
	m.consumerTopic = "destination"
	m.consumerFactory = func() (clients.KgoClient, error) { return next, nil }
	clock := useManualClock(m)
	ctx := old.startTestConsumer(t, m)
	k := &KMon{rootCtx: ctx}
	k.publishMonitor(ctx, m)
	m.publishProbe(ctx, 1)
	probe := await(t, producer.probes)
	probe.record.Partition = 2
	clock.advance(t, 2*time.Minute)
	require.False(t, k.Ready())
	old.deliver(t, "destination", []*kgo.Record{&probe.record})
	require.True(t, k.Ready())
	clock.advance(t, 45*time.Second)
	old.sendFetches(t, kgo.Fetches{namedFetch("destination",
		kgo.FetchPartition{Partition: 2, Err: kerr.UnknownTopicID},
		kgo.FetchPartition{Records: []*kgo.Record{{Key: []byte("other")}}},
	)})
	await(t, next.polling)
	requireFreshness(t, 1700000120)
	require.True(t, k.Ready())
	clock.advance(t, 15*time.Second)
	require.True(t, k.Ready())
	clock.advance(t, time.Nanosecond)
	require.False(t, k.Ready())
	m.publishProbe(ctx, 2)
	fresh := await(t, producer.probes)
	next.deliver(t, "destination", []*kgo.Record{&fresh.record})
	require.True(t, k.Ready())
}
