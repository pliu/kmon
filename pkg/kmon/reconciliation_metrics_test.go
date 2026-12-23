package kmon

import (
	"context"
	"testing"
	"time"

	"github.com/pliu/kmon/pkg/config"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

type processMetrics struct {
	present, failures, lastSuccess float64
}

func gatherProcessMetrics(t *testing.T) processMetrics {
	t.Helper()
	var families []*dto.MetricFamily
	var err error
	runPromptly(t, func() { families, err = prometheus.DefaultGatherer.Gather() })
	require.NoError(t, err)
	var got processMetrics
	wanted := map[string]*float64{
		"kmon_monitor_present":                                  &got.present,
		"kmon_reconciliation_failures_total":                    &got.failures,
		"kmon_last_successful_reconciliation_timestamp_seconds": &got.lastSuccess,
	}
	for _, f := range families {
		value, ok := wanted[f.GetName()]
		if !ok {
			continue
		}
		require.Len(t, f.Metric, 1)
		m := f.Metric[0]
		require.Empty(t, m.Label)
		if value == &got.failures {
			require.NotNil(t, m.Counter)
			*value = m.Counter.GetValue()
		} else {
			require.NotNil(t, m.Gauge)
			*value = m.Gauge.GetValue()
		}
		delete(wanted, f.GetName())
	}
	require.Empty(t, wanted)
	return got
}

// Each clock read has a distinct value. Inspect only between passes or
// while the manager is blocked at an explicit barrier.
func trackReconciliation(t *testing.T, tm *TopicManager) func(present, failures, successes int) {
	t.Helper()
	base := gatherProcessMetrics(t)
	require.Zero(t, base.present)
	var reads int
	tm.completionTime = func() time.Time {
		reads++
		return time.Unix(1700000000+int64(reads), 500000000)
	}
	return func(present, failures, successes int) {
		t.Helper()
		want := base
		want.present = float64(present)
		want.failures += float64(failures)
		if successes > 0 {
			want.lastSuccess = 1700000000.5 + float64(successes)
		}
		require.Equal(t, successes, reads)
		require.Equal(t, want, gatherProcessMetrics(t))
	}
}

func TestReconciliationMetrics(t *testing.T) {
	t.Run("manager loop", testReconciliationLoopMetrics)
	t.Run("direct repair and replacement", testRepairMetrics)
	t.Run("deadline and shutdown", func(t *testing.T) {
		s := newTopicScript()
		check := trackReconciliation(t, s.tm)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		expired, stop := context.WithDeadline(ctx, time.Time{})
		defer stop()
		err := s.tm.finishReconciliation(ctx, kerr.RequestTimedOut, expired.Err())
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorIs(t, err, kerr.RequestTimedOut)
		check(0, 1, 0)
		require.ErrorIs(t, s.tm.finishReconciliation(ctx, nil, expired.Err()), context.DeadlineExceeded)
		check(0, 2, 0)

		s.read = func(context.Context, ...string) (kadm.TopicDetails, error) {
			cancel()
			return nil, kerr.RequestTimedOut
		}
		require.ErrorIs(t, s.pass(t, ctx), context.Canceled)
		check(0, 2, 0)
		require.ErrorIs(t, s.pass(t, ctx), context.Canceled)
		require.Equal(t, []string{"named"}, s.readLog)
		check(0, 2, 0)
	})
}

func testReconciliationLoopMetrics(t *testing.T) {
	s := newTopicScript()
	tm := s.tm
	check := trackReconciliation(t, tm)
	ctx, cancel := context.WithCancel(context.Background())
	client := newProbeClient()
	client.mode[1] = blockSubmission
	m := NewMonitorWithClients(client, identityTopic, client, "degraded", 2, time.Hour, time.Minute, false)
	clock := useQuantileClock(m)
	controlQuantileTicker(m)
	warming, warmup := controlWarmup(t, m)
	k := &KMon{rootCtx: ctx, topicManager: tm}
	k.newMonitor = func(*config.KMonConfig, int) (*Monitor, error) { return m, nil }
	s.bindService(k)
	timers := controlRetries(tm)
	ticks := make(chan time.Time, 1)

	// Block the first request and a scheduled check after installation.
	// While either is held a scrape must complete without Kafka work.
	entered, release := make(chan struct{}, 1), make(chan struct{}, 1)
	s.read = func(ctx context.Context, names ...string) (kadm.TopicDetails, error) {
		if len(names) > 0 && len(s.reads) == 0 {
			entered <- struct{}{}
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-release:
				return nil, kerr.TopicAuthorizationFailed
			}
		}
		return s.defaultTopics(ctx, names...)
	}
	waiting, retry := make(chan time.Duration, 1), make(chan struct{}, 1)
	tm.failureDelay = func(ctx context.Context, delay time.Duration) error {
		waiting <- delay
		select {
		case <-ctx.Done():
		case <-retry:
		}
		return ctx.Err()
	}
	done := make(chan struct{})
	stop := func() {
		cancel()
		await(t, done)
		runPromptly(t, k.monitorWG.Wait)
	}
	t.Cleanup(stop)
	go func() {
		defer close(done)
		tm.run(ctx, ticks)
	}()

	blockedScrapes := func(present, failures, successes int) {
		t.Helper()
		await(t, entered)
		require.False(t, tm.reconcileMu.TryLock())
		reads, writes := len(s.readLog), len(s.requests)
		for range 3 {
			check(present, failures, successes)
		}
		require.Len(t, s.readLog, reads)
		require.Len(t, s.requests, writes)
		release <- struct{}{}
	}
	blockedScrapes(0, 0, 0)
	require.Equal(t, 5*time.Second, await(t, waiting))
	check(0, 1, 0)
	s.see(metadataRead{err: kerr.TopicAuthorizationFailed}, 1)
	retry <- struct{}{}
	require.Equal(t, 5*time.Second, await(t, waiting))
	check(0, 2, 0)

	// Two transient failures within confirmation still yield one success.
	topic := visibleTopic(kadm.TopicID{1}, 2)
	p := topic.Partitions[1]
	p.Leader = -1
	topic.Partitions[1] = p
	a := namedRead(topic)
	s.see(a, 1)
	s.see(metadataRead{err: kerr.RequestTimedOut}, 2)
	s.see(a, 4)
	s.configReplies = []configReply{matchingSettings()}
	retry <- struct{}{}
	await(t, warming)
	// Publication can precede completion of the pass that adopted the topic.
	var applied topicObservation
	runPromptly(t, func() {
		tm.reconcileMu.Lock()
		defer tm.reconcileMu.Unlock()
		applied = tm.applied
	})
	require.Equal(t, topicObservation{present: true, id: topic.ID, partitions: 2}, applied)
	s.checkReads(t)
	require.Len(t, s.delays, 6)
	require.Empty(t, s.requests)
	check(1, 2, 1)
	client.takeProbes(t, 2)
	warmup.Reset(0)
	await(t, client.polling)
	clock.advance(t, time.Second)
	m.publishProbe(ctx, 0)
	probe := await(t, client.probes)
	client.sendFetches(t, kgo.Fetches{namedFetch(identityTopic,
		kgo.FetchPartition{Partition: 0, Records: []*kgo.Record{&probe.record}},
		kgo.FetchPartition{Partition: 1, Err: kerr.RequestTimedOut},
	)})
	await(t, client.polling)
	require.Equal(t, 1, m.e2eStats[0].Len())
	check(1, 2, 1)

	s.see(a, 1)
	before := len(s.readLog)
	m.incident.Store(&staleIncident{instanceUUID: m.instanceUUID})
	m.wakeManager()
	timer := await(t, timers)
	require.Equal(t, []string{"named"}, s.readLog[before:])
	check(1, 2, 2)

	// A due retry, wake and tick coalesce into a single full check.
	tm.reconcileMu.Lock()
	s.see(a, 1)
	before = len(s.readLog)
	timer.fire <- time.Time{}
	m.wakeManager()
	ticks <- time.Time{}
	tm.reconcileMu.Unlock()
	await(t, timer.stopped)
	timer = await(t, timers)
	require.Equal(t, []string{"named", "brokers", "listing"}, s.readLog[before:])
	check(1, 2, 3)

	ticks <- time.Time{}
	await(t, timer.stopped)
	blockedScrapes(1, 2, 3)
	require.Equal(t, 5*time.Second, await(t, waiting))
	check(1, 3, 3)
	require.Same(t, m, k.currentMonitor())
	m.publishProbe(ctx, 0)
	probe = await(t, client.probes)
	m.handleConsumedRecord(&probe.record, clock.Now())
	require.Equal(t, 2, m.e2eStats[0].Len())
	stop() // Cancel during the retry delay.
	check(0, 3, 3)
	s.checkReads(t)
	client.requireClosed(t, [3]int{3, 1})
	require.Equal(t, 2, client.polls)
}

func testRepairMetrics(t *testing.T) {
	s := newTopicScript()
	check := trackReconciliation(t, s.tm)
	ctx, cancel := context.WithCancel(context.Background())
	k := &KMon{rootCtx: ctx, topicManager: s.tm}
	k.newMonitor = func(_ *config.KMonConfig, n int) (*Monitor, error) {
		c := newProbeClient()
		return NewMonitorWithClients(c, identityTopic, c, "repair", n, time.Hour, time.Minute, false), nil
	}
	s.bindService(k)
	t.Cleanup(func() {
		cancel()
		runPromptly(t, k.monitorWG.Wait)
	})

	a := namedRead(visibleTopic(kadm.TopicID{1}, 2))
	s.see(a, 5)
	s.configReplies = []configReply{matchingSettings()}
	require.NoError(t, s.pass(t, ctx))
	first := k.currentMonitor()
	check(1, 0, 1)
	require.NoError(t, s.tm.checkTopic(ctx, incidentWake, nil, &incidentRetry{}))
	check(1, 0, 1)
	s.see(a, 1)
	require.NoError(t, s.pass(t, ctx))
	require.Same(t, first, k.currentMonitor())
	check(1, 0, 2)

	s.see(namedRead(kadm.TopicDetail{Topic: identityTopic, Err: kerr.UnknownTopicOrPartition}), 5)
	s.reply = func(kmsg.Request) (kmsg.Response, error) { return nil, kerr.TopicAuthorizationFailed }
	require.ErrorIs(t, s.pass(t, ctx), kerr.TopicAuthorizationFailed)
	require.Nil(t, k.currentMonitor())
	check(0, 1, 2)
	s.see(namedRead(visibleTopic(kadm.TopicID{2}, 2)), 5)
	require.NoError(t, s.pass(t, ctx))
	require.NotSame(t, first, k.currentMonitor())
	first.retireGauges()
	check(1, 1, 3)
	k.changeDetectedCallback()
	check(0, 1, 3)
}
