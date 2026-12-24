package kmon

import (
	"context"
	"strconv"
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

// Expected IDs are in physical order. A negative ID means no attribution.
func requireBrokerMapping(t *testing.T, replicas ...int32) {
	t.Helper()
	want, got := map[string]string{}, map[string]string{}
	for i, id := range replicas {
		if id >= 0 {
			want[strconv.Itoa(i)] = strconv.Itoa(int(id))
		}
	}
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != "kmon_partition_broker_info" {
			continue
		}
		require.Equal(t, dto.MetricType_GAUGE, family.GetType())
		for _, metric := range family.Metric {
			require.Len(t, metric.Label, 2)
			labels := map[string]string{}
			for _, label := range metric.Label {
				labels[label.GetName()] = label.GetValue()
			}
			require.Contains(t, labels, "partition")
			require.Contains(t, labels, "broker_id")
			require.NotContains(t, got, labels["partition"])
			require.Equal(t, 1.0, metric.GetGauge().GetValue())
			got[labels["partition"]] = labels["broker_id"]
		}
	}
	require.Equal(t, want, got)
}

func TestBrokerMapping(t *testing.T) {
	t.Run("confirmed placement and handoff", testConfirmedPlacement)
	t.Run("retirement before launch", testPlacementRetirement)
	t.Run("mirror", func(t *testing.T) {
		h := newMonitorHarness(t, true)
		s := newTopicScript()
		s.brokers = append(s.brokers, kadm.BrokerDetail{NodeID: 2})
		k := &KMon{rootCtx: h.ctx, topicManager: s.tm}
		k.newMonitor = func(*config.KMonConfig, int) (*Monitor, error) { return h.monitor, nil }
		s.bindService(k)
		t.Cleanup(func() {
			h.cancel()
			runPromptly(t, k.monitorWG.Wait)
		})
		s.see(namedRead(visibleTopic(kadm.TopicID{1}, 3)), 5)
		s.configReplies = []configReply{matchingSettings()}
		require.NoError(t, s.pass(t, h.ctx))
		await(t, h.warming)
		requireFreshness(t, 0)
		requireBrokerMapping(t)
	})
	t.Run("standalone", func(t *testing.T) {
		h := newMonitorHarness(t, false)
		h.start(t)
		await(t, h.warming)
		requireFreshness(t, 0, 0, 0)
		requireBrokerMapping(t)
	})
}

func testConfirmedPlacement(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	s := newTopicScript()
	k := &KMon{rootCtx: ctx, topicManager: s.tm}
	s.bindService(k)
	release := make(chan struct{})
	t.Cleanup(func() {
		cancel()
		close(release)
		runPromptly(t, k.monitorWG.Wait)
	})
	confirmed := 0
	placementConfirmed := s.tm.placementConfirmed
	s.tm.placementConfirmed = func(topic topicSnapshot) {
		require.NotNil(t, k.currentMonitor())
		require.Equal(t, s.tm.applied, topic.topicObservation)
		require.Nil(t, s.tm.pending)
		confirmed++
		placementConfirmed(topic)
	}
	checkReads := func(want ...string) {
		t.Helper()
		require.Equal(t, want, s.readLog)
		s.readLog = nil
	}
	a, b := kadm.TopicID{1}, kadm.TopicID{2}
	c := newProbeClient()
	m := NewMonitorWithClients(c, identityTopic, c, "A", 2, time.Hour, time.Minute, false)
	useQuantileClock(m)
	controlQuantileTicker(m)
	warming, timer := controlWarmup(t, m)
	k.newMonitor = func(*config.KMonConfig, int) (*Monitor, error) { return m, nil }
	s.see(namedRead(reversedTopic(a)), 5)
	s.configReplies = []configReply{matchingSettings()}
	require.NoError(t, s.pass(t, ctx))
	require.Equal(t, 1, confirmed)
	requireBrokerMapping(t, 1, 0)
	checkReads("named", "brokers", "listing", "configs", "named", "named", "named", "named", "brokers", "listing")

	await(t, warming)
	c.takeProbes(t, 2)
	timer.Reset(0)
	await(t, c.polling)
	m.publishProbe(ctx, 0)
	probe := await(t, c.probes)
	probe.record.Timestamp = wireTime(t, probe)
	c.deliver(t, identityTopic, []*kgo.Record{&probe.record})
	m.refreshQuantiles(ctx)
	gauges, counts := gatherMeasurements(t)
	require.Len(t, gauges, 10) // Four pairs on 0 and warmup acknowledgements on 1.
	window := m.e2eStats[0]
	unchanged := func(ids ...int32) {
		t.Helper()
		require.Same(t, m, k.currentMonitor())
		require.Equal(t, "A", m.instanceUUID)
		require.Same(t, c, m.producerClient)
		require.Same(t, c, m.consumerClient)
		require.Same(t, window, m.e2eStats[0])
		require.Equal(t, 1, window.Len())
		require.True(t, k.Ready())
		requireFreshness(t, 1700000000, 0)
		m.refreshQuantiles(ctx)
		requireMeasurements(t, gauges, counts)
		requireBrokerMapping(t, ids...)
		require.Equal(t, []string{"install 2"}, s.events)
		require.Empty(t, s.requests)
		checkReads()
		c.mu.Lock()
		defer c.mu.Unlock()
		require.Equal(t, [3]int{2, 1}, c.calls)
		require.Equal(t, 2, c.polls)
	}
	unchanged(1, 0)

	// A named read alone can see the swap before it is corroborated.
	swapped := visibleTopic(a, 2)
	s.see(namedRead(swapped), 1)
	s.tm.reconcileMu.Lock()
	err := s.tm.reconcileLocked(ctx, true)
	s.tm.reconcileMu.Unlock()
	require.NoError(t, err)
	checkReads("named")
	unchanged(1, 0)
	s.see(metadataRead{err: kerr.TopicAuthorizationFailed}, 1)
	require.ErrorIs(t, s.pass(t, ctx), kerr.TopicAuthorizationFailed)
	checkReads("named")
	unchanged(1, 0)
	for _, listing := range []kadm.TopicDetails{{}, namedRead(reversedTopic(a)).topics} {
		s.see(namedRead(swapped), 1)
		s.listAt(1, listing)
		require.Error(t, s.pass(t, ctx))
		checkReads("named", "brokers", "listing")
		unchanged(1, 0)
	}
	require.Equal(t, 1, confirmed)
	full := func(td kadm.TopicDetail, ids ...int32) {
		t.Helper()
		before := confirmed
		s.see(namedRead(td), 1)
		require.NoError(t, s.pass(t, ctx))
		require.Equal(t, before+1, confirmed)
		checkReads("named", "brokers", "listing")
		unchanged(ids...)
	}
	full(swapped, 0, 1)
	full(swapped, 0, 1)
	replicated := visibleTopic(a, 2)
	p := replicated.Partitions[0]
	p.Replicas = []int32{1, 0}
	replicated.Partitions[0] = p
	full(replicated, -1, 1)
	offline := visibleTopic(a, 2)
	p = offline.Partitions[0]
	p.Leader, p.Err = -1, kerr.LeaderNotAvailable
	offline.Partitions[0] = p
	s.brokers = kadm.BrokerDetails{{NodeID: 1}}
	full(offline, 0, 1)
	s.brokers = append(s.brokers, kadm.BrokerDetail{NodeID: 0})
	full(swapped, 0, 1)

	next := newProbeClient()
	n := NewMonitorWithClients(next, identityTopic, next, "B", 2, time.Hour, time.Minute, false)
	started, _ := controlWarmup(t, n)
	k.newMonitor = func(*config.KMonConfig, int) (*Monitor, error) { return n, nil }
	s.see(namedRead(reversedTopic(b)), 5)
	require.NoError(t, s.pass(t, ctx))
	checkReads("named", "brokers", "listing", "named", "named", "named", "named", "brokers", "listing")
	await(t, started)
	next.takeProbes(t, 2)
	require.Same(t, n, k.currentMonitor())
	require.Equal(t, []string{"install 2", "withdraw", "install 2"}, s.events)
	require.Empty(t, s.requests)
	k.publishPlacement(m, map[string]string{"0": "0"})
	m.retireGauges()
	requireBrokerMapping(t, 1, 0)

	// Withhold cancellation to isolate withdrawal from the monitor's own cleanup.
	stop := k.monitorCancelFunc
	defer stop()
	k.monitorCancelFunc = nil
	s.brokers = kadm.BrokerDetails{{NodeID: 0}}
	s.see(namedRead(kadm.TopicDetail{Topic: identityTopic, Err: kerr.UnknownTopicOrPartition}), 5)
	s.reply = func(kmsg.Request) (kmsg.Response, error) {
		require.Nil(t, k.currentMonitor())
		requireBrokerMapping(t)
		return nil, kerr.TopicAuthorizationFailed
	}
	require.ErrorIs(t, s.pass(t, ctx), kerr.TopicAuthorizationFailed)
	require.NotNil(t, s.tm.pending)
	requireBrokerMapping(t)
	closing := make(chan struct{})
	last := newProbeClient()
	last.onClose = func() { close(closing); <-release }
	small := NewMonitorWithClients(last, identityTopic, last, "C", 1, time.Hour, time.Minute, false)
	ready, _ := controlWarmup(t, small)
	k.newMonitor = func(*config.KMonConfig, int) (*Monitor, error) { return small, nil }
	s.see(namedRead(visibleTopic(kadm.TopicID{3}, 1)), 5)
	require.NoError(t, s.pass(t, ctx))
	await(t, ready)
	last.takeProbes(t, 1)
	require.Same(t, small, k.currentMonitor())
	requireBrokerMapping(t, 0)
	stop()
	n.retireGauges()
	k.publishPlacement(n, map[string]string{"0": "1", "1": "0"})
	requireBrokerMapping(t, 0)
	cancel()
	await(t, closing)
	requireBrokerMapping(t)
}

func testPlacementRetirement(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	k := &KMon{rootCtx: ctx}
	snapshot, err := validateTopic(identityTopic, reversedTopic(kadm.TopicID{1}))
	require.NoError(t, err)
	k.placementConfirmed(snapshot)
	requireBrokerMapping(t)
	a, b := &Monitor{partitions: 2}, &Monitor{partitions: 2}
	t.Cleanup(a.retireGauges)
	t.Cleanup(b.retireGauges)
	k.publishMonitor(ctx, a)
	k.placementConfirmed(snapshot)
	requireBrokerMapping(t, 1, 0)
	// Transfer equal pairs before A retires, then replay A's delayed work.
	k.publishMonitor(ctx, b)
	k.placementConfirmed(snapshot)
	k.publishPlacement(a, map[string]string{"0": "0"})
	a.retireGauges()
	a.retireGauges()
	smaller, err := validateTopic(identityTopic, visibleTopic(kadm.TopicID{2}, 1))
	require.NoError(t, err)
	k.placementConfirmed(smaller)
	requireBrokerMapping(t, 1, 0)
	k.changeDetectedCallback()
	requireBrokerMapping(t)
	k.monitor.Store(b)
	k.placementConfirmed(snapshot)
	requireBrokerMapping(t)
	cancel()
	c := &Monitor{partitions: 2}
	t.Cleanup(c.retireGauges)
	k.monitor.Store(c)
	k.placementConfirmed(snapshot)
	requireBrokerMapping(t)
}
