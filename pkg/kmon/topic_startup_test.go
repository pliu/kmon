package kmon

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/pliu/kmon/internal/stats"
	"github.com/pliu/kmon/pkg/config"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func reversedTopic(id kadm.TopicID) kadm.TopicDetail {
	td := visibleTopic(id, 2)
	for i, p := range td.Partitions {
		p.Leader, p.Replicas = 1-i, []int32{1 - i}
		td.Partitions[i] = p
	}
	return td
}

func (s *topicScript) bindService(k *KMon) {
	recordWithdrawal, recordInstall := s.tm.changeDetectedCallback, s.tm.doneReconcilingCallback
	k.registerManagerCallbacks()
	withdraw, install := s.tm.changeDetectedCallback, s.tm.doneReconcilingCallback
	s.tm.changeDetectedCallback = func() {
		recordWithdrawal()
		withdraw()
	}
	s.tm.doneReconcilingCallback = func(n int) {
		recordInstall(n)
		install(n)
	}
}

func testStartupReuse(t *testing.T) {
	ctx := context.Background()
	id := kadm.TopicID{1}
	for _, tc := range []struct {
		name   string
		id     kadm.TopicID
		mirror bool
	}{
		{"healthy", id, false},
		{"mirror source", id, true},
		{"legacy", kadm.TopicID{}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Exercise actual UUID and client construction without launching Kafka I/O.
			stopped, cancel := context.WithCancel(ctx)
			cancel()
			cfg := &config.KMonConfig{
				ProducerMonitoringTopic: identityTopic,
				ProducerKafkaConfig:     &config.KafkaConfig{SeedBrokers: []string{"127.0.0.1:19092"}},
			}
			if tc.mirror {
				cfg.ConsumerMonitoringTopic = "destination"
				cfg.ConsumerKafkaConfig = cfg.ProducerKafkaConfig
			}
			topic := namedRead(reversedTopic(tc.id))
			var previous *Monitor
			for range 2 {
				s := newTopicScript()
				k := &KMon{rootCtx: stopped, cfg: cfg, topicManager: s.tm, newMonitor: NewMonitorFromConfig}
				s.bindService(k)
				t.Cleanup(func() { runPromptly(t, k.monitorWG.Wait) })
				s.see(topic, 5)
				settings := settingsReply("LogAppendTime", "+01", "01800000")
				r := &settings.resources[0]
				for i := range r.Configs {
					r.Configs[i].Source = kmsg.ConfigSourceDefaultConfig
					r.Configs[i].Synonyms = []kadm.ConfigSynonym{{Key: r.Configs[i].Key}}
				}
				r.Configs = append(r.Configs, kadm.Config{Key: "unrelated", Sensitive: true})
				s.configReplies = []configReply{settings}
				require.NoError(t, s.pass(t, ctx))
				require.Equal(t, []string{"named", "brokers", "listing", "configs", "named", "named", "named", "named", "brokers", "listing"}, s.readLog)
				m := k.currentMonitor()
				require.NotNil(t, m)
				require.Equal(t, tc.mirror, m.isMirror)
				if tc.mirror {
					require.Equal(t, "destination", m.consumerTopic)
				}
				require.NotEmpty(t, m.instanceUUID)
				require.Zero(t, m.e2eStats[0].Len())
				if previous != nil {
					require.NotEqual(t, previous.instanceUUID, m.instanceUUID)
					require.NotSame(t, previous.e2eStats[0], m.e2eStats[0])
				}
				previous = m
				s.see(topic, 1)
				require.NoError(t, s.pass(t, ctx))
				require.Same(t, m, k.currentMonitor())
				require.Equal(t, []string{"install 2"}, s.events)
				require.Empty(t, s.requests)
				require.Len(t, s.configContexts, 1)
				require.Len(t, s.delays, 4)
				require.Equal(t, topicObservation{present: true, id: tc.id, partitions: 2}, s.tm.applied)
				require.ElementsMatch(t, []int32{0, 1}, s.tm.appliedBrokers.Items())
				require.Same(t, s.tm.appliedBrokers, s.tm.previousBrokerSet)
				require.Nil(t, s.tm.pending)
				runPromptly(t, k.monitorWG.Wait)
			}
		})
	}

	t.Run("legacy leader missing from live brokers", func(t *testing.T) {
		s := newTopicScript()
		check := trackReconciliation(t, s.tm)
		topic := namedRead(visibleTopic(kadm.TopicID{}, 3))
		offline := kadm.BrokerDetails{{NodeID: 0}, {NodeID: 2}}
		healthy := kadm.BrokerDetails{{NodeID: 0}, {NodeID: 1}, {NodeID: 2}}
		s.brokers = offline
		s.see(topic, 1)
		err := s.pass(t, ctx)
		require.ErrorIs(t, err, kerr.LeaderNotAvailable)
		require.ErrorContains(t, err, `"producer"[1]`)
		require.Empty(t, s.events)
		require.Empty(t, s.requests)
		require.Nil(t, s.tm.pending)
		require.False(t, s.tm.applied.present)
		check(0, 1, 0)

		// The loss can also first appear in the final broker list.
		s.brokers = healthy
		s.onConfig = func(context.Context) { s.brokers = offline }
		s.see(topic, 5)
		s.configReplies = []configReply{matchingSettings()}
		require.ErrorIs(t, s.pass(t, ctx), kerr.LeaderNotAvailable)
		require.Empty(t, s.events)
		require.Empty(t, s.requests)
		require.Nil(t, s.tm.pending)
		check(0, 2, 0)

		s.brokers = healthy
		s.onConfig = nil
		s.see(topic, 5)
		s.configReplies = []configReply{matchingSettings()}
		require.NoError(t, s.pass(t, ctx))
		require.Equal(t, []string{"install 3"}, s.events)
		require.Empty(t, s.requests)
		check(0, 2, 1)
	})

	for _, tc := range []struct {
		path   string
		leader int32
		err    error
	}{
		{"named", -1, nil},
		{"listing", -1, fmt.Errorf("broker: %w", kerr.LeaderNotAvailable)},
		{"both", 1, kerr.LeaderNotAvailable},
		{"leader missing from live brokers", 1, nil},
		{"final discovery", -1, kerr.LeaderNotAvailable},
	} {
		t.Run(tc.path, func(t *testing.T) {
			healthy, lost := visibleTopic(id, 3), visibleTopic(id, 3)
			p := lost.Partitions[1]
			p.Leader, p.Err = tc.leader, tc.err
			lost.Partitions[1] = p
			named, listed := healthy, healthy
			if tc.path == "named" || tc.path == "both" {
				named = lost
			}
			if tc.path != "named" {
				listed = lost
			}
			s := newTopicScript()
			s.brokers = kadm.BrokerDetails{{NodeID: 0}, {NodeID: 2}}
			s.see(namedRead(named), 5)
			if tc.path != "final discovery" {
				s.listAt(1, namedRead(listed).topics)
			}
			s.listAt(2, namedRead(listed).topics)
			s.configReplies = []configReply{matchingSettings()}
			testDegradedService(t, s, lost, healthy)
		})
	}
}

func testDegradedService(t *testing.T, s *topicScript, lost, healthy kadm.TopicDetail) {
	ctx, cancel := context.WithCancel(context.Background())
	tm := s.tm
	client := newProbeClient()
	client.mode[1] = holdCallback
	baseline := readMeasurementCounts(t)
	k := &KMon{rootCtx: ctx, topicManager: tm}
	var clock *manualClock
	k.newMonitor = func(_ *config.KMonConfig, n int) (*Monitor, error) {
		m := NewMonitorWithClients(client, identityTopic, client, uuid.NewString(), n, time.Hour, time.Minute, false)
		clock = useQuantileClock(m)
		m.clock.warmupTimer = func(time.Duration) *time.Timer { return time.NewTimer(0) }
		return m, nil
	}
	s.bindService(k)
	t.Cleanup(func() {
		cancel()
		runPromptly(t, k.monitorWG.Wait)
	})
	var retry incidentRetry
	defer retry.cancel()
	controlRetries(tm)
	check := func(reason passReason) {
		t.Helper()
		require.NoError(t, tm.checkTopic(ctx, reason, nil, &retry))
		s.checkReads(t)
	}
	check(scheduledPass)
	m := k.currentMonitor()
	require.NotNil(t, m)
	await(t, client.polling)
	probes := client.takeProbes(t, 3)
	for i := range 3 {
		require.Contains(t, probes, i)
		require.Equal(t, m.instanceUUID, string(probes[i].record.Key))
	}
	stalled := probes[1]
	stalled.complete(&stalled.record, kerr.LeaderNotAvailable)
	originalID := m.instanceUUID
	windows := func(m *Monitor) []*stats.Stats {
		var all []*stats.Stats
		for i := range 3 {
			all = append(all, m.producerAckStats[i], m.p2bStats[i], m.b2cStats[i], m.e2eStats[i])
		}
		return all
	}
	original := windows(m)
	unchanged := func() {
		t.Helper()
		require.Same(t, m, k.currentMonitor())
		require.Equal(t, originalID, m.instanceUUID)
		require.Same(t, client, m.producerClient)
		require.Same(t, client, m.consumerClient)
		for i, w := range windows(m) {
			require.Same(t, original[i], w)
		}
		require.Equal(t, topicObservation{present: true, id: healthy.ID, partitions: 3}, tm.applied)
		require.ElementsMatch(t, []int32{0, 1, 2}, tm.appliedBrokers.Items())
		require.Same(t, tm.appliedBrokers, tm.previousBrokerSet)
		require.Nil(t, tm.pending)
		require.Empty(t, s.requests)
		require.Equal(t, []string{"install 3"}, s.events)
		require.Len(t, s.configContexts, 1)
		require.Len(t, s.delays, 4)
	}
	unchanged()
	round := func(err error) {
		clock.advance(t, time.Second)
		m.publishProbeBatch(ctx)
		for i, probe := range client.takeProbes(t, 3) {
			if i == 1 {
				probe.complete(&probe.record, err)
			}
			probe.record.Timestamp = clock.Now()
			m.handleConsumedRecord(&probe.record, clock.Now())
		}
	}
	round(kerr.LeaderNotAvailable)
	for range 2 {
		s.see(namedRead(lost), 1)
		check(scheduledPass)
		unchanged()
	}
	m.incident.Store(&staleIncident{instanceUUID: originalID})
	m.wakeManager()
	s.see(namedRead(lost), 1)
	before := len(s.readLog)
	check(incidentWake)
	require.Equal(t, []string{"named"}, s.readLog[before:])
	unchanged()
	m.incident.Store(nil)
	s.brokers = append(s.brokers, kadm.BrokerDetail{NodeID: 1})
	s.see(namedRead(healthy), 1)
	check(scheduledPass)
	unchanged()
	require.Equal(t, 5, s.discoveries)
	requireFreshness(t, 1_700_000_001, 0, 1_700_000_001)
	baseline.check(t, m, [3]int{2, 0, 2}, [3]int{0, 2, 0}, [3]int{1, 0, 1})
	round(nil)
	baseline.check(t, m, [3]int{3, 1, 3}, [3]int{0, 2, 0}, [3]int{2, 1, 2})
	requireFreshness(t, 1_700_000_002, 1_700_000_002, 1_700_000_002)
	unchanged()
	cancel()
	runPromptly(t, k.monitorWG.Wait)
	client.requireClosed(t, [3]int{3, 3, 3})
}

func testStartupSettings(t *testing.T) {
	ctx := context.Background()
	id := kadm.TopicID{1}
	a := namedRead(visibleTopic(id, 2))
	wrong := settingsReply("CreateTime", "1", "1800000")
	for _, tc := range []struct {
		name string
		edit func(*configReply)
	}{
		{"denied", func(r *configReply) { r.err = kerr.TopicAuthorizationFailed }},
		{"timeout", func(r *configReply) { r.err = context.DeadlineExceeded }},
		{"partial", func(r *configReply) {
			r.err = &kadm.ShardErrors{Name: "DescribeConfigs", Errs: []kadm.ShardError{{Err: kerr.NetworkException}}}
		}},
		{"missing resource", func(r *configReply) { r.resources = nil }},
		{"wrong resource", func(r *configReply) { r.resources[0].Name = "destination" }},
		{"extra resource", func(r *configReply) { r.resources = append(r.resources, r.resources[0]) }},
		{"resource denied", func(r *configReply) { r.resources[0].Err = kerr.TopicAuthorizationFailed }},
		{"resource absent", func(r *configReply) { r.resources[0].Err = kerr.UnknownTopicOrPartition }},
		{"missing key", func(r *configReply) { r.resources[0].Configs = r.resources[0].Configs[:2] }},
		{"duplicate", func(r *configReply) {
			r.resources[0].Configs = append(r.resources[0].Configs, r.resources[0].Configs[0])
		}},
		{"nil", func(r *configReply) { r.resources[0].Configs[1].Value = nil }},
		{"sensitive", func(r *configReply) { r.resources[0].Configs[2].Sensitive = true }},
		{"unknown type", func(r *configReply) { *r.resources[0].Configs[0].Value = "secret" }},
		{"invalid minimum", func(r *configReply) { *r.resources[0].Configs[1].Value = "0" }},
		{"overflow minimum", func(r *configReply) { *r.resources[0].Configs[1].Value = "2147483648" }},
		{"invalid retention", func(r *configReply) { *r.resources[0].Configs[2].Value = "-2" }},
		{"overflow retention", func(r *configReply) { *r.resources[0].Configs[2].Value = "9223372036854775808" }},
		{"nondecimal", func(r *configReply) { *r.resources[0].Configs[2].Value = "0x20" }},
		{"malformed", func(r *configReply) { *r.resources[0].Configs[2].Value = "secret" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newTopicScript()
			bad := settingsReply("CreateTime", "1", "1800000") // A known difference cannot mask an unreadable key.
			bad.resources[0].ErrMessage = "secret"
			tc.edit(&bad)
			s.configReplies = []configReply{bad}
			s.see(a, 1)
			err := s.pass(t, ctx)
			require.ErrorContains(t, err, "describe topic configs")
			require.ErrorContains(t, err, identityTopic)
			require.NotContains(t, err.Error(), "secret")
			require.Nil(t, s.tm.pending)
			require.False(t, s.tm.applied.present)
			require.Empty(t, s.events)
			require.Empty(t, s.requests)
			s.see(a, 5)
			s.configReplies = []configReply{matchingSettings()}
			require.NoError(t, s.pass(t, ctx))
			require.Equal(t, []string{"install 2"}, s.events)
			require.Len(t, s.configContexts, 2)
			require.NotSame(t, s.configContexts[0], s.configContexts[1])
		})
	}
	for _, n := range []int{1, 2} {
		t.Run(fmt.Sprintf("cancel on read %d", n), func(t *testing.T) {
			parent, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()
			s := newTopicScript()
			s.see(a, 1+4*(n-1))
			s.configReplies = []configReply{wrong, wrong}[:n]
			s.onConfig = func(context.Context) {
				if len(s.configContexts) == n {
					cancel()
				}
			}
			require.ErrorIs(t, s.pass(t, parent), context.Canceled)
			want, _ := parent.Deadline()
			for _, child := range s.configContexts {
				got, ok := child.Deadline()
				require.True(t, ok)
				require.Equal(t, want, got)
				require.Same(t, s.configContexts[0], child)
			}
			require.Len(t, s.delays, 4*(n-1))
			require.Empty(t, s.events)
			require.Empty(t, s.requests)
			require.Nil(t, s.tm.pending)
		})
	}

	for _, tc := range []struct {
		name string
		next configReply
	}{
		{"corrected", matchingSettings()},
		{"different mismatch", settingsReply("CreateTime", "1", "-1")},
		{"denied on recheck", configReply{err: kerr.TopicAuthorizationFailed}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newTopicScript()
			s.see(a, 5)
			s.configReplies = []configReply{wrong, tc.next}
			require.Error(t, s.pass(t, ctx))
			require.Len(t, s.delays, 4)
			require.Len(t, s.configContexts, 2)
			require.Empty(t, s.events)
			require.Empty(t, s.requests)
			require.Nil(t, s.tm.pending)
		})
	}
	for _, tc := range []struct {
		name string
		next kadm.TopicDetail
	}{
		{"ID", visibleTopic(kadm.TopicID{2}, 2)},
		{"placement", reversedTopic(id)},
	} {
		t.Run("changed "+tc.name+" during confirmation", func(t *testing.T) {
			s := newTopicScript()
			s.see(a, 3)
			s.see(namedRead(tc.next), 5)
			s.configReplies = []configReply{wrong, matchingSettings()}
			require.NoError(t, s.pass(t, ctx))
			require.Len(t, s.delays, 7)
			require.Equal(t, 3, s.discoveries)
			require.Equal(t, []string{"install 2"}, s.events)
			require.Equal(t, tc.next.ID, s.tm.applied.id)
			require.Empty(t, s.requests)
		})
		t.Run("changed "+tc.name+" after second read", func(t *testing.T) {
			s := newTopicScript()
			s.see(a, 5)
			s.configReplies = []configReply{wrong, wrong}
			s.listAt(2, namedRead(tc.next).topics)
			require.ErrorContains(t, s.pass(t, ctx), "conflicting")
			require.Empty(t, s.events)
			require.Empty(t, s.requests)
			require.Nil(t, s.tm.pending)
		})
	}
	t.Run("wait for a matching listing before reading settings", func(t *testing.T) {
		s := newTopicScript()
		s.listAt(1, kadm.TopicDetails{})
		s.see(a, 6)
		s.configReplies = []configReply{matchingSettings()}
		require.NoError(t, s.pass(t, ctx))
		require.Equal(t, []string{
			"named", "brokers", "listing",
			"named", "brokers", "listing", "configs",
			"named", "named", "named", "named", "brokers", "listing",
		}, s.readLog)
		require.Len(t, s.delays, 5)
		require.Equal(t, []string{"install 2"}, s.events)
		require.Empty(t, s.requests)
	})

	t.Run("new broker after second read", func(t *testing.T) {
		s := newTopicScript()
		s.see(a, 5)
		s.configReplies = []configReply{wrong, wrong}
		s.onConfig = func(context.Context) {
			if len(s.configContexts) == 2 {
				s.brokers = append(s.brokers, kadm.BrokerDetail{NodeID: 2})
			}
		}
		require.ErrorContains(t, s.pass(t, ctx), "broker set changed")
		require.Empty(t, s.events)
		require.Empty(t, s.requests)
		require.Nil(t, s.tm.pending)
	})
}

func testStartupCorrection(t *testing.T) {
	ctx := context.Background()
	id := kadm.TopicID{1}
	a := namedRead(visibleTopic(id, 2))
	b := namedRead(visibleTopic(kadm.TopicID{2}, 2))
	missing := namedRead(kadm.TopicDetail{Topic: identityTopic, Err: kerr.UnknownTopicOrPartition})
	wrong := settingsReply("CreateTime", "1", "1800000")
	repeated := visibleTopic(id, 2)
	repeated.Partitions[1] = kadm.PartitionDetail{Topic: identityTopic, Partition: 1, Leader: 0, Replicas: []int32{0}}
	for _, tc := range []struct {
		name    string
		replies []configReply
	}{
		{"timestamp", []configReply{wrong, wrong}},
		{"minimum", []configReply{settingsReply("LogAppendTime", "02", "1800000"), settingsReply("LogAppendTime", "+2", "1800000")}},
		{"retention", []configReply{settingsReply("LogAppendTime", "1", "-1"), settingsReply("LogAppendTime", "1", "-1")}},
		{"repeated sole replica", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newTopicScript()
			s.configReplies = tc.replies
			if tc.replies == nil {
				s.see(namedRead(repeated), 5)
			} else {
				s.see(a, 5)
			}
			s.see(missing, 5)
			s.see(b, 5)
			require.NoError(t, s.pass(t, ctx))
			if tc.replies != nil {
				require.Equal(t, []string{"named", "brokers", "listing", "configs", "named", "named", "named", "named", "configs", "brokers", "listing"}, s.readLog[:11])
				require.Same(t, s.configContexts[0], s.configContexts[1])
			}
			require.Len(t, s.configContexts, len(tc.replies))
			require.Len(t, s.delays, 12)
			require.Equal(t, []string{"withdraw", "delete", "create", "install 2"}, s.events)
			require.Len(t, s.requests, 2)
			requireDeleteID(t, s.requests[0], id)
			requireManagedCreate(t, s.requests[1], 0, 1)
			require.Equal(t, kadm.TopicID{2}, s.tm.applied.id)
			require.Nil(t, s.tm.pending)
		})
	}

	t.Run("degraded settings before and during pending repair", func(t *testing.T) {
		s := newTopicScript()
		attempt := func() error {
			s.see(a, 5)
			s.configReplies = []configReply{wrong, wrong}
			return s.pass(t, ctx)
		}
		s.brokers = s.brokers[:1]
		for range 2 {
			require.ErrorContains(t, attempt(), "broker 1")
			require.Empty(t, s.events)
			require.Empty(t, s.requests)
			require.Nil(t, s.tm.pending)
		}
		s.brokers = append(s.brokers, kadm.BrokerDetail{NodeID: 1})
		s.reply = func(kmsg.Request) (kmsg.Response, error) {
			return deleteReply(id, kerr.TopicAuthorizationFailed.Code), nil
		}
		require.ErrorIs(t, attempt(), kerr.TopicAuthorizationFailed)
		requireDeleteID(t, s.requests[0], id)
		pending := s.tm.pending
		require.Equal(t, &removalTarget{id: id, startup: true}, pending.removal)
		s.brokers = s.brokers[:1]
		for range 2 {
			require.ErrorContains(t, attempt(), "broker 1")
			require.Same(t, pending, s.tm.pending)
			require.ElementsMatch(t, []int32{0, 1}, s.tm.pending.brokers.Items())
		}
		s.brokers = append(s.brokers, kadm.BrokerDetail{NodeID: 1})
		s.configReplies = []configReply{{err: kerr.TopicAuthorizationFailed}}
		s.see(a, 1)
		require.ErrorIs(t, s.pass(t, ctx), kerr.TopicAuthorizationFailed)
		require.Same(t, pending, s.tm.pending)
		s.configReplies = []configReply{matchingSettings()}
		s.see(a, 5)
		require.NoError(t, s.pass(t, ctx))
		require.Nil(t, s.tm.pending)
		require.Equal(t, id, s.tm.applied.id)
		require.Equal(t, []string{"withdraw", "delete", "install 2"}, s.events)
		require.Len(t, s.requests, 1)
	})

	t.Run("recheck placement and settings before retrying rejected delete", func(t *testing.T) {
		s := newTopicScript()
		s.see(namedRead(repeated), 5)
		s.reply = func(kmsg.Request) (kmsg.Response, error) {
			return deleteReply(id, kerr.NotController.Code), nil
		}
		require.ErrorIs(t, s.pass(t, ctx), kerr.NotController)
		require.Empty(t, s.configContexts)
		require.Equal(t, &removalTarget{id: id, startup: true}, s.tm.pending.removal)

		// Placement has been corrected, but settings still require repair.
		s.reply = nil
		s.see(namedRead(reversedTopic(id)), 5)
		s.configReplies = []configReply{wrong, wrong}
		s.see(missing, 5)
		s.see(b, 5)
		require.NoError(t, s.pass(t, ctx))
		require.Len(t, s.configContexts, 2)
		require.Len(t, s.delays, 16)
		require.Equal(t, []string{"withdraw", "delete", "delete", "create", "install 2"}, s.events)
		require.Len(t, s.requests, 3)
		requireDeleteID(t, s.requests[0], id)
		requireDeleteID(t, s.requests[1], id)
		requireManagedCreate(t, s.requests[2], 0, 1)
		require.Nil(t, s.tm.pending)
	})

	t.Run("ambiguous delete protects replicated winner", func(t *testing.T) {
		s := newTopicScript()
		s.see(a, 5)
		s.configReplies = []configReply{wrong, wrong}
		s.reply = func(kmsg.Request) (kmsg.Response, error) { return nil, context.DeadlineExceeded }
		require.ErrorIs(t, s.pass(t, ctx), context.DeadlineExceeded)
		requireDeleteID(t, s.requests[0], id)
		require.False(t, s.tm.ids.isRetired(id))
		winner := reversedTopic(kadm.TopicID{2})
		p := winner.Partitions[0]
		p.Replicas = []int32{1, 0}
		winner.Partitions[0] = p
		s.see(namedRead(winner), 5)
		require.NoError(t, s.pass(t, ctx))
		require.Equal(t, winner.ID, s.tm.applied.id)
		require.Nil(t, s.tm.pending)
		require.Equal(t, []string{"withdraw", "delete", "install 2"}, s.events)
		require.Len(t, s.requests, 1)
		require.Len(t, s.configContexts, 2)
	})

	for _, failure := range []error{kerr.TopicAuthorizationFailed, context.DeadlineExceeded} {
		t.Run("legacy settings "+failure.Error(), func(t *testing.T) {
			s := newTopicScript()
			legacy := namedRead(visibleTopic(kadm.TopicID{}, 2))
			s.see(legacy, 6)
			s.configReplies = []configReply{wrong, wrong}
			s.deleteErr = failure
			require.ErrorIs(t, s.pass(t, ctx), failure)
			require.Equal(t, []string{"named", "brokers", "listing", "configs", "named", "named", "named", "named", "configs", "brokers", "listing", "named"}, s.readLog)
			require.Len(t, s.delays, 4)
			require.NotNil(t, s.tm.pending)
			if failure == kerr.TopicAuthorizationFailed {
				require.Equal(t, &removalTarget{startup: true}, s.tm.pending.removal)
				s.configReplies = []configReply{matchingSettings()}
			} else {
				require.Nil(t, s.tm.pending.removal)
			}
			s.see(legacy, 5)
			require.NoError(t, s.pass(t, ctx))
			require.Equal(t, []string{"withdraw", "failed delete " + identityTopic, "install 2"}, s.events)
			require.Nil(t, s.tm.pending)
			require.Empty(t, s.requests)
		})
	}
}
