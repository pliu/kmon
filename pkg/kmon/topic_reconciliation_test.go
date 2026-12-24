package kmon

import (
	"context"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/pliu/kmon/pkg/config"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func testScheduledReplacement(t *testing.T) {
	s := newTopicScript()
	tm := s.tm
	// As in TestKMonLifecycle, run the real callbacks with monitor I/O disabled.
	stopped, stop := context.WithCancel(context.Background())
	stop()
	k := &KMon{
		rootCtx:      stopped,
		topicManager: tm,
		newMonitor:   NewMonitorFromConfig,
		cfg: &config.KMonConfig{
			ProducerMonitoringTopic: identityTopic,
			ProducerKafkaConfig:     &config.KafkaConfig{SeedBrokers: []string{"127.0.0.1:19092"}},
		},
	}
	s.bindService(k)

	a, b := kadm.TopicID{1}, kadm.TopicID{2}
	s.see(namedRead(kadm.TopicDetail{Topic: identityTopic, Err: kerr.UnknownTopicOrPartition}), 5)
	s.see(namedRead(visibleTopic(a, 2)), 5)
	ticks := make(chan time.Time, 1)
	read := make(chan struct{}, 1)
	s.read = func(ctx context.Context, names ...string) (kadm.TopicDetails, error) {
		topics, err := s.defaultTopics(ctx, names...)
		if len(names) == 1 && len(s.reads) == 0 {
			select {
			case read <- struct{}{}:
			case <-ctx.Done():
			}
		}
		return topics, err
	}
	t.Cleanup(func() { runPromptly(t, k.monitorWG.Wait) })
	s.start(t, ticks)

	var first, second *Monitor
	var secondUUID string
	for i, step := range []struct {
		id        kadm.TopicID
		sightings int
		offline   bool
	}{{a, 5, false}, {b, 5, false}, {b, 1, true}, {b, 1, true}, {b, 1, false}} {
		if i > 0 {
			td := visibleTopic(step.id, 2)
			s.brokers = kadm.BrokerDetails{{NodeID: 0}, {NodeID: 1}}
			if step.offline {
				s.brokers = s.brokers[:1]
				p := td.Partitions[1]
				p.Leader = -1
				td.Partitions[1] = p
			}
			s.see(namedRead(td), step.sightings)
			ticks <- time.Time{}
		}
		await(t, read)
		tm.reconcileMu.Lock()
		m := k.currentMonitor()
		tm.reconcileMu.Unlock()
		require.NoError(t, s.unexpectedRead)
		require.NotNil(t, m)
		require.Equal(t, step.id, tm.applied.id)
		require.Len(t, s.requests, 1)
		requireManagedCreate(t, s.requests[0], 0, 1)
		switch i {
		case 0:
			first = m
			require.Equal(t, []string{"withdraw", "create", "install 2"}, s.events)
		case 1:
			second = m
			secondUUID = m.instanceUUID
			require.NotSame(t, first, second)
			require.NotEmpty(t, second.instanceUUID)
			require.NotEqual(t, first.instanceUUID, second.instanceUUID)
			require.NotSame(t, first.producerClient, second.producerClient)
			require.NotSame(t, first.e2eStats[0], second.e2eStats[0])
		default:
			require.Same(t, second, m)
			require.Equal(t, secondUUID, m.instanceUUID)
		}
	}
	require.Equal(t, []string{"withdraw", "create", "install 2", "withdraw", "install 2"}, s.events)
	require.Len(t, s.delays, 12)
	require.Equal(t, 9, s.discoveries)
}

func testTopicRepairs(t *testing.T) {
	t.Run("startup correction", testStartupCorrection)
	ctx := context.Background()
	idA, idB, idC := kadm.TopicID{1}, kadm.TopicID{2}, kadm.TopicID{3}
	a := namedRead(visibleTopic(idA, 2))
	b := namedRead(visibleTopic(idB, 2))
	c := namedRead(visibleTopic(idC, 2))
	wrong := namedRead(visibleTopic(idA, 1))
	legacy := namedRead(visibleTopic(kadm.TopicID{}, 2))
	missing := namedRead(kadm.TopicDetail{Topic: identityTopic, Err: kerr.UnknownTopicOrPartition})
	denied := metadataRead{err: kerr.TopicAuthorizationFailed}
	running := func(t *testing.T, installed metadataRead) *topicScript {
		t.Helper()
		s := newTopicScript()
		s.see(missing, 5)
		s.see(installed, 5)
		require.NoError(t, s.pass(t, ctx))
		s.events, s.requests, s.delays = nil, nil, nil
		return s
	}

	t.Run("assignment change starts a fresh confirmation", func(t *testing.T) {
		s := running(t, a)
		moved := visibleTopic(idB, 2)
		moved.Partitions[1] = kadm.PartitionDetail{Topic: identityTopic, Partition: 1, Leader: 0, Replicas: []int32{0, 1}}
		before := s.discoveries
		s.see(b, 3)
		s.see(namedRead(moved), 5)
		s.listAt(2, namedRead(moved).topics)
		s.listAt(3, namedRead(moved).topics)
		require.NoError(t, s.pass(t, ctx))
		require.Equal(t, before+3, s.discoveries)
		require.Len(t, s.delays, 7)
		require.Equal(t, []string{"withdraw", "install 2"}, s.events)
		require.Empty(t, s.requests)
	})

	t.Run("return to applied ID needs fresh corroboration", func(t *testing.T) {
		s := running(t, a)
		s.see(b, 2)
		s.see(a, 1)
		s.listAt(2, b.topics)
		require.ErrorContains(t, s.pass(t, ctx), "conflicting")
		require.Len(t, s.delays, 2)
		require.Empty(t, s.events)
		require.Empty(t, s.requests)
		require.Nil(t, s.tm.pending)
	})

	t.Run("final placement contradicts named assignment", func(t *testing.T) {
		s := running(t, a)
		listed := visibleTopic(idB, 2)
		listed.Partitions[1] = kadm.PartitionDetail{Topic: identityTopic, Partition: 1, Leader: 0, Replicas: []int32{0}}
		s.see(b, 5)
		s.listAt(2, namedRead(listed).topics)
		require.ErrorContains(t, s.pass(t, ctx), "conflicting")
		require.Len(t, s.delays, 4)
		require.Empty(t, s.events)
		require.Empty(t, s.requests)
		require.Equal(t, idA, s.tm.applied.id)
		require.Nil(t, s.tm.pending)
	})

	t.Run("incomplete discovery requires two complete rechecks", func(t *testing.T) {
		s := running(t, a)
		s.see(wrong, 5)
		s.listAt(1, kadm.TopicDetails{identityTopic: wrong.topics[identityTopic], "other": {Topic: "other", Err: kerr.TopicAuthorizationFailed}})
		s.listAt(2, wrong.topics)
		s.listAt(3, a.topics)
		require.ErrorContains(t, s.pass(t, ctx), "conflicting")
		require.Empty(t, s.events)
		require.Empty(t, s.requests)
		require.Nil(t, s.tm.pending)
	})

	// Three physical partitions on two brokers require correction when healthy.
	extra := visibleTopic(idB, 3)
	extra.Partitions[2] = kadm.PartitionDetail{Topic: identityTopic, Partition: 2, Leader: 0, Replicas: []int32{0}}
	lost := cloneTopics(namedRead(extra).topics)
	p := lost[identityTopic].Partitions[1]
	p.Err = fmt.Errorf("transient: %w", kerr.LeaderNotAvailable)
	lost[identityTopic].Partitions[1] = p

	replicaError := func(topics kadm.TopicDetails) metadataRead {
		failed := cloneTopics(topics)
		p := failed[identityTopic].Partitions[0]
		p.Err = fmt.Errorf("transient: %w", kerr.ReplicaNotAvailable)
		failed[identityTopic].Partitions[0] = p
		return metadataRead{topics: failed}
	}
	partial := namedRead(visibleTopic(idB, 3)) // Only this response assigns missing broker 2.
	partial.err = kerr.NetworkException
	for _, tc := range []struct {
		phase string
		retry metadataRead
	}{
		{phase: "initial listing"},
		{phase: "intermediate named"},
		{"topic leader error", namedRead(kadm.TopicDetail{Topic: identityTopic, Err: fmt.Errorf("transient: %w", kerr.LeaderNotAvailable)})},
		{"partition replica error", replicaError(namedRead(extra).topics)},
		{"replica error before leader loss", replicaError(namedRead(extra).topics)},
		{"failed retry", replicaError(lost)},
		{"request broker error", metadataRead{err: kerr.BrokerNotAvailable}},
		{"partial transport reply", partial},
		{phase: "predecessor recheck"},
		{phase: "predecessor retry"},
		{phase: "final listing"},
	} {
		phase := tc.phase
		t.Run("veto on "+phase, func(t *testing.T) {
			s := running(t, a)
			before := s.discoveries
			waits := 4
			switch phase {
			case "initial listing":
				s.listAt(1, lost)
				s.see(namedRead(extra), 5)
			case "intermediate named":
				s.see(namedRead(extra), 2)
				s.see(metadataRead{topics: lost}, 1)
				s.see(namedRead(extra), 2)
			case "predecessor recheck", "predecessor retry":
				s.tm.ids.candidates[idB] = candidate{predatesInstall: true}
				s.see(namedRead(extra), 5)
				if phase == "predecessor retry" {
					s.see(partial, 1)
					s.see(namedRead(extra), 1)
					waits++
				} else {
					s.see(metadataRead{topics: lost}, 1)
				}
				waits++
			case "final listing":
				s.see(namedRead(extra), 5)
				s.listAt(2, lost)
			default:
				// The failed read is retried between healthy sightings.
				s.see(namedRead(extra), 2)
				s.see(tc.retry, 1)
				s.see(namedRead(extra), 3)
				if phase == "replica error before leader loss" {
					s.listAt(2, lost)
				}
				waits++
			}
			err := s.pass(t, ctx)
			require.ErrorContains(t, err, "cannot correct topic")
			switch phase {
			case "partition replica error", "replica error before leader loss":
				require.ErrorContains(t, err, "partition 0")
				require.ErrorIs(t, err, kerr.ReplicaNotAvailable)
			case "request broker error":
				require.ErrorIs(t, err, kerr.BrokerNotAvailable)
			case "partial transport reply", "predecessor retry":
				require.ErrorContains(t, err, "broker 2")
			case "failed retry":
				require.ErrorContains(t, err, "partition")
			default:
				require.ErrorIs(t, err, kerr.LeaderNotAvailable)
			}
			require.Len(t, s.delays, waits)
			require.Equal(t, before+2, s.discoveries)
			require.Empty(t, s.requests)
			require.Empty(t, s.events)
			require.Nil(t, s.tm.pending)
			require.Equal(t, idA, s.tm.applied.id)

			s.see(namedRead(extra), 5)
			if s.tm.ids.candidates[idB].predatesInstall {
				s.see(namedRead(extra), 1)
			}
			s.see(missing, 5)
			s.see(c, 5)
			require.NoError(t, s.pass(t, ctx))
			require.Equal(t, []string{"withdraw", "delete", "create", "install 2"}, s.events)
			requireDeleteID(t, s.requests[0], idB)
			requireManagedCreate(t, s.requests[1], 0, 1)
		})
	}

	t.Run("offline follower on final legacy recheck", func(t *testing.T) {
		s := running(t, legacy)
		layout := visibleTopic(kadm.TopicID{}, 1)
		p := layout.Partitions[0]
		p.Replicas = []int32{0, 1}
		layout.Partitions[0] = p
		s.see(namedRead(layout), 5)
		p.OfflineReplicas = []int32{1}
		layout.Partitions[0] = p
		s.see(namedRead(layout), 1)
		err := s.pass(t, ctx)
		require.ErrorContains(t, err, "partition 0")
		require.ErrorContains(t, err, "offline replica 1")
		require.Len(t, s.delays, 4)
		require.Empty(t, s.events)
		require.Empty(t, s.requests)
		require.Nil(t, s.tm.pending)
	})

	t.Run("missing live target without offline flag", func(t *testing.T) {
		s := running(t, a)
		s.brokers[1].NodeID = 2
		s.see(a, 5)
		require.ErrorContains(t, s.pass(t, ctx), "broker 1")
		require.Empty(t, s.events)
		require.Empty(t, s.requests)
		require.Nil(t, s.tm.pending)
		require.ElementsMatch(t, []int32{0, 1}, s.tm.appliedBrokers.Items())
	})

	t.Run("degraded pending delete retains target", func(t *testing.T) {
		s := running(t, a)
		s.see(namedRead(extra), 5)
		s.reply = func(kmsg.Request) (kmsg.Response, error) {
			return deleteReply(idB, kerr.TopicAuthorizationFailed.Code), nil
		}
		require.ErrorIs(t, s.pass(t, ctx), kerr.TopicAuthorizationFailed)
		pending := s.tm.pending
		target := pending.brokers
		s.see(namedRead(extra), 4)
		s.see(metadataRead{topics: lost}, 1)
		s.listAt(2, namedRead(extra).topics)
		require.ErrorIs(t, s.pass(t, ctx), kerr.LeaderNotAvailable)
		require.Same(t, pending, s.tm.pending)
		require.Same(t, target, s.tm.pending.brokers)
		require.Equal(t, []string{"withdraw", "delete"}, s.events)
		require.Len(t, s.requests, 1)
		requireDeleteID(t, s.requests[0], idB)
	})

	for _, retry := range []struct {
		name string
		read metadataRead
	}{
		{"smaller create", missing}, {"smaller installation", b},
	} {
		t.Run("pending repair blocks "+retry.name, func(t *testing.T) {
			s := running(t, a)
			s.brokers = append(s.brokers, kadm.BrokerDetail{NodeID: 2})
			s.see(missing, 5)
			s.reply = func(kmsg.Request) (kmsg.Response, error) { return nil, context.DeadlineExceeded }
			require.ErrorIs(t, s.pass(t, ctx), context.DeadlineExceeded)
			pending := s.tm.pending
			target := pending.brokers
			s.brokers = s.brokers[:2]
			td := visibleTopic(idC, 2)
			p := td.Partitions[1]
			p.Leader = -1
			td.Partitions[1] = p
			s.see(namedRead(td), 1)
			s.see(retry.read, 5)
			require.ErrorIs(t, s.pass(t, ctx), kerr.LeaderNotAvailable)
			require.Same(t, pending, s.tm.pending)
			require.Same(t, target, s.tm.pending.brokers)
			require.ElementsMatch(t, []int32{0, 1, 2}, target.Items())
			require.Equal(t, idA, s.tm.applied.id)
			require.Equal(t, []string{"withdraw", "create"}, s.events)
			require.Len(t, s.requests, 1)
			requireManagedCreate(t, s.requests[0], 0, 1, 2)
		})
	}

	for _, retry := range []struct {
		name string
		read metadataRead
	}{
		{"absent topic", missing}, {"smaller winner", b},
	} {
		t.Run("pending broker missing without replicas/"+retry.name, func(t *testing.T) {
			s := running(t, a)
			s.brokers = append(s.brokers, kadm.BrokerDetail{NodeID: 2})
			s.see(a, 5)
			s.see(missing, 5)
			s.reply = func(req kmsg.Request) (kmsg.Response, error) {
				if _, ok := req.(*kmsg.DeleteTopicsRequest); ok {
					return deleteReply(idA, 0), nil
				}
				return createReply(kerr.InvalidReplicaAssignment.Code), nil
			}
			require.ErrorIs(t, s.pass(t, ctx), kerr.InvalidReplicaAssignment)
			require.Len(t, s.requests, 2)
			requireDeleteID(t, s.requests[0], idA)
			requireManagedCreate(t, s.requests[1], 0, 1, 2)
			pending := s.tm.pending
			target := pending.brokers

			// Only the pending set remembers broker 2 after the failed create.
			s.reply, s.delays = nil, nil
			s.brokers = s.brokers[:2]
			s.see(retry.read, 5)
			require.ErrorContains(t, s.pass(t, ctx), "broker 2")
			require.Len(t, s.delays, 4)
			require.Same(t, pending, s.tm.pending)
			require.Same(t, target, s.tm.pending.brokers)
			require.ElementsMatch(t, []int32{0, 1, 2}, target.Items())
			require.Equal(t, idA, s.tm.applied.id)
			require.Equal(t, []string{"withdraw", "delete", "create"}, s.events)
			require.Len(t, s.requests, 2)

			s.brokers = append(s.brokers, kadm.BrokerDetail{NodeID: 2})
			s.see(missing, 5)
			s.see(namedRead(visibleTopic(idC, 3)), 5)
			require.NoError(t, s.pass(t, ctx))
			require.Nil(t, s.tm.pending)
			require.Equal(t, []string{"withdraw", "delete", "create", "create", "install 3"}, s.events)
			requireManagedCreate(t, s.requests[2], 0, 1, 2)
		})
	}

	t.Run("lost larger candidate prevents smaller creation", func(t *testing.T) {
		s := running(t, a)
		s.see(metadataRead{topics: lost}, 1)
		s.see(missing, 5)
		require.ErrorIs(t, s.pass(t, ctx), kerr.LeaderNotAvailable)
		require.Len(t, s.delays, 5)
		require.Empty(t, s.events)
		require.Empty(t, s.requests)
		require.Nil(t, s.tm.pending)
		require.Equal(t, idA, s.tm.applied.id)
	})

	for _, source := range []string{"named", "listing"} {
		t.Run("missing broker previously seen only in "+source, func(t *testing.T) {
			s := newTopicScript()
			s.brokers = append(s.brokers, kadm.BrokerDetail{NodeID: 2})
			three := namedRead(visibleTopic(idB, 3))
			// Only one metadata path sees the assignment at discovery two.
			s.see(missing, 4)
			if source == "named" {
				s.see(three, 1)
				s.listAt(2, kadm.TopicDetails{})
			} else {
				s.see(missing, 1)
				s.listAt(2, three.topics)
			}
			// Broker 2 leaves before the next sequence confirms absence.
			s.read = func(ctx context.Context, names ...string) (kadm.TopicDetails, error) {
				if s.discoveries == 2 && len(names) > 0 {
					s.brokers = s.brokers[:2]
				}
				return s.defaultTopics(ctx, names...)
			}
			s.see(missing, 5)
			require.ErrorContains(t, s.pass(t, ctx), "broker 2")
			require.Len(t, s.delays, 9)
			require.Equal(t, 4, s.discoveries)
			require.Empty(t, s.events)
			require.Empty(t, s.requests)
			require.Nil(t, s.tm.pending)

			// A fresh pass can provision the confirmed two-broker cluster.
			s.see(missing, 5)
			s.see(c, 5)
			require.NoError(t, s.pass(t, ctx))
			require.Equal(t, []string{"withdraw", "create", "install 2"}, s.events)
			require.Len(t, s.requests, 1)
			requireManagedCreate(t, s.requests[0], 0, 1)
		})
	}

	t.Run("confirmed absence still creates at full size", func(t *testing.T) {
		s := running(t, a)
		s.brokers = s.brokers[:1]
		other := kadm.TopicDetails{"other": {Topic: "other", Partitions: kadm.PartitionDetails{
			0: {Topic: "other", Leader: -1, Err: kerr.LeaderNotAvailable, Replicas: []int32{1}},
		}}}
		s.listAt(1, other)
		s.listAt(2, other)
		s.see(missing, 5)
		s.see(b, 5)
		require.NoError(t, s.pass(t, ctx))
		require.Equal(t, []string{"withdraw", "create", "install 2"}, s.events)
		require.Len(t, s.requests, 1)
		requireManagedCreate(t, s.requests[0], 0, 1)
	})

	t.Run("four to three with metadata lag", func(t *testing.T) {
		four := visibleTopic(idB, 4)
		four.Partitions[3] = kadm.PartitionDetail{Topic: identityTopic, Partition: 3, Leader: 0, Replicas: []int32{0}}
		oversized := namedRead(four)
		replacement := namedRead(visibleTopic(idC, 3))
		for _, tc := range []struct {
			name               string
			discovery          int
			listing            kadm.TopicDetails
			waits, discoveries int
		}{
			{"listing before delete", 1, kadm.TopicDetails{}, 12, 7},
			{"named absence before delete", 1, oversized.topics, 13, 7},
			{"listing after delete", 3, oversized.topics, 12, 6},
			{"listing after reducing installed size", 3, oversized.topics, 12, 6},
			{"listing after create", 5, kadm.TopicDetails{}, 12, 6},
			{"retired listing after create", 5, oversized.topics, 12, 6},
			{"named absence after create", 5, replacement.topics, 13, 7},
			{"retired name then degraded replacement", 0, nil, 13, 6},
		} {
			t.Run(tc.name, func(t *testing.T) {
				s := newTopicScript()
				s.brokers = append(s.brokers, kadm.BrokerDetail{NodeID: 2})
				if tc.name == "listing after reducing installed size" {
					s.brokers = append(s.brokers, kadm.BrokerDetail{NodeID: 3})
				}
				s.see(missing, 5)
				s.see(namedRead(visibleTopic(idA, len(s.brokers))), 5)
				require.NoError(t, s.pass(t, ctx))
				s.brokers = s.brokers[:3]
				s.events, s.requests, s.delays = nil, nil, nil
				before := s.discoveries
				if tc.discovery != 0 {
					s.listAt(tc.discovery, tc.listing)
				}
				if tc.name == "named absence before delete" {
					s.see(missing, 1)
				}
				s.see(oversized, 5)
				winner := replacement
				if tc.name == "retired name then degraded replacement" {
					s.see(oversized, 1)
					td := visibleTopic(idC, 3)
					p := td.Partitions[1]
					p.Leader = -1
					td.Partitions[1] = p
					winner = namedRead(td)
				}
				s.see(missing, 5)
				if tc.name == "named absence after create" {
					s.see(missing, 1)
				}
				s.see(winner, 5)
				require.NoError(t, s.pass(t, ctx))
				require.Equal(t, before+tc.discoveries, s.discoveries)
				require.Len(t, s.delays, tc.waits)
				require.Equal(t, []string{"withdraw", "delete", "create", "install 3"}, s.events)
				require.Len(t, s.requests, 2)
				requireDeleteID(t, s.requests[0], idB)
				requireManagedCreate(t, s.requests[1], 0, 1, 2)
				require.Equal(t, idC, s.tm.applied.id)
				require.Nil(t, s.tm.pending)
			})
		}
	})

	t.Run("cold topic still propagating at first discovery", func(t *testing.T) {
		s := newTopicScript()
		s.see(missing, 1)
		s.see(wrong, 5)
		s.see(missing, 5)
		s.see(b, 5)
		s.listAt(1, wrong.topics) // First named read came from a lagging broker.
		require.NoError(t, s.pass(t, ctx))
		require.Equal(t, []string{"withdraw", "delete", "create", "install 2"}, s.events)
		requireDeleteID(t, s.requests[0], idA)
		requireManagedCreate(t, s.requests[1], 0, 1)
	})

	t.Run("cold provisioning waits for the offline broker", func(t *testing.T) {
		s := newTopicScript()
		td := visibleTopic(idA, 3)
		p := td.Partitions[2]
		p.Leader, p.Err = -1, kerr.LeaderNotAvailable
		td.Partitions[2] = p
		td.Partitions[3] = kadm.PartitionDetail{Topic: identityTopic, Partition: 3, Leader: 0, Replicas: []int32{0}}
		s.see(namedRead(td), 5)
		require.ErrorIs(t, s.pass(t, ctx), kerr.LeaderNotAvailable)
		require.Empty(t, s.events)
		require.Empty(t, s.requests)
		require.Nil(t, s.tm.pending)

		s.brokers = append(s.brokers, kadm.BrokerDetail{NodeID: 2})
		p.Leader, p.Err = 2, nil
		td.Partitions[2] = p
		s.see(namedRead(td), 5)
		s.see(missing, 5)
		s.see(namedRead(visibleTopic(idB, 3)), 5)
		require.NoError(t, s.pass(t, ctx))
		require.Equal(t, []string{"withdraw", "delete", "create", "install 3"}, s.events)
		requireDeleteID(t, s.requests[0], idA)
		requireManagedCreate(t, s.requests[1], 0, 1, 2)
		require.Equal(t, idB, s.tm.applied.id)
	})

	t.Run("cold provisioning waits for an offline follower", func(t *testing.T) {
		s := newTopicScript()
		replicated := visibleTopic(idA, 3)
		for i, p := range replicated.Partitions {
			p.Leader = i % 2
			p.Replicas = []int32{0, 1, 2}
			p.OfflineReplicas = []int32{2}
			replicated.Partitions[i] = p
		}
		s.see(namedRead(replicated), 5)
		require.ErrorContains(t, s.pass(t, ctx), "offline replica 2")
		require.Empty(t, s.events)
		require.Empty(t, s.requests)

		s.brokers = append(s.brokers, kadm.BrokerDetail{NodeID: 2})
		for i, p := range replicated.Partitions {
			p.OfflineReplicas = nil
			replicated.Partitions[i] = p
		}
		s.see(namedRead(replicated), 5)
		s.see(missing, 5)
		s.see(namedRead(visibleTopic(idB, 3)), 5)
		require.NoError(t, s.pass(t, ctx))
		require.Equal(t, []string{"withdraw", "delete", "create", "install 3"}, s.events)
		requireManagedCreate(t, s.requests[1], 0, 1, 2)
	})

	t.Run("cold provisioning loses a leader in final discovery", func(t *testing.T) {
		s := newTopicScript()
		s.brokers = append(s.brokers, kadm.BrokerDetail{NodeID: 2})
		s.see(a, 5)
		td := visibleTopic(idA, 2)
		p := td.Partitions[1]
		p.Leader = -1
		td.Partitions[1] = p
		s.listAt(2, namedRead(td).topics)
		err := s.pass(t, ctx)
		require.ErrorContains(t, err, "topic listing partition 1")
		require.ErrorIs(t, err, kerr.LeaderNotAvailable)
		require.Empty(t, s.events)
		require.Empty(t, s.requests)
	})

	t.Run("unrelated offline partition permits startup recreation and adoption", func(t *testing.T) {
		s := newTopicScript()
		s.read = func(ctx context.Context, names ...string) (kadm.TopicDetails, error) {
			topics, err := s.defaultTopics(ctx, names...)
			if len(names) != 0 || err != nil {
				return topics, err
			}
			all := kadm.TopicDetails{"offline": {Topic: "offline", Partitions: kadm.PartitionDetails{
				0: {Topic: "offline", Leader: -1, Err: kerr.LeaderNotAvailable, Replicas: []int32{1}},
			}}, "denied": {Topic: "denied", Err: kerr.TopicAuthorizationFailed}}
			if td, ok := topics[identityTopic]; ok {
				all[identityTopic] = td
			}
			return all, nil
		}
		s.see(missing, 5)
		s.see(a, 5)
		require.NoError(t, s.pass(t, ctx))
		s.see(missing, 5)
		s.see(b, 5)
		require.NoError(t, s.pass(t, ctx))
		s.see(c, 5)
		require.NoError(t, s.pass(t, ctx))
		s.see(c, 1)
		require.NoError(t, s.pass(t, ctx))
		require.Equal(t, []string{"withdraw", "create", "install 2", "withdraw", "create", "install 2", "withdraw", "install 2"}, s.events)
		require.Len(t, s.requests, 2)
		requireManagedCreate(t, s.requests[0], 0, 1)
		requireManagedCreate(t, s.requests[1], 0, 1)
		require.Equal(t, idC, s.tm.applied.id)
	})

	t.Run("final listing contradicts deletion", func(t *testing.T) {
		s := running(t, a)
		small := namedRead(visibleTopic(idB, 1))
		s.see(small, 5)
		s.listAt(2, b.topics) // Same ID expanded after the fifth named observation.
		require.Error(t, s.pass(t, ctx))
		require.Empty(t, s.events)
		require.Equal(t, idA, s.tm.applied.id)
		s.see(b, 5)
		require.NoError(t, s.pass(t, ctx))
		require.Equal(t, []string{"withdraw", "install 2"}, s.events)
		require.Equal(t, idB, s.tm.applied.id)
	})

	t.Run("incomplete final replica information cannot authorize deletion", func(t *testing.T) {
		s := running(t, a)
		s.see(wrong, 5)
		s.listAt(2, kadm.TopicDetails{
			identityTopic: wrong.topics[identityTopic],
			"other":       {Topic: "other", Err: kerr.TopicAuthorizationFailed},
		})
		require.ErrorContains(t, s.pass(t, ctx), "incomplete")
		require.Empty(t, s.events)
		require.Nil(t, s.tm.pending)
	})

	t.Run("size corrected after rejected delete", func(t *testing.T) {
		s := running(t, a)
		s.see(namedRead(visibleTopic(idB, 1)), 5)
		s.reply = func(kmsg.Request) (kmsg.Response, error) {
			return deleteReply(idB, kerr.TopicAuthorizationFailed.Code), nil
		}
		require.ErrorIs(t, s.pass(t, ctx), kerr.TopicAuthorizationFailed)
		requireDeleteID(t, s.requests[0], idB)
		s.see(b, 5)
		require.NoError(t, s.pass(t, ctx))
		s.see(b, 1)
		require.NoError(t, s.pass(t, ctx))
		require.Equal(t, []string{"withdraw", "delete", "install 2"}, s.events)
		require.Equal(t, idB, s.tm.applied.id)
	})

	for _, tc := range []struct {
		name      string
		successor kadm.TopicID
	}{
		{"acknowledged log", idB},
		{"newer replacement", idC},
	} {
		t.Run("create excludes stale ID before installing "+tc.name, func(t *testing.T) {
			s := running(t, a)
			s.reply = func(kmsg.Request) (kmsg.Response, error) {
				reply := createReply(0)
				reply.Topics[0].TopicID = idB
				return reply, nil
			}
			s.see(missing, 5)
			s.see(a, 5)
			s.see(denied, 1)
			require.ErrorIs(t, s.pass(t, ctx), kerr.TopicAuthorizationFailed)
			require.Equal(t, []string{"withdraw", "create"}, s.events)
			require.Equal(t, idA, s.tm.applied.id)
			s.see(a, 5)
			s.see(namedRead(visibleTopic(tc.successor, 2)), 5)
			require.NoError(t, s.pass(t, ctx))
			require.Equal(t, []string{"withdraw", "create", "install 2"}, s.events)
			require.Equal(t, tc.successor, s.tm.applied.id)
		})
	}

	t.Run("scheduled check retries when the listing loses the installed topic", func(t *testing.T) {
		s := running(t, a)
		s.see(a, 1)
		s.listAt(1, kadm.TopicDetails{})
		require.ErrorContains(t, s.pass(t, ctx), "conflicting")
		require.Empty(t, s.events)
		require.Nil(t, s.tm.pending)
		require.Equal(t, idA, s.tm.applied.id)

		s.see(missing, 5)
		s.see(b, 5)
		require.NoError(t, s.pass(t, ctx))
		require.Equal(t, []string{"withdraw", "create", "install 2"}, s.events)
		require.Equal(t, idB, s.tm.applied.id)
	})

	t.Run("final listing finds original after named absences", func(t *testing.T) {
		s := running(t, a)
		s.see(missing, 5)
		s.see(a, 1)
		s.listAt(2, a.topics)
		require.NoError(t, s.pass(t, ctx))
		require.Empty(t, s.events)
		require.Equal(t, idA, s.tm.applied.id)
	})

	t.Run("final listing misses candidate that reappears", func(t *testing.T) {
		s := running(t, a)
		s.see(b, 5)
		s.see(b, 5)
		s.listAt(2, kadm.TopicDetails{})
		require.NoError(t, s.pass(t, ctx))
		require.Equal(t, []string{"withdraw", "install 2"}, s.events)
		require.Equal(t, idB, s.tm.applied.id)
	})

	for _, sightings := range []int{0, 3, 5} {
		t.Run(fmt.Sprintf("second deletion after %d reads", sightings), func(t *testing.T) {
			s := running(t, a)
			s.see(missing, 5)
			if sightings > 0 {
				s.see(missing, 2) // Creation has not yet propagated.
				s.see(b, sightings)
			}
			s.see(missing, 5)
			s.see(b, 5) // Stale sightings of the superseded creation.
			s.see(c, 5)
			if sightings == 5 {
				s.listAt(5, kadm.TopicDetails{}) // The first recreation disappeared at final confirmation.
			}
			s.reply = func(req kmsg.Request) (kmsg.Response, error) {
				requireManagedCreate(t, req, 0, 1)
				reply := createReply(0)
				if len(s.requests) == 1 {
					reply.Topics[0].TopicID = idB
				} else {
					require.Len(t, s.reads, 10, "confirm the second absence before creating")
					reply.Topics[0].TopicID = idC
				}
				return reply, nil
			}
			require.NoError(t, s.pass(t, ctx))
			require.Equal(t, []string{"withdraw", "create", "create", "install 2"}, s.events)
			require.Equal(t, idC, s.tm.applied.id)
		})
	}

	t.Run("later checks cannot roll back an acknowledged creation", func(t *testing.T) {
		s := running(t, a)
		s.reply = func(kmsg.Request) (kmsg.Response, error) {
			reply := createReply(0)
			reply.Topics[0].TopicID = idB
			return reply, nil
		}
		s.see(missing, 5)
		s.see(b, 5)
		require.NoError(t, s.pass(t, ctx))
		s.see(a, 5)
		s.see(b, 1)
		require.NoError(t, s.pass(t, ctx))
		require.Equal(t, idB, s.tm.applied.id)
		require.Equal(t, []string{"withdraw", "create", "install 2"}, s.events)
	})

	t.Run("brief intermediate ID must survive a fresh check after adoption", func(t *testing.T) {
		s := running(t, a)
		s.see(b, 2)
		s.see(c, 5)
		require.NoError(t, s.pass(t, ctx))

		// Both listings and the five named reads come from lagging brokers.
		s.see(b, 5)
		s.see(c, 1)
		require.NoError(t, s.pass(t, ctx))
		require.Equal(t, idC, s.tm.applied.id)
		require.Equal(t, []string{"withdraw", "install 2"}, s.events)
		require.Empty(t, s.requests)
	})

	t.Run("adopt compatible replacement with reversed replica placement", func(t *testing.T) {
		s := running(t, a)
		td := visibleTopic(idB, 2)
		for i, p := range td.Partitions {
			p.Leader = 1 - i
			p.Replicas = []int32{p.Leader}
			td.Partitions[i] = p
		}
		replacement := namedRead(td)
		s.see(replacement, 5)
		require.NoError(t, s.pass(t, ctx))
		require.Equal(t, []string{"withdraw", "install 2"}, s.events)
		require.Equal(t, topicObservation{present: true, id: idB, partitions: 2}, s.tm.applied)
		require.Nil(t, s.tm.pending)
		require.Empty(t, s.requests)

		s.brokers[0], s.brokers[1] = s.brokers[1], s.brokers[0]
		s.see(replacement, 1)
		require.NoError(t, s.pass(t, ctx))
		require.Equal(t, []string{"withdraw", "install 2"}, s.events)
		require.Empty(t, s.requests)
	})

	t.Run("adoption cannot revert to the previous installed ID", func(t *testing.T) {
		s := running(t, a)
		s.see(b, 5)
		require.NoError(t, s.pass(t, ctx))
		s.see(a, 5)
		s.see(b, 1)
		require.NoError(t, s.pass(t, ctx))
		require.Equal(t, idB, s.tm.applied.id)
		require.Equal(t, []string{"withdraw", "install 2"}, s.events)
	})

	t.Run("metadata alone cannot permanently exclude a live ID", func(t *testing.T) {
		s := running(t, a)
		// B was actually older than A, but this is the first time we saw it.
		s.see(b, 5)
		require.NoError(t, s.pass(t, ctx))
		require.False(t, s.tm.ids.isRetired(idA))
		// Fresh metadata for A persists past the extra check.
		s.see(a, 6)
		require.NoError(t, s.pass(t, ctx))
		require.Equal(t, idA, s.tm.applied.id)
		require.Empty(t, s.requests)

		// A later layout change on the live topic must still be actionable.
		s.see(wrong, 5)
		s.see(missing, 5)
		s.see(c, 5)
		require.NoError(t, s.pass(t, ctx))
		requireDeleteID(t, s.requests[0], idA)
		require.True(t, s.tm.ids.isRetired(idA))
		require.True(t, s.tm.ids.isRetired(idB))
		require.Equal(t, idC, s.tm.applied.id)
	})

	t.Run("retired initial ID is skipped before live discovery", func(t *testing.T) {
		s := running(t, a)
		s.see(missing, 5)
		s.see(b, 5)
		require.NoError(t, s.pass(t, ctx))
		s.listAt(1, b.topics)
		s.see(a, 1)
		s.see(b, 1)
		require.NoError(t, s.pass(t, ctx))
		discoveries := s.discoveries
		s.see(a, 1)
		s.see(b, 1)
		require.NoError(t, s.tm.reconcileTopic(ctx, true))
		require.Equal(t, discoveries, s.discoveries)
		require.Empty(t, s.reads)
		require.Equal(t, []string{"withdraw", "create", "install 2"}, s.events)
	})

	t.Run("broker failure cannot hide a predecessor from a later delete", func(t *testing.T) {
		s := running(t, a)
		s.brokerErr = kerr.NetworkException
		s.see(b, 1)
		require.ErrorIs(t, s.pass(t, ctx), kerr.NetworkException)
		require.Empty(t, s.events)
		s.brokerErr = nil
		s.see(namedRead(visibleTopic(idC, 1)), 5)
		s.see(b, 5)
		s.see(missing, 5)
		s.see(namedRead(visibleTopic(kadm.TopicID{4}, 2)), 5)
		require.NoError(t, s.pass(t, ctx))
		require.Equal(t, []string{"withdraw", "delete", "create", "install 2"}, s.events)
		requireDeleteID(t, s.requests[0], idC)
		require.Equal(t, kadm.TopicID{4}, s.tm.applied.id)
	})

	for _, code := range []int16{0, kerr.TopicAlreadyExists.Code} {
		t.Run(fmt.Sprintf("wrong create name with code %d", code), func(t *testing.T) {
			s := running(t, a)
			previous := s.tm.previousBrokerSet
			s.reply = func(kmsg.Request) (kmsg.Response, error) {
				reply := createReply(code)
				reply.Topics[0].Topic, reply.Topics[0].TopicID = "other", idB
				return reply, nil
			}
			s.see(missing, 5)
			require.ErrorContains(t, s.pass(t, ctx), "other")
			require.Same(t, previous, s.tm.previousBrokerSet)
			require.NotContains(t, s.tm.ids.candidates, idB)
			require.False(t, s.tm.ids.isRetired(idA))
			s.see(a, 5)
			require.NoError(t, s.pass(t, ctx))
			require.Equal(t, []string{"withdraw", "create", "install 2"}, s.events)
			require.Equal(t, idA, s.tm.applied.id)
		})
	}

	t.Run("deleting a replacement excludes its predecessor", func(t *testing.T) {
		s := running(t, a)
		s.see(namedRead(visibleTopic(idB, 1)), 5)
		s.see(a, 5) // Stale metadata after the controller removed B.
		s.see(missing, 5)
		s.see(c, 5)
		require.NoError(t, s.pass(t, ctx))
		require.Equal(t, []string{"withdraw", "delete", "create", "install 2"}, s.events)
		requireDeleteID(t, s.requests[0], idB)
		requireManagedCreate(t, s.requests[1], 0, 1)
		require.Equal(t, idC, s.tm.applied.id)
	})

	t.Run("create also supersedes a briefly visible external log", func(t *testing.T) {
		s := running(t, a)
		s.see(b, 2)
		s.see(missing, 5)
		s.reply = func(kmsg.Request) (kmsg.Response, error) {
			reply := createReply(0)
			reply.Topics[0].TopicID = idC
			return reply, nil
		}
		s.see(b, 5)
		s.see(c, 5)
		require.NoError(t, s.pass(t, ctx))
		require.Equal(t, idC, s.tm.applied.id)
		require.Equal(t, []string{"withdraw", "create", "install 2"}, s.events)
	})

	t.Run("an unknown delete target does not retire the actual owner", func(t *testing.T) {
		s := running(t, a)
		s.see(namedRead(visibleTopic(idB, 1)), 5)
		s.reply = func(kmsg.Request) (kmsg.Response, error) {
			return deleteReply(idB, kerr.UnknownTopicID.Code), nil
		}
		s.see(a, 5)
		require.NoError(t, s.pass(t, ctx))
		require.Equal(t, idA, s.tm.applied.id)
		require.Equal(t, []string{"withdraw", "delete", "install 2"}, s.events)
	})

	for _, successor := range []kadm.TopicID{idC, {4}} {
		t.Run(fmt.Sprintf("superseded creation across retries installs ID %d", successor[0]), func(t *testing.T) {
			s := running(t, a)
			s.reply = func(req kmsg.Request) (kmsg.Response, error) {
				requireManagedCreate(t, req, 0, 1)
				reply := createReply(0)
				reply.Topics[0].TopicID = []kadm.TopicID{idB, idC}[len(s.requests)-1]
				return reply, nil
			}
			s.see(missing, 5)
			s.see(b, 3)
			s.see(denied, 1)
			require.ErrorIs(t, s.pass(t, ctx), kerr.TopicAuthorizationFailed)
			require.Equal(t, idA, s.tm.applied.id)
			s.see(missing, 5)
			s.see(b, 5)
			replacement := namedRead(visibleTopic(successor, 2))
			s.see(replacement, 5)
			require.NoError(t, s.pass(t, ctx))
			s.see(replacement, 1)
			require.NoError(t, s.pass(t, ctx))
			require.Equal(t, successor, s.tm.applied.id)
			require.Equal(t, []string{"withdraw", "create", "create", "install 2"}, s.events)
		})
	}

	for _, source := range []string{"named read", "full listing"} {
		t.Run("partition error preserves predecessor from "+source, func(t *testing.T) {
			s := running(t, a)
			td := visibleTopic(idB, 2)
			p := td.Partitions[1]
			p.Err = kerr.ReplicaNotAvailable
			td.Partitions[1] = p
			if source == "named read" {
				s.see(namedRead(td), 1)
			} else {
				s.see(a, 1)
				s.listAt(1, namedRead(td).topics)
			}
			require.ErrorIs(t, s.pass(t, ctx), kerr.ReplicaNotAvailable)
			require.Empty(t, s.events)

			s.see(namedRead(visibleTopic(idC, 1)), 5)
			s.see(b, 5) // Stale healthy layout after the deletion of C.
			s.see(missing, 5)
			s.see(namedRead(visibleTopic(kadm.TopicID{4}, 2)), 5)
			require.NoError(t, s.pass(t, ctx))
			requireDeleteID(t, s.requests[0], idC)
			require.Equal(t, []string{"withdraw", "delete", "create", "install 2"}, s.events)
			require.Equal(t, kadm.TopicID{4}, s.tm.applied.id)
		})
	}

	t.Run("unknown topic with ID rules out legacy name deletion", func(t *testing.T) {
		s := newTopicScript()
		s.see(namedRead(kadm.TopicDetail{Topic: identityTopic, ID: idA, Err: kerr.UnknownTopicOrPartition}), 1)
		require.ErrorIs(t, s.pass(t, ctx), kerr.UnknownTopicOrPartition)
		s.see(legacy, 1)
		require.ErrorContains(t, s.pass(t, ctx), "missing ID")
		require.Empty(t, s.events)
		require.Nil(t, s.tm.pending)
	})

	t.Run("partition error still fences deletion by ID", func(t *testing.T) {
		s := newTopicScript()
		td := visibleTopic(idA, 2)
		p := td.Partitions[1]
		p.Err = kerr.ReplicaNotAvailable
		td.Partitions[1] = p
		s.see(namedRead(td), 1)
		require.ErrorIs(t, s.pass(t, ctx), kerr.ReplicaNotAvailable)
		s.see(legacy, 1)
		require.Error(t, s.pass(t, ctx))
		require.Empty(t, s.events)
		s.see(wrong, 5)
		s.see(missing, 5)
		s.see(b, 5)
		require.NoError(t, s.pass(t, ctx))
		requireDeleteID(t, s.requests[0], idA)
	})

	t.Run("brief absence and stale ID return to A", func(t *testing.T) {
		s := running(t, a)
		s.see(missing, 4)
		s.see(b, 4)
		s.see(a, 1)
		require.NoError(t, s.pass(t, ctx))
		require.Empty(t, s.events)
		require.Len(t, s.delays, 8)
		require.Equal(t, idA, s.tm.applied.id)
	})

	t.Run("intervening replacement restarts confirmation", func(t *testing.T) {
		s := running(t, a)
		s.see(missing, 4)
		s.see(b, 5)
		require.NoError(t, s.pass(t, ctx))
		require.Len(t, s.delays, 8)
		require.Equal(t, []string{"withdraw", "install 2"}, s.events)
		require.Equal(t, idB, s.tm.applied.id)
	})

	for _, code := range []int16{0, kerr.TopicAlreadyExists.Code} {
		t.Run(fmt.Sprintf("missing create code %d", code), func(t *testing.T) {
			s := running(t, a)
			s.reply = func(kmsg.Request) (kmsg.Response, error) { return createReply(code), nil }
			s.see(missing, 5)
			s.see(missing, 1)
			s.see(c, 4)
			s.see(b, 5)
			require.NoError(t, s.pass(t, ctx))
			require.Len(t, s.delays, 13)
			s.see(b, 1)
			require.NoError(t, s.pass(t, ctx))
			require.Equal(t, []string{"withdraw", "create", "install 2"}, s.events)
			requireManagedCreate(t, s.requests[0], 0, 1)
			require.Equal(t, idB, s.tm.applied.id)
		})
	}

	t.Run("cold provisioning excludes deleted ID", func(t *testing.T) {
		s := newTopicScript()
		s.see(wrong, 5)
		s.see(wrong, 1)
		s.see(missing, 5)
		s.see(wrong, 5)
		s.see(b, 5)
		require.NoError(t, s.pass(t, ctx))
		require.Equal(t, []string{"withdraw", "delete", "create", "install 2"}, s.events)
		requireDeleteID(t, s.requests[0], idA)
		requireManagedCreate(t, s.requests[1], 0, 1)
		require.Equal(t, idB, s.tm.applied.id)
		require.Len(t, s.delays, 18)
	})

	t.Run("wrong count after competing create", func(t *testing.T) {
		s := running(t, a)
		s.reply = func(kmsg.Request) (kmsg.Response, error) {
			s.reply = nil
			return createReply(kerr.TopicAlreadyExists.Code), nil
		}
		s.see(missing, 5)
		s.see(namedRead(visibleTopic(idC, 1)), 5)
		s.see(missing, 5)
		s.see(b, 5)
		require.NoError(t, s.pass(t, ctx))
		require.Equal(t, []string{"withdraw", "create", "delete", "create", "install 2"}, s.events)
		requireManagedCreate(t, s.requests[0], 0, 1)
		requireDeleteID(t, s.requests[1], idC)
		requireManagedCreate(t, s.requests[2], 0, 1)
		require.Equal(t, idB, s.tm.applied.id)
	})

	for _, code := range []int16{0, kerr.UnknownTopicID.Code, kerr.UnknownTopicOrPartition.Code} {
		t.Run(fmt.Sprintf("replacement during targeted delete code %d", code), func(t *testing.T) {
			s := running(t, a)
			s.reply = func(kmsg.Request) (kmsg.Response, error) { return deleteReply(idA, code), nil }
			s.see(wrong, 5)
			s.see(missing, 2)
			s.see(b, 5)
			require.NoError(t, s.pass(t, ctx))
			require.Equal(t, []string{"withdraw", "delete", "install 2"}, s.events)
			requireDeleteID(t, s.requests[0], idA)
			require.Equal(t, idB, s.tm.applied.id)
		})
	}

	for _, failure := range []string{"ambiguous create", "visibility failure", "ambiguous delete"} {
		t.Run(failure+" with changed membership", func(t *testing.T) {
			s := running(t, a)
			old := s.tm.appliedBrokers
			// Equal size with broker 2 replacing broker 1.
			s.brokers[1].NodeID = 2
			layout := func(id kadm.TopicID) metadataRead {
				td := visibleTopic(id, 2)
				td.Partitions[1] = kadm.PartitionDetail{Topic: identityTopic, Partition: 1, Leader: 2, Replicas: []int32{2}}
				return namedRead(td)
			}
			s.see(layout(idA), 5)
			events := []string{"withdraw", "delete"}
			if failure != "ambiguous delete" {
				s.see(missing, 5)
				events = append(events, "create")
			}
			if failure == "visibility failure" {
				s.see(layout(idB), 4)
				s.see(denied, 1)
			} else {
				s.reply = func(req kmsg.Request) (kmsg.Response, error) {
					if _, ok := req.(*kmsg.DeleteTopicsRequest); ok && failure == "ambiguous create" {
						return deleteReply(idA, 0), nil
					}
					return nil, context.DeadlineExceeded
				}
			}
			err := s.pass(t, ctx)
			if failure == "visibility failure" {
				require.ErrorIs(t, err, kerr.TopicAuthorizationFailed)
				require.ElementsMatch(t, []int32{0, 2}, s.tm.previousBrokerSet.Items())
			} else {
				require.ErrorIs(t, err, context.DeadlineExceeded)
			}
			require.Equal(t, events, s.events)
			requireDeleteID(t, s.requests[0], idA)
			if len(s.requests) > 1 {
				requireManagedCreate(t, s.requests[1], 0, 2)
			}
			require.Equal(t, idA, s.tm.applied.id)
			require.Same(t, old, s.tm.appliedBrokers)
			require.NotNil(t, s.tm.pending)
			s.see(layout(idB), 5)
			require.NoError(t, s.pass(t, ctx))
			s.see(layout(idB), 1)
			require.NoError(t, s.pass(t, ctx))
			require.Equal(t, append(events, "install 2"), s.events)
			require.Equal(t, idB, s.tm.applied.id)
			require.ElementsMatch(t, []int32{0, 2}, s.tm.appliedBrokers.Items())
			require.Nil(t, s.tm.pending)
		})
	}

	t.Run("broker joins and external creator wins before retry", func(t *testing.T) {
		s := running(t, a)
		s.see(missing, 5)
		s.reply = func(kmsg.Request) (kmsg.Response, error) { return nil, context.DeadlineExceeded }
		require.ErrorIs(t, s.pass(t, ctx), context.DeadlineExceeded)
		require.NotNil(t, s.tm.pending)
		require.ElementsMatch(t, []int32{0, 1}, s.tm.pending.brokers.Items())
		require.Equal(t, idA, s.tm.applied.id)

		s.reply = nil
		s.brokers = append(s.brokers, kadm.BrokerDetail{NodeID: 2})
		replacement := namedRead(visibleTopic(idC, 3))
		s.see(replacement, 5)
		require.NoError(t, s.pass(t, ctx))
		require.Nil(t, s.tm.pending)
		require.Equal(t, topicObservation{present: true, id: idC, partitions: 3}, s.tm.applied)
		require.ElementsMatch(t, []int32{0, 1, 2}, s.tm.appliedBrokers.Items())
		s.see(replacement, 1)
		require.NoError(t, s.pass(t, ctx))
		require.Equal(t, []string{"withdraw", "create", "install 3"}, s.events)
		require.Len(t, s.requests, 1)
		requireManagedCreate(t, s.requests[0], 0, 1)
	})

	t.Run("still missing after ambiguous create", func(t *testing.T) {
		s := running(t, a)
		s.see(missing, 5)
		s.reply = func(kmsg.Request) (kmsg.Response, error) { return nil, context.DeadlineExceeded }
		require.ErrorIs(t, s.pass(t, ctx), context.DeadlineExceeded)
		require.Equal(t, idA, s.tm.applied.id)
		s.reply = nil
		s.see(missing, 5)
		s.see(b, 5)
		require.NoError(t, s.pass(t, ctx))
		require.Equal(t, []string{"withdraw", "create", "create", "install 2"}, s.events)
		require.Len(t, s.requests, 2)
		requireManagedCreate(t, s.requests[0], 0, 1)
		requireManagedCreate(t, s.requests[1], 0, 1)
		require.Equal(t, idB, s.tm.applied.id)
	})

	t.Run("failed delete retries only confirmed original", func(t *testing.T) {
		s := newTopicScript()
		s.see(wrong, 5)
		s.reply = func(kmsg.Request) (kmsg.Response, error) { return nil, context.DeadlineExceeded }
		require.ErrorIs(t, s.pass(t, ctx), context.DeadlineExceeded)
		s.reply = nil
		s.see(wrong, 5)
		s.see(missing, 5)
		s.see(b, 5)
		require.NoError(t, s.pass(t, ctx))
		require.Equal(t, []string{"withdraw", "delete", "delete", "create", "install 2"}, s.events)
		requireDeleteID(t, s.requests[0], idA)
		requireDeleteID(t, s.requests[1], idA)
	})

	t.Run("broker change fails revalidation", func(t *testing.T) {
		s := running(t, a)
		s.brokers = append(s.brokers, kadm.BrokerDetail{NodeID: 2})
		s.tm.metadataDelay = func(context.Context, time.Duration) error {
			s.brokers = s.brokers[:2]
			return nil
		}
		s.see(a, 5)
		require.Error(t, s.pass(t, ctx))
		require.Empty(t, s.events)
		require.Equal(t, idA, s.tm.applied.id)
		require.Nil(t, s.tm.pending)
	})

	t.Run("broker discovery contradicts legacy metadata", func(t *testing.T) {
		s := newTopicScript()
		s.see(legacy, 1)
		s.listAt(1, a.topics)
		require.Error(t, s.pass(t, ctx))
		require.Empty(t, s.events)
	})

	for _, tc := range []struct {
		name        string
		cold        bool
		failure     error
		retryDelete bool
		reverted    bool
	}{
		{name: "cold authorization rejection", cold: true, failure: kerr.TopicAuthorizationFailed, retryDelete: true},
		{name: "membership controller rejection", failure: kerr.NotController, retryDelete: true},
		{name: "membership restored after rejection", failure: kerr.NotController, reverted: true},
		{name: "connection lost after delete", cold: true, failure: io.EOF},
		{name: "cold ambiguous request", cold: true, failure: context.DeadlineExceeded},
		{name: "membership ambiguous response", failure: kerr.RequestTimedOut},
	} {
		t.Run("legacy "+tc.name, func(t *testing.T) {
			s := newTopicScript()
			layout := namedRead(visibleTopic(kadm.TopicID{}, 1))
			if !tc.cold {
				s = running(t, legacy)
				s.brokers[1].NodeID = 2
				td := visibleTopic(kadm.TopicID{}, 2)
				td.Partitions[1] = kadm.PartitionDetail{Topic: identityTopic, Partition: 1, Leader: 2, Replicas: []int32{2}}
				layout = namedRead(td)
			}
			s.deleteErr = tc.failure
			s.see(layout, 6)
			require.ErrorIs(t, s.pass(t, ctx), tc.failure)
			require.NotNil(t, s.tm.pending)
			s.deleteErr = nil
			events := []string{"withdraw", "failed delete " + identityTopic}
			if tc.reverted {
				s.brokers[1].NodeID = 1
				layout = legacy
			}
			if tc.retryDelete {
				s.see(layout, 6)
				s.see(missing, 5)
				events = append(events, "delete "+identityTopic, "create")
			}
			if tc.cold {
				layout = legacy
			}
			s.see(layout, 5)
			require.NoError(t, s.pass(t, ctx))
			s.see(layout, 1)
			require.NoError(t, s.pass(t, ctx))
			require.Equal(t, append(events, "install 2"), s.events)
			require.Nil(t, s.tm.pending)
			if tc.retryDelete {
				requireManagedCreate(t, s.requests[0], 0, s.brokers[1].NodeID)
			}
		})
	}

	t.Run("legacy revalidation catches a replacement", func(t *testing.T) {
		s := running(t, legacy)
		s.see(namedRead(visibleTopic(kadm.TopicID{}, 1)), 5)
		s.see(b, 1)
		require.NoError(t, s.pass(t, ctx))
		require.Empty(t, s.events)
		require.Equal(t, idB, s.tm.applied.id)
	})

	t.Run("legacy revalidation and quiet learning", func(t *testing.T) {
		s := newTopicScript()
		small := namedRead(visibleTopic(kadm.TopicID{}, 1))
		s.see(small, 6)
		s.see(missing, 2)
		s.see(small, 5) // Lagging brokers can still report the deleted log.
		s.see(missing, 5)
		s.see(legacy, 5)
		require.NoError(t, s.pass(t, ctx))
		s.see(legacy, 1)
		require.NoError(t, s.pass(t, ctx))
		s.see(a, 1)
		require.NoError(t, s.pass(t, ctx))
		s.see(legacy, 1)
		require.Error(t, s.pass(t, ctx))
		require.Equal(t, idA, s.tm.applied.id)
		require.Equal(t, []string{"withdraw", "delete " + identityTopic, "create", "install 2"}, s.events)
	})

	for _, tc := range []struct {
		name string
		resp *kmsg.DeleteTopicsResponse
	}{
		{"missing", nil},
		{"downgrade", &kmsg.DeleteTopicsResponse{Version: 5, Topics: deleteReply(idA, 0).Topics}},
		{"empty", &kmsg.DeleteTopicsResponse{Version: 6}},
		{"extra", &kmsg.DeleteTopicsResponse{Version: 6, Topics: []kmsg.DeleteTopicsResponseTopic{{TopicID: idA}, {TopicID: idB}}}},
		{"no ID", deleteReply(kadm.TopicID{}, 0)},
		{"wrong ID", deleteReply(idB, 0)},
		{"rejected", deleteReply(idA, kerr.TopicAuthorizationFailed.Code)},
	} {
		t.Run("delete "+tc.name, func(t *testing.T) {
			s := running(t, a)
			s.see(wrong, 5)
			s.reply = func(kmsg.Request) (kmsg.Response, error) { return tc.resp, nil }
			require.Error(t, s.pass(t, ctx))
			s.see(legacy, 1)
			require.Error(t, s.pass(t, ctx))
			require.NotNil(t, s.tm.pending)
			require.Equal(t, idA, s.tm.applied.id)
			require.Equal(t, []string{"withdraw", "delete"}, s.events)
			requireDeleteID(t, s.requests[0], idA)
			s.see(b, 5)
			require.NoError(t, s.pass(t, ctx))
			require.Equal(t, []string{"withdraw", "delete", "install 2"}, s.events)
		})
	}

	t.Run("deadline while waiting for acknowledged deletion", func(t *testing.T) {
		s := running(t, a)
		s.see(wrong, 6) // Five confirmations and one stale observation after deletion.
		s.tm.metadataDelay = func(ctx context.Context, _ time.Duration) error {
			if len(s.requests) > 0 {
				<-ctx.Done()
			}
			return ctx.Err()
		}
		parent, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		defer cancel()
		err := s.pass(t, parent)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorContains(t, err, identityTopic)
		require.ErrorContains(t, err, "wait after write")
		require.Equal(t, []string{"withdraw", "delete"}, s.events)
		require.Equal(t, idA, s.tm.applied.id)
		require.NotNil(t, s.tm.pending)
	})

	t.Run("create error coincides with cancellation", func(t *testing.T) {
		s := running(t, a)
		parent, cancel := context.WithCancel(ctx)
		defer cancel()
		s.see(missing, 5)
		s.reply = func(kmsg.Request) (kmsg.Response, error) {
			cancel()
			return nil, kerr.TopicAuthorizationFailed
		}
		err := s.pass(t, parent)
		require.ErrorIs(t, err, context.Canceled)
		require.ErrorIs(t, err, kerr.TopicAuthorizationFailed)
		require.ErrorContains(t, err, identityTopic)
		require.ErrorContains(t, err, "create")
	})

	for _, phase := range []string{"confirmation", "withdrawal", "write", "installation"} {
		t.Run("cancel during "+phase, func(t *testing.T) {
			s := running(t, a)
			parent, cancel := context.WithCancel(ctx)
			defer cancel()
			events := []string(nil)
			want := idA
			switch phase {
			case "confirmation":
				s.see(b, 1)
				s.tm.metadataDelay = func(context.Context, time.Duration) error { cancel(); return nil }
			case "withdrawal":
				s.see(wrong, 5)
				withdraw := s.tm.changeDetectedCallback
				s.tm.changeDetectedCallback = func() { withdraw(); cancel() }
				events = []string{"withdraw"}
			case "write":
				s.see(missing, 5)
				s.reply = func(kmsg.Request) (kmsg.Response, error) { cancel(); return createReply(0), nil }
				events = []string{"withdraw", "create"}
			case "installation":
				s.see(b, 5)
				install := s.tm.doneReconcilingCallback
				s.tm.doneReconcilingCallback = func(n int) { install(n); cancel() }
				events = []string{"withdraw", "install 2"}
				want = idB
			}
			require.ErrorIs(t, s.pass(t, parent), context.Canceled)
			require.Equal(t, events, s.events)
			require.Equal(t, want, s.tm.applied.id)
		})
	}
}
