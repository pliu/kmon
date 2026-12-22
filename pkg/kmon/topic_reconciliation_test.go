package kmon

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/pliu/kmon/pkg/config"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// The manager alone consumes the script. The scheduled test inspects it
// under reconcileMu, after the last named read of each pass.
type topicScript struct {
	tm             *TopicManager
	reads          []metadataRead
	unexpectedRead error
	last           kadm.TopicDetails
	brokers        kadm.BrokerDetails
	discoveries    int
	delays         []time.Duration
	events         []string
	requests       []kmsg.Request
	reply          func(kmsg.Request) (kmsg.Response, error)
}

func newTopicScript() *topicScript {
	s := &topicScript{brokers: kadm.BrokerDetails{{NodeID: 0}, {NodeID: 1}}}
	s.tm = &TopicManager{
		topicName:  identityTopic,
		writes:     s,
		listTopics: s.listTopics,
		listBrokers: func(context.Context) (kadm.BrokerDetails, error) {
			s.discoveries++
			return s.brokers, nil
		},
		metadataDelay: func(ctx context.Context, d time.Duration) error {
			s.delays = append(s.delays, d)
			return ctx.Err()
		},
		deleteByName: func(_ context.Context, name string) (kadm.DeleteTopicResponse, error) {
			s.events = append(s.events, "delete "+name)
			return kadm.DeleteTopicResponse{Topic: name}, nil
		},
		changeDetectedCallback:  func() { s.events = append(s.events, "withdraw") },
		doneReconcilingCallback: func(n int) { s.events = append(s.events, fmt.Sprintf("install %d", n)) },
	}
	return s
}

func (s *topicScript) see(read metadataRead, n int) {
	for range n {
		s.reads = append(s.reads, read)
	}
}

func (s *topicScript) listTopics(_ context.Context, names ...string) (kadm.TopicDetails, error) {
	if len(names) == 0 {
		if s.last[identityTopic].Err != nil {
			return kadm.TopicDetails{}, nil
		}
		return s.last, nil
	}
	if len(names) != 1 || names[0] != identityTopic || len(s.reads) == 0 {
		s.unexpectedRead = fmt.Errorf("unexpected named read %v", names)
		return nil, s.unexpectedRead
	}
	read := s.reads[0]
	s.reads = s.reads[1:]
	s.last = read.topics
	return read.topics, read.err
}

func (s *topicScript) Request(_ context.Context, req kmsg.Request) (kmsg.Response, error) {
	s.requests = append(s.requests, req)
	switch req.(type) {
	case *kmsg.CreateTopicsRequest:
		s.events = append(s.events, "create")
	case *kmsg.DeleteTopicsRequest:
		s.events = append(s.events, "delete")
	default:
		return nil, fmt.Errorf("unexpected request %T", req)
	}
	if s.reply != nil {
		return s.reply(req)
	}
	if del, ok := req.(*kmsg.DeleteTopicsRequest); ok {
		return deleteReply(del.Topics[0].TopicID, 0), nil
	}
	return createReply(0), nil
}

func deleteReply(id kadm.TopicID, code int16) *kmsg.DeleteTopicsResponse {
	return &kmsg.DeleteTopicsResponse{Version: 6, Topics: []kmsg.DeleteTopicsResponseTopic{{TopicID: id, ErrorCode: code}}}
}

func createReply(code int16) *kmsg.CreateTopicsResponse {
	return &kmsg.CreateTopicsResponse{Topics: []kmsg.CreateTopicsResponseTopic{{Topic: identityTopic, ErrorCode: code}}}
}

func (s *topicScript) pass(t *testing.T, ctx context.Context) error {
	t.Helper()
	err := s.tm.maybeReconcileTopic(ctx)
	require.True(t, s.tm.reconcileMu.TryLock())
	s.tm.reconcileMu.Unlock()
	require.NoError(t, s.unexpectedRead)
	require.Empty(t, s.reads)
	for _, d := range s.delays {
		require.Equal(t, 200*time.Millisecond, d)
	}
	return err
}

func requireDeleteID(t *testing.T, req kmsg.Request, id kadm.TopicID) {
	t.Helper()
	del := req.(*kmsg.DeleteTopicsRequest)
	require.Equal(t, int16(6), del.Version)
	require.Nil(t, del.TopicNames)
	require.Equal(t, []kmsg.DeleteTopicsRequestTopic{{TopicID: id}}, del.Topics)
}

func requireManagedCreate(t *testing.T, req kmsg.Request, brokers ...int32) {
	t.Helper()
	create := req.(*kmsg.CreateTopicsRequest)
	require.Len(t, create.Topics, 1)
	topic := create.Topics[0]
	require.Equal(t, identityTopic, topic.Topic)
	require.Equal(t, int32(-1), topic.NumPartitions)
	require.Equal(t, int16(-1), topic.ReplicationFactor)
	var assigned []int32
	for i, p := range topic.ReplicaAssignment {
		require.Equal(t, int32(i), p.Partition)
		require.Len(t, p.Replicas, 1)
		assigned = append(assigned, p.Replicas[0])
	}
	require.ElementsMatch(t, brokers, assigned)
	settings := make(map[string]string)
	require.Len(t, topic.Configs, 3)
	for _, setting := range topic.Configs {
		require.NotNil(t, setting.Value)
		settings[setting.Name] = *setting.Value
	}
	require.Equal(t, map[string]string{"message.timestamp.type": "LogAppendTime", "min.insync.replicas": "1", "retention.ms": "1800000"}, settings)
}

func testScheduledReplacement(t *testing.T) {
	s := newTopicScript()
	tm := s.tm
	// As in TestKMonLifecycle, run the real callbacks with monitor I/O disabled.
	stopped, stop := context.WithCancel(context.Background())
	stop()
	k := &KMon{rootCtx: stopped, cfg: &config.KMonConfig{
		ProducerMonitoringTopic: identityTopic,
		ProducerKafkaConfig:     &config.KafkaConfig{SeedBrokers: []string{"127.0.0.1:19092"}},
	}}
	withdraw, install := tm.changeDetectedCallback, tm.doneReconcilingCallback
	tm.changeDetectedCallback = func() {
		withdraw()
		k.changeDetectedCallback()
	}
	tm.doneReconcilingCallback = func(n int) {
		install(n)
		k.doneReconcilingCallback(n)
	}

	a, b := kadm.TopicID{1}, kadm.TopicID{2}
	s.see(namedRead(kadm.TopicDetail{Topic: identityTopic, Err: kerr.UnknownTopicOrPartition}), 5)
	s.see(namedRead(visibleTopic(a, 2)), 5)
	ticks := make(chan time.Time, 1)
	read := make(chan struct{}, 1)
	tm.listTopics = func(ctx context.Context, names ...string) (kadm.TopicDetails, error) {
		topics, err := s.listTopics(ctx, names...)
		if len(names) == 1 && len(s.reads) == 0 {
			select {
			case read <- struct{}{}:
			case <-ctx.Done():
			}
		}
		return topics, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	t.Cleanup(func() {
		cancel()
		await(t, done)
		runPromptly(t, k.monitorWG.Wait)
	})
	go func() {
		defer close(done)
		tm.run(ctx, ticks)
	}()

	var first, second *Monitor
	var secondUUID string
	for i, step := range []struct {
		id        kadm.TopicID
		sightings int
	}{{a, 5}, {b, 5}, {b, 1}, {b, 1}} {
		if i > 0 {
			s.see(namedRead(visibleTopic(step.id, 2)), step.sightings)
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
	require.Equal(t, 7, s.discoveries)
}

func testTopicRepairs(t *testing.T) {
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
		s.see(a, 5)
		s.see(a, 1)
		s.see(missing, 5)
		s.see(a, 5)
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
			require.True(t, s.tm.reconciling)
			s.see(layout(idB), 5)
			require.NoError(t, s.pass(t, ctx))
			s.see(layout(idB), 1)
			require.NoError(t, s.pass(t, ctx))
			require.Equal(t, append(events, "install 2"), s.events)
			require.Equal(t, idB, s.tm.applied.id)
			require.ElementsMatch(t, []int32{0, 2}, s.tm.appliedBrokers.Items())
			require.False(t, s.tm.reconciling)
		})
	}

	t.Run("broker joins and external creator wins before retry", func(t *testing.T) {
		s := running(t, a)
		s.see(missing, 5)
		s.reply = func(kmsg.Request) (kmsg.Response, error) { return nil, context.DeadlineExceeded }
		require.ErrorIs(t, s.pass(t, ctx), context.DeadlineExceeded)
		require.True(t, s.tm.reconciling)
		require.ElementsMatch(t, []int32{0, 1}, s.tm.intendedBrokers.Items())
		require.Equal(t, idA, s.tm.applied.id)

		s.reply = nil
		s.brokers = append(s.brokers, kadm.BrokerDetail{NodeID: 2})
		replacement := namedRead(visibleTopic(idC, 3))
		s.see(replacement, 5)
		require.NoError(t, s.pass(t, ctx))
		require.False(t, s.tm.reconciling)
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
		require.Equal(t, idB, s.tm.applied.id)
	})

	t.Run("failed delete retries only confirmed original", func(t *testing.T) {
		s := newTopicScript()
		s.see(a, 5)
		s.reply = func(kmsg.Request) (kmsg.Response, error) { return nil, context.DeadlineExceeded }
		require.ErrorIs(t, s.pass(t, ctx), context.DeadlineExceeded)
		s.reply = nil
		s.see(a, 5)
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
		require.False(t, s.tm.reconciling)
	})

	t.Run("broker discovery contradicts legacy metadata", func(t *testing.T) {
		s := newTopicScript()
		s.see(legacy, 1)
		s.tm.listTopics = func(ctx context.Context, names ...string) (kadm.TopicDetails, error) {
			if len(names) == 0 {
				return a.topics, nil
			}
			return s.listTopics(ctx, names...)
		}
		require.Error(t, s.pass(t, ctx))
		require.Empty(t, s.events)
	})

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
		s.see(legacy, 6)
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
			require.True(t, s.tm.reconciling)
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
		require.True(t, s.tm.reconciling)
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
