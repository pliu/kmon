package kmon

import (
	"context"
	"fmt"
	"net"
	"os"
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/pliu/kmon/internal/set"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestTopicIdentity(t *testing.T) {
	ctx := context.Background()
	idA, idB := kadm.TopicID{1, 15: 2}, kadm.TopicID{1, 15: 3}
	a := namedRead(visibleTopic(idA, 2))
	b := namedRead(visibleTopic(idB, 2))
	larger := namedRead(visibleTopic(idB, 3))
	legacy := namedRead(visibleTopic(kadm.TopicID{}, 2))
	absent := namedRead(kadm.TopicDetail{Topic: identityTopic, Err: fmt.Errorf("named: %w", kerr.UnknownTopicOrPartition)})
	denied := namedRead(kadm.TopicDetail{Topic: identityTopic, Err: kerr.TopicAuthorizationFailed})
	requestUnknown := metadataRead{topics: absent.topics, err: kerr.UnknownTopicOrPartition}
	partition := func(change func(*kadm.PartitionDetail)) metadataRead {
		td := visibleTopic(idA, 2)
		p := td.Partitions[1]
		change(&p)
		td.Partitions[1] = p
		return namedRead(td)
	}
	leaderLost := partition(func(p *kadm.PartitionDetail) { p.Leader = -1 })
	partitionErr := partition(func(p *kadm.PartitionDetail) { p.Err = kerr.UnknownTopicOrPartition })

	t.Run("one fresh read per observation or count", func(t *testing.T) {
		s := newTopicScript()
		tm := s.tm
		for _, read := range []metadataRead{a, b, legacy, absent, larger, absent} {
			s.see(read, 1)
		}
		for _, want := range []topicObservation{
			{present: true, id: idA, partitions: 2},
			{present: true, id: idB, partitions: 2},
			{present: true, partitions: 2},
			{},
		} {
			got, err := tm.newPass().observeTopic(ctx)
			require.NoError(t, err)
			require.Equal(t, want, got.topicObservation)
		}
		for _, want := range []int{3, 0} {
			count, err := tm.getTopicNumPartitions(ctx)
			require.NoError(t, err)
			require.Equal(t, want, count)
		}
		s.checkReads(t)
	})

	t.Run("inconclusive", func(t *testing.T) {
		gap := visibleTopic(idA, 3)
		delete(gap.Partitions, 1)
		negative := visibleTopic(idA, 1)
		negative.Partitions[-1] = kadm.PartitionDetail{Topic: identityTopic, Partition: -1, Replicas: []int32{0}}
		contradiction := visibleTopic(kadm.TopicID{}, 1)
		contradiction.Err = kerr.UnknownTopicOrPartition
		allLost := visibleTopic(idA, 1)
		lost := allLost.Partitions[0]
		lost.Err = fmt.Errorf("stale: %w", kerr.LeaderNotAvailable)
		allLost.Partitions[0] = lost
		offlineLegacy := leaderLost.topics[identityTopic]
		offlineLegacy.ID = kadm.TopicID{}
		for _, tc := range []struct {
			name  string
			read  metadataRead
			cause error
		}{
			{"request unknown", requestUnknown, kerr.UnknownTopicOrPartition},
			{"request authorization", metadataRead{err: kerr.ClusterAuthorizationFailed}, kerr.ClusterAuthorizationFailed},
			{"omitted", metadataRead{topics: kadm.TopicDetails{}}, nil},
			{"wrong key", metadataRead{topics: kadm.TopicDetails{"other": absent.topics[identityTopic]}}, nil},
			{"wrong name", namedRead(kadm.TopicDetail{Topic: "other", Err: kerr.UnknownTopicOrPartition}), nil},
			{"extra entry", metadataRead{topics: kadm.TopicDetails{identityTopic: absent.topics[identityTopic], "other": {Topic: "other"}}}, nil},
			{"unknown with partitions", namedRead(contradiction), kerr.UnknownTopicOrPartition},
			{"unknown with ID", namedRead(kadm.TopicDetail{Topic: identityTopic, ID: idA, Err: kerr.UnknownTopicOrPartition}), kerr.UnknownTopicOrPartition},
			{"topic authorization", denied, kerr.TopicAuthorizationFailed},
			{"topic error", namedRead(kadm.TopicDetail{Topic: identityTopic, Err: kerr.UnknownTopicID}), kerr.UnknownTopicID},
			{"empty layout", namedRead(visibleTopic(idA, 0)), nil},
			{"gap", namedRead(gap), nil},
			{"negative partition", namedRead(negative), nil},
			{"wrong partition name", partition(func(p *kadm.PartitionDetail) { p.Topic = "other" }), nil},
			{"wrong partition key", partition(func(p *kadm.PartitionDetail) { p.Partition = 0 }), nil},
			{"partition error", partitionErr, kerr.UnknownTopicOrPartition},
			{"all leaders lost", namedRead(allLost), kerr.LeaderNotAvailable},
			{"invalid leader sentinel", partition(func(p *kadm.PartitionDetail) { p.Leader = -2 }), nil},
			{"invalid stale leader", partition(func(p *kadm.PartitionDetail) { p.Leader, p.Err = 0, kerr.LeaderNotAvailable }), nil},
			{"offline leader", partition(func(p *kadm.PartitionDetail) { p.OfflineReplicas = []int32{1} }), nil},
			{"negative offline ID", partition(func(p *kadm.PartitionDetail) { p.OfflineReplicas = []int32{-1} }), nil},
			{"unassigned offline ID", partition(func(p *kadm.PartitionDetail) { p.OfflineReplicas = []int32{0} }), nil},
			{"duplicate offline ID", partition(func(p *kadm.PartitionDetail) { p.Leader = -1; p.OfflineReplicas = []int32{1, 1} }), nil},
			{"leader lost without ID", namedRead(offlineLegacy), kerr.LeaderNotAvailable},
			{"leader and replicas lost", partition(func(p *kadm.PartitionDetail) { p.Leader, p.Replicas = -1, nil }), nil},
			{"leader outside replicas", partition(func(p *kadm.PartitionDetail) { p.Leader = 2 }), nil},
			{"missing replicas", partition(func(p *kadm.PartitionDetail) { p.Replicas = nil }), nil},
			{"negative replica", partition(func(p *kadm.PartitionDetail) { p.Replicas = []int32{1, -1} }), nil},
			{"duplicate replica", partition(func(p *kadm.PartitionDetail) { p.Replicas = []int32{1, 1} }), nil},
		} {
			t.Run(tc.name, func(t *testing.T) {
				tm := metadataManager(t, tc.read).tm
				_, err := tm.getTopicNumPartitions(ctx)
				require.ErrorContains(t, err, identityTopic)
				err = tm.maybeReconcileTopic(ctx)
				require.ErrorContains(t, err, identityTopic)
				if tc.cause != nil {
					require.ErrorIs(t, err, tc.cause)
				}
				require.Nil(t, tm.pending)
				require.True(t, tm.reconcileMu.TryLock())
				tm.reconcileMu.Unlock()

				// Only the named request has the exact-one-entry contract.
				if _, ok := tc.read.topics[identityTopic]; !ok || len(tc.read.topics) != 1 || tc.read.err != nil {
					return
				}
				s := newTopicScript()
				s.see(a, 1)
				s.listAt(1, tc.read.topics)
				err = s.pass(t, ctx)
				require.ErrorContains(t, err, identityTopic)
				if tc.cause != nil {
					require.ErrorIs(t, err, tc.cause)
				}
				require.Empty(t, s.events)
				require.Empty(t, s.requests)
				require.Nil(t, s.tm.pending)
			})
		}
	})

	t.Run("snapshot owns physical assignments", func(t *testing.T) {
		s := newTopicScript()
		td := visibleTopic(idA, 3)
		p := td.Partitions[1]
		p.Replicas, p.OfflineReplicas = []int32{1, 0}, []int32{1}
		p.Err = fmt.Errorf("stale: %w", kerr.LeaderNotAvailable)
		td.Partitions[1] = p
		s.read = func(context.Context, ...string) (kadm.TopicDetails, error) {
			return namedRead(td).topics, nil
		}
		n, err := s.tm.getTopicNumPartitions(ctx)
		require.NoError(t, err)
		require.Equal(t, 3, n)
		require.Empty(t, s.tm.ids.candidates)
		require.True(t, s.tm.ids.supported.Load())
		got, err := s.tm.newPass().observeTopic(ctx)
		require.NoError(t, err)
		require.Contains(t, s.tm.ids.candidates, idA)
		require.Equal(t, []int32{1, 0}, p.Replicas)
		p.Replicas[0] = 99
		require.Equal(t, []partitionSnapshot{
			{replicas: []int32{0}, leader: 0, available: true},
			{replicas: []int32{0, 1}, leader: 1, available: false},
			{replicas: []int32{2}, leader: 2, available: true},
		}, got.layout)
	})

	t.Run("no common live leader", func(t *testing.T) {
		for _, stale := range []bool{false, true} {
			s := newTopicScript()
			s.see(leaderLost, 1)
			listed := visibleTopic(idA, 2)
			if stale {
				s.brokers = s.brokers[1:]
			} else {
				p := listed.Partitions[0]
				p.Err = kerr.LeaderNotAvailable
				listed.Partitions[0] = p
			}
			s.listAt(1, namedRead(listed).topics)
			require.ErrorIs(t, s.pass(t, ctx), kerr.LeaderNotAvailable)
			require.Empty(t, s.events)
			require.Empty(t, s.requests)
			require.Nil(t, s.tm.pending)
		}
	})

	t.Run("leader lost on installed monitor", testInstalledLayout)
	t.Run("confirmation", func(t *testing.T) {
		refused := metadataRead{err: &net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)}}
		timeout := metadataRead{err: &net.OpError{Op: "dial", Net: "tcp", Err: context.DeadlineExceeded}}
		visibleA := topicObservation{present: true, id: idA, partitions: 2}
		visibleB := topicObservation{present: true, id: idB, partitions: 2}
		for _, tc := range []struct {
			name  string
			want  topicObservation
			reads []metadataRead
		}{
			{"stable zero ID", topicObservation{present: true, partitions: 2}, []metadataRead{legacy, legacy, legacy, legacy, legacy}},
			{"ID change", visibleB, []metadataRead{a, a, a, a, b}},
			{"count change", topicObservation{present: true, id: idB, partitions: 3}, []metadataRead{b, b, b, b, larger}},
			{"absence interrupts visibility", topicObservation{}, []metadataRead{a, a, absent}},
			{"visibility interrupts absence", visibleB, []metadataRead{absent, absent, b}},
			{"retryable failures", visibleA, []metadataRead{partitionErr, a, partitionErr, a, a, partitionErr, a, a}},
			{"refused dial", visibleA, []metadataRead{a, refused, a, a, a, a}},
			{"dial timeout", visibleA, []metadataRead{a, timeout, a, a, a, a}},
			{"request canceled with live parent", topicObservation{}, []metadataRead{absent, {err: context.Canceled}, absent, absent, absent, absent}},
			{"request unknown never proves absence", topicObservation{}, []metadataRead{absent, absent, requestUnknown, absent, absent, absent}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				next, err := newTopicScript().confirm(t, ctx, tc.reads...)
				require.NoError(t, err)
				require.Equal(t, tc.want, next)
			})
		}
		t.Run("permanent error", func(t *testing.T) {
			s := newTopicScript()
			s.see(a, 1)
			s.configReplies = []configReply{matchingSettings()}
			s.see(denied, 1)
			err := s.pass(t, ctx)
			require.ErrorIs(t, err, kerr.TopicAuthorizationFailed)
			require.ErrorContains(t, err, identityTopic)
			require.ErrorContains(t, err, "confirm change")
		})
		t.Run("closed client", func(t *testing.T) {
			_, err := newTopicScript().confirm(t, ctx, a, metadataRead{err: kgo.ErrClientClosed})
			require.ErrorIs(t, err, kgo.ErrClientClosed)
		})
		t.Run("parent canceled during dial", func(t *testing.T) {
			parent, cancel := context.WithCancel(ctx)
			defer cancel()
			s := newTopicScript()
			s.read = func(ctx context.Context, names ...string) (kadm.TopicDetails, error) {
				topics, err := s.defaultTopics(ctx, names...)
				if err != nil {
					cancel()
				}
				return topics, err
			}
			_, err := s.confirm(t, parent, a, refused)
			require.ErrorIs(t, err, context.Canceled)
		})
	})

	t.Run("broker discovery", testTopicBrokerDiscovery)
	t.Run("startup reuse", testStartupReuse)
	t.Run("startup settings", testStartupSettings)
	t.Run("scheduled replacement", testScheduledReplacement)
	t.Run("incident retries", testIncidentRetries)
	t.Run("incident failure delay", testIncidentFailureDelay)
	t.Run("repairs", testTopicRepairs)
	t.Run("cancellation", testTopicMetadataCancellation)
}

func testTopicBrokerDiscovery(t *testing.T) {
	ctx := context.Background()
	live := kadm.BrokerDetails{{NodeID: 1}, {NodeID: 0}}
	// Broker 2 only appears as an unavailable replica of another topic.
	other := kadm.TopicDetail{Topic: "other", Partitions: kadm.PartitionDetails{
		0: {Topic: "other", Leader: 1, Replicas: []int32{1, 2}, OfflineReplicas: []int32{2}},
	}}
	managed := visibleTopic(kadm.TopicID{1}, 3)
	managed.Partitions[2] = kadm.PartitionDetail{Topic: identityTopic, Partition: 2, Leader: 1, Replicas: []int32{1, 0}}
	all := kadm.TopicDetails{identityTopic: managed, "other": other}
	manager := func(t *testing.T, brokers kadm.BrokerDetails, brokerErr error, topics kadm.TopicDetails, topicErr error) *TopicManager {
		t.Helper()
		s := metadataManager(t, metadataRead{topics: cloneTopics(namedRead(managed).topics)})
		tm := s.tm
		tm.previousBrokerSet = set.NewSet[int32]()
		for _, id := range []int32{0, 1, 2} {
			tm.previousBrokerSet.Add(id)
		}
		tm.applied = topicObservation{present: true, id: managed.ID, partitions: 3}
		tm.appliedBrokers = tm.previousBrokerSet
		s.brokers, s.brokerErr = brokers, brokerErr
		readNamed := s.read
		s.read = func(ctx context.Context, names ...string) (kadm.TopicDetails, error) {
			if len(names) > 0 {
				return readNamed(ctx, names...)
			}
			return topics, topicErr
		}
		return tm
	}

	t.Run("unavailable replica retained across leadership and order changes", func(t *testing.T) {
		listed := cloneTopics(all)
		brokers := slices.Clone(live)
		tm := manager(t, brokers, nil, listed, nil)
		require.NoError(t, tm.maybeReconcileTopic(ctx))
		brokers[0], brokers[1] = brokers[1], brokers[0]
		// The independent named reply still reports leader 1 and order [1,0].
		listed[identityTopic].Partitions[2] = kadm.PartitionDetail{Topic: identityTopic, Partition: 2, Leader: 0, Replicas: []int32{0, 1}}
		require.NoError(t, tm.maybeReconcileTopic(ctx))
	})

	t.Run("offline partition of another topic still identifies a broker", func(t *testing.T) {
		offline := kadm.TopicDetail{Topic: "other", Partitions: kadm.PartitionDetails{
			0: {Topic: "other", Leader: -1, Err: kerr.LeaderNotAvailable, Replicas: []int32{2}},
		}}
		tm := manager(t, live, nil, kadm.TopicDetails{identityTopic: managed, "other": offline}, nil)
		require.NoError(t, tm.maybeReconcileTopic(ctx))
	})

	t.Run("unrelated errors do not block a complete live set", func(t *testing.T) {
		for _, other := range []kadm.TopicDetail{
			{Topic: "other", Err: kerr.TopicAuthorizationFailed},
			{Topic: "other", Partitions: kadm.PartitionDetails{0: {Topic: "other", Err: kerr.ReplicaNotAvailable}}},
		} {
			tm := manager(t, append(live, kadm.BrokerDetail{NodeID: 2}), nil, kadm.TopicDetails{identityTopic: managed, "other": other}, nil)
			require.NoError(t, tm.maybeReconcileTopic(ctx))
		}
	})

	t.Run("new topic still propagating", func(t *testing.T) {
		tm := manager(t, live, nil, kadm.TopicDetails{}, nil)
		previous := tm.previousBrokerSet
		tm.previousBrokerSet = nil
		tm.applied, tm.appliedBrokers = topicObservation{}, nil
		initial, err := validateTopic(identityTopic, visibleTopic(kadm.TopicID{1}, 1))
		require.NoError(t, err)
		discovery, err := tm.newPass().getAllBrokers(ctx, initial)
		require.NoError(t, err)
		require.ElementsMatch(t, []int32{0, 1}, discovery.ids.Items())

		tm.previousBrokerSet = previous
		_, err = tm.newPass().getAllBrokers(ctx, initial)
		require.Error(t, err)
	})

	for _, tc := range []struct {
		name      string
		brokers   kadm.BrokerDetails
		brokerErr error
		topics    kadm.TopicDetails
		topicErr  error
		cause     error
	}{
		{"failed broker list", live, kerr.NetworkException, all, nil, kerr.NetworkException},
		{"empty broker list", nil, nil, all, nil, nil},
		{"invalid broker", kadm.BrokerDetails{{NodeID: -1}}, nil, all, nil, nil},
		{"duplicate broker", kadm.BrokerDetails{{NodeID: 1}, {NodeID: 1}}, nil, all, nil, nil},
		{"failed topic list", live, nil, all, kerr.ClusterAuthorizationFailed, kerr.ClusterAuthorizationFailed},
		{"missing list", live, nil, nil, nil, nil},
		{"missing visible topic", live, nil, kadm.TopicDetails{}, nil, nil},
		{"incomplete topic cannot shrink", live, nil, kadm.TopicDetails{identityTopic: managed, "other": {Topic: "other", Err: kerr.TopicAuthorizationFailed}}, nil, nil},
		{"incomplete partition cannot shrink", live, nil, kadm.TopicDetails{identityTopic: managed, "other": {Topic: "other", Partitions: kadm.PartitionDetails{
			0: {Topic: "other", Err: kerr.ReplicaNotAvailable},
		}}}, nil, nil},
		{"missing replicas", live, nil, kadm.TopicDetails{identityTopic: managed, "other": {Topic: "other", Partitions: kadm.PartitionDetails{
			0: {Topic: "other"},
		}}}, nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tm := manager(t, tc.brokers, tc.brokerErr, tc.topics, tc.topicErr)
			before := tm.previousBrokerSet
			err := tm.maybeReconcileTopic(ctx)
			require.Error(t, err)
			if tc.cause != nil {
				require.ErrorIs(t, err, tc.cause)
			}
			require.Nil(t, tm.pending)
			require.Same(t, before, tm.previousBrokerSet)
		})
	}
}

func testTopicMetadataCancellation(t *testing.T) {
	t.Run("during pacing", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		entered := make(chan time.Duration, 1)
		result := make(chan error, 1)
		done := make(chan struct{})
		t.Cleanup(func() {
			cancel()
			await(t, done)
		})
		s := newTopicScript()
		tm := s.tm
		s.see(namedRead(visibleTopic(kadm.TopicID{1}, 1)), 1)
		pass := tm.newPass()
		initial, err := pass.nextTopicObservation(ctx, false)
		require.NoError(t, err)
		tm.metadataDelay = func(ctx context.Context, d time.Duration) error {
			entered <- d
			return waitForDelay(ctx, time.Hour)
		}
		go func() {
			defer close(done)
			_, err := pass.confirmTopicState(ctx, initial, nil)
			result <- err
		}()
		require.Equal(t, 200*time.Millisecond, await(t, entered))
		cancel()
		require.ErrorIs(t, await(t, result), context.Canceled)
		require.NoError(t, s.unexpectedRead)
		require.Empty(t, s.reads)
	})

	t.Run("timeout", func(t *testing.T) {
		ctx, cancel := context.WithDeadline(context.Background(), time.Time{})
		defer cancel()
		tm := &TopicManager{}
		_, err := tm.newPass().nextTopicObservation(ctx, false)
		require.ErrorIs(t, err, context.DeadlineExceeded)
	})
}

func testInstalledLayout(t *testing.T) {
	ctx := context.Background()
	id := kadm.TopicID{1}
	healthy := visibleTopic(id, 3)
	for _, tc := range []struct {
		name   string
		leader int32
		err    error
	}{
		{"sentinel", -1, nil},
		{"wrapped", -1, fmt.Errorf("broker: %w", kerr.LeaderNotAvailable)},
		{"stale assigned leader", 1, kerr.LeaderNotAvailable},
	} {
		for _, path := range []string{"named", "listed", "both"} {
			t.Run(tc.name+"/"+path, func(t *testing.T) {
				s := newTopicScript()
				tm := s.tm
				s.brokers = kadm.BrokerDetails{{NodeID: 0}, {NodeID: 2}}
				applied := topicObservation{present: true, id: id, partitions: 3}
				tm.applied = applied
				tm.appliedBrokers = set.NewSet[int32]()
				for i := range int32(3) {
					tm.appliedBrokers.Add(i)
				}
				lost := visibleTopic(id, 3)
				p := lost.Partitions[1]
				p.Leader, p.Err = tc.leader, tc.err
				lost.Partitions[1] = p
				named, listed := lost, lost
				if path == "named" {
					listed = healthy
				}
				if path == "listed" {
					named = healthy
				}
				for range 2 {
					s.see(namedRead(named), 1)
					s.listAt(1, namedRead(listed).topics)
					require.NoError(t, s.pass(t, ctx))
				}
				s.see(namedRead(lost), 1)
				require.NoError(t, tm.reconcileTopic(ctx, true))
				s.brokers = append(s.brokers, kadm.BrokerDetail{NodeID: 1})
				s.see(namedRead(healthy), 1)
				require.NoError(t, s.pass(t, ctx))
				require.Equal(t, 3, s.discoveries)
				require.Empty(t, s.delays)
				require.Equal(t, applied, tm.applied)
				require.ElementsMatch(t, []int32{0, 1, 2}, tm.appliedBrokers.Items())
				require.Nil(t, tm.pending)
				require.Empty(t, s.events)
				require.Empty(t, s.requests)
			})
		}
	}
}
