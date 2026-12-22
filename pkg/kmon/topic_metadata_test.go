package kmon

import (
	"context"
	"fmt"
	"net"
	"os"
	"syscall"
	"testing"
	"time"

	"github.com/pliu/kmon/internal/set"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

const identityTopic = "producer"

type metadataRead struct {
	topics kadm.TopicDetails
	err    error
}

func visibleTopic(id kadm.TopicID, count int) kadm.TopicDetail {
	td := kadm.TopicDetail{Topic: identityTopic, ID: id, Partitions: make(kadm.PartitionDetails)}
	for i := int32(0); i < int32(count); i++ {
		td.Partitions[i] = kadm.PartitionDetail{
			Topic: identityTopic, Partition: i, Leader: i, Replicas: []int32{i},
		}
	}
	return td
}

func namedRead(td kadm.TopicDetail) metadataRead {
	return metadataRead{topics: kadm.TopicDetails{identityTopic: td}}
}

// These managers have no write clients. Any withdrawal or attempt to issue a
// real write on inconclusive metadata fails the test.
func metadataManager(t *testing.T, read metadataRead) *TopicManager {
	t.Helper()
	return &TopicManager{
		topicName: identityTopic,
		listTopics: func(ctx context.Context, names ...string) (kadm.TopicDetails, error) {
			require.NoError(t, ctx.Err())
			require.Equal(t, []string{identityTopic}, names)
			return read.topics, read.err
		},
		changeDetectedCallback:  func() { require.FailNow(t, "unexpected withdrawal") },
		doneReconcilingCallback: func(int) { require.FailNow(t, "unexpected installation") },
	}
}

func scriptedMetadataWait(t *testing.T, reads ...metadataRead) *TopicManager {
	t.Helper()
	requests, delays := 0, 0
	tm := &TopicManager{topicName: identityTopic}
	tm.listTopics = func(ctx context.Context, names ...string) (kadm.TopicDetails, error) {
		require.NoError(t, ctx.Err())
		require.Equal(t, []string{identityTopic}, names)
		require.Equal(t, requests, delays)
		require.Less(t, requests, len(reads))
		read := reads[requests]
		requests++
		return read.topics, read.err
	}
	tm.metadataDelay = func(ctx context.Context, d time.Duration) error {
		require.Equal(t, 200*time.Millisecond, d)
		require.Equal(t, requests, delays+1)
		delays++
		return ctx.Err()
	}
	t.Cleanup(func() {
		require.Equal(t, len(reads), requests)
		require.Equal(t, requests-1, delays)
	})
	return tm
}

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
		reads := []metadataRead{a, b, legacy, absent, larger, absent}
		tm := &TopicManager{topicName: identityTopic}
		tm.listTopics = func(_ context.Context, names ...string) (kadm.TopicDetails, error) {
			require.Equal(t, []string{identityTopic}, names)
			require.NotEmpty(t, reads)
			read := reads[0]
			reads = reads[1:]
			return read.topics, read.err
		}
		for _, want := range []topicObservation{
			{present: true, id: idA, partitions: 2},
			{present: true, id: idB, partitions: 2},
			{present: true, partitions: 2},
			{},
		} {
			got, err := tm.observeTopic(ctx)
			require.NoError(t, err)
			require.Equal(t, want, got)
		}
		for _, want := range []int{3, 0} {
			count, err := tm.getTopicNumPartitions(ctx)
			require.NoError(t, err)
			require.Equal(t, want, count)
		}
		require.Empty(t, reads)
	})

	t.Run("inconclusive", func(t *testing.T) {
		gap := visibleTopic(idA, 3)
		delete(gap.Partitions, 1)
		negative := visibleTopic(idA, 1)
		negative.Partitions[-1] = kadm.PartitionDetail{Topic: identityTopic, Partition: -1, Replicas: []int32{0}}
		contradiction := visibleTopic(kadm.TopicID{}, 1)
		contradiction.Err = kerr.UnknownTopicOrPartition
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
			{"leader lost", leaderLost, kerr.LeaderNotAvailable},
			{"leader outside replicas", partition(func(p *kadm.PartitionDetail) { p.Leader = 2 }), nil},
			{"missing replicas", partition(func(p *kadm.PartitionDetail) { p.Replicas = nil }), nil},
			{"negative replica", partition(func(p *kadm.PartitionDetail) { p.Replicas = []int32{1, -1} }), nil},
			{"duplicate replica", partition(func(p *kadm.PartitionDetail) { p.Replicas = []int32{1, 1} }), nil},
		} {
			t.Run(tc.name, func(t *testing.T) {
				tm := metadataManager(t, tc.read)
				_, err := tm.getTopicNumPartitions(ctx)
				require.ErrorContains(t, err, identityTopic)
				err = tm.maybeReconcileTopic(ctx)
				require.ErrorContains(t, err, identityTopic)
				if tc.cause != nil {
					require.ErrorIs(t, err, tc.cause)
				}
				require.False(t, tm.reconciling)
				require.True(t, tm.reconcileMu.TryLock())
				tm.reconcileMu.Unlock()
			})
		}
	})

	t.Run("confirmation", func(t *testing.T) {
		refused := metadataRead{err: &net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)}}
		timeout := metadataRead{err: &net.OpError{Op: "dial", Net: "tcp", Err: context.DeadlineExceeded}}
		for _, tc := range []struct {
			name    string
			present bool
			reads   []metadataRead
		}{
			{"stable zero ID", true, []metadataRead{legacy, legacy, legacy, legacy, legacy}},
			{"ID change", true, []metadataRead{a, a, a, a, b, b, b, b, b}},
			{"count change", true, []metadataRead{b, b, b, b, larger, larger, larger, larger, larger}},
			{"absence interrupts visibility", true, []metadataRead{a, a, absent, a, a, a, a, a}},
			{"visibility interrupts absence", false, []metadataRead{absent, absent, b, absent, absent, absent, absent, absent}},
			{"retryable failures", true, []metadataRead{leaderLost, a, partitionErr, a, a, leaderLost, a, a}},
			{"refused dial", true, []metadataRead{a, refused, a, a, a, a}},
			{"dial timeout", true, []metadataRead{a, timeout, a, a, a, a}},
			{"request canceled with live parent", false, []metadataRead{absent, {err: context.Canceled}, absent, absent, absent, absent}},
			{"request unknown never proves absence", false, []metadataRead{absent, absent, requestUnknown, absent, absent, absent}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				tm := scriptedMetadataWait(t, tc.reads...)
				wait := tm.waitUntilTopicNoLongerExists
				if tc.present {
					wait = tm.waitUntilTopicExists
				}
				require.NoError(t, wait(ctx))
			})
		}
		t.Run("reappearance returned immediately", func(t *testing.T) {
			tm := scriptedMetadataWait(t, absent, absent, b)
			initial, err := tm.observeTopic(ctx)
			require.NoError(t, err)
			next, err := tm.confirmTopicState(ctx, initial)
			require.NoError(t, err)
			require.Equal(t, topicObservation{present: true, id: idB, partitions: 2}, next)
		})
		t.Run("permanent error", func(t *testing.T) {
			tm := scriptedMetadataWait(t, a, denied)
			err := tm.waitUntilTopicExists(ctx)
			require.ErrorIs(t, err, kerr.TopicAuthorizationFailed)
			require.ErrorContains(t, err, identityTopic)
			require.ErrorContains(t, err, "wait")
		})
		t.Run("closed client", func(t *testing.T) {
			tm := scriptedMetadataWait(t, a, metadataRead{err: kgo.ErrClientClosed})
			require.ErrorIs(t, tm.waitUntilTopicExists(ctx), kgo.ErrClientClosed)
		})
		t.Run("parent canceled during dial", func(t *testing.T) {
			parent, cancel := context.WithCancel(ctx)
			defer cancel()
			tm := scriptedMetadataWait(t, a, refused)
			read := tm.listTopics
			tm.listTopics = func(ctx context.Context, names ...string) (kadm.TopicDetails, error) {
				topics, err := read(ctx, names...)
				if err != nil {
					cancel()
				}
				return topics, err
			}
			require.ErrorIs(t, tm.waitUntilTopicExists(parent), context.Canceled)
		})
	})

	t.Run("broker discovery", testTopicBrokerDiscovery)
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
		tm := metadataManager(t, namedRead(managed))
		tm.previousBrokerSet = set.NewSet[int32]()
		for _, id := range []int32{0, 1, 2} {
			tm.previousBrokerSet.Add(id)
		}
		tm.applied = topicObservation{present: true, id: managed.ID, partitions: 3}
		tm.appliedBrokers = tm.previousBrokerSet
		tm.listBrokers = func(context.Context) (kadm.BrokerDetails, error) {
			return brokers, brokerErr
		}
		readNamed := tm.listTopics
		tm.listTopics = func(ctx context.Context, names ...string) (kadm.TopicDetails, error) {
			if len(names) > 0 {
				return readNamed(ctx, names...)
			}
			return topics, topicErr
		}
		return tm
	}

	t.Run("unavailable replica retained across leadership and order changes", func(t *testing.T) {
		tm := manager(t, live, nil, all, nil)
		require.NoError(t, tm.maybeReconcileTopic(ctx))
		live[0], live[1] = live[1], live[0]
		managed.Partitions[2] = kadm.PartitionDetail{Topic: identityTopic, Partition: 2, Leader: 0, Replicas: []int32{0, 1}}
		require.NoError(t, tm.maybeReconcileTopic(ctx))
	})

	t.Run("new topic still propagating", func(t *testing.T) {
		tm := manager(t, live, nil, kadm.TopicDetails{}, nil)
		previous := tm.previousBrokerSet
		tm.previousBrokerSet = nil
		initial := topicObservation{present: true, id: kadm.TopicID{1}, partitions: 1}
		ids, err := tm.getAllBrokers(ctx, initial)
		require.NoError(t, err)
		require.ElementsMatch(t, []int32{0, 1}, ids.Items())

		tm.previousBrokerSet = previous
		_, err = tm.getAllBrokers(ctx, initial)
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
		{"incomplete topic", live, nil, kadm.TopicDetails{identityTopic: managed, "other": {Topic: "other", Err: kerr.TopicAuthorizationFailed}}, nil, kerr.TopicAuthorizationFailed},
		{"incomplete partition", live, nil, kadm.TopicDetails{identityTopic: managed, "other": {Topic: "other", Partitions: kadm.PartitionDetails{
			0: {Topic: "other", Err: kerr.ReplicaNotAvailable},
		}}}, nil, kerr.ReplicaNotAvailable},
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
			require.False(t, tm.reconciling)
			require.Same(t, before, tm.previousBrokerSet)
		})
	}
}

func testTopicMetadataCancellation(t *testing.T) {
	t.Run("before lock or I/O", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		tm := &TopicManager{}
		tm.reconcileMu.Lock()
		defer tm.reconcileMu.Unlock()
		var err error
		runPromptly(t, func() { err = tm.maybeReconcileTopic(ctx) })
		require.ErrorIs(t, err, context.Canceled)
		_, err = tm.getTopicNumPartitions(ctx)
		require.ErrorIs(t, err, context.Canceled)
	})

	t.Run("during pacing", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		entered := make(chan time.Duration, 1)
		result := make(chan error, 1)
		done := make(chan struct{})
		t.Cleanup(func() {
			cancel()
			await(t, done)
		})
		tm := &TopicManager{topicName: identityTopic}
		reads := 0
		tm.listTopics = func(context.Context, ...string) (kadm.TopicDetails, error) {
			reads++
			return namedRead(visibleTopic(kadm.TopicID{1}, 1)).topics, nil
		}
		tm.metadataDelay = func(ctx context.Context, d time.Duration) error {
			entered <- d
			return waitForDelay(ctx, time.Hour)
		}
		go func() {
			defer close(done)
			result <- tm.waitUntilTopicExists(ctx)
		}()
		require.Equal(t, 200*time.Millisecond, await(t, entered))
		cancel()
		require.ErrorIs(t, await(t, result), context.Canceled)
		require.Equal(t, 1, reads)
	})

	t.Run("timeout", func(t *testing.T) {
		ctx, cancel := context.WithDeadline(context.Background(), time.Time{})
		defer cancel()
		tm := &TopicManager{}
		require.ErrorIs(t, tm.waitUntilTopicNoLongerExists(ctx), context.DeadlineExceeded)
	})
}
