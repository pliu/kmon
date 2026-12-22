//go:build integration

package kmon

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/pliu/kmon/pkg/config"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

type fixtureStub struct {
	events               []string
	list                 func(context.Context, string) (kadm.TopicDetails, error)
	createErr, deleteErr error
	createRequestErr     error
	onDelete             func(context.Context, string)
	onCreate             func(context.Context, string)
	timeout              int32
}

func (s *fixtureStub) BrokerMetadata(context.Context) (kadm.Metadata, error) {
	return kadm.Metadata{Controller: 1, Brokers: kadm.BrokerDetails{{NodeID: 1}, {NodeID: 2}, {NodeID: 3}}}, nil
}

func (s *fixtureStub) ListTopics(ctx context.Context, names ...string) (kadm.TopicDetails, error) {
	s.events = append(s.events, "list "+strings.Join(names, ","))
	if len(names) != 1 {
		return nil, errors.New("expected one exact topic")
	}
	name := names[0]
	if s.list != nil {
		return s.list(ctx, name)
	}
	return kadm.TopicDetails{name: {Topic: name, Err: kerr.UnknownTopicOrPartition}}, nil
}

func (s *fixtureStub) CreateTopic(ctx context.Context, _ int32, _ int16, _ map[string]*string, name string) (kadm.CreateTopicResponse, error) {
	s.events = append(s.events, "create "+name)
	if s.onCreate != nil {
		s.onCreate(ctx, name)
	}
	if s.createRequestErr != nil {
		return kadm.CreateTopicResponse{}, s.createRequestErr
	}
	return kadm.CreateTopicResponse{Topic: name, Err: s.createErr}, s.createErr
}

func (s *fixtureStub) DeleteTopic(ctx context.Context, name string) (kadm.DeleteTopicResponse, error) {
	s.events = append(s.events, "delete "+name)
	if s.onDelete != nil {
		s.onDelete(ctx, name)
	}
	return kadm.DeleteTopicResponse{Topic: name, Err: s.deleteErr}, s.deleteErr
}

func (s *fixtureStub) SetTimeoutMillis(ms int32) { s.timeout = ms }
func (s *fixtureStub) Close()                    { s.events = append(s.events, "close") }

func stubFixture(t *testing.T, names ...string) (*integrationFixture, *fixtureStub) {
	t.Helper()
	s := &fixtureStub{}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	f := &integrationFixture{test: t.Name(), work: ctx, cancel: cancel, admin: s, logf: t.Logf}
	if len(names) == 0 {
		names = []string{"test"}
	}
	for _, name := range names {
		f.addTopic(name)
	}
	return f, s
}

func fixtureLayout() kadm.TopicDetail {
	return namedLayout("test", kadm.TopicID{42})
}

func namedLayout(name string, id kadm.TopicID) kadm.TopicDetail {
	return kadm.TopicDetail{
		Topic: name, ID: id,
		Partitions: kadm.PartitionDetails{
			0: {Topic: name, Partition: 0, Leader: 1, Replicas: []int32{1}},
			1: {Topic: name, Partition: 1, Leader: 2, Replicas: []int32{2}},
			2: {Topic: name, Partition: 2, Leader: 3, Replicas: []int32{3}},
		},
	}
}

func TestIntegrationFixture(t *testing.T) {
	t.Run("prelaunch recording", testServiceEvents)
	t.Run("fault timing", testFaultTiming)
	t.Run("mirror destination absence", testMirrorAbsence)
	t.Run("relay offset continuation", testRelayContinuation)
	t.Run("relay failed delivery", testRelayFailures)
	t.Run("relay worker cleanup", testRelayCleanup)
	t.Run("automatic request retries disabled", func(t *testing.T) {
		client, err := newFixtureClient([]string{"broker:9092"})
		require.NoError(t, err)
		t.Cleanup(client.Close)
		require.Equal(t, int64(0), client.OptValue(kgo.RequestRetries))
		require.Equal(t, false, client.OptValue(kgo.AllowAutoTopicCreation))
	})
	t.Run("transient metadata connection errors", func(t *testing.T) {
		t.Parallel()
		f, s := stubFixture(t)
		s.list = func(context.Context, string) (kadm.TopicDetails, error) {
			if len(s.events) == 1 {
				return nil, os.NewSyscallError("read", syscall.ECONNRESET)
			}
			return kadm.TopicDetails{"test": fixtureLayout()}, nil
		}
		p := f.topics[0].phase("metadata", time.Second)
		defer p.cancel()
		require.NoError(t, p.ready(3, 1, kadm.TopicID{}))
		require.Len(t, s.events, 2)
	})
	t.Run("seeds", func(t *testing.T) {
		seeds, err := integrationBrokers("", false)
		require.NoError(t, err)
		require.Equal(t, []string{"localhost:10000"}, seeds)
		seeds, err = integrationBrokers("  broker:1 , [::1]:65535 , 127.0.0.1:09092 ", true)
		require.NoError(t, err)
		require.Equal(t, []string{"broker:1", "[::1]:65535", "127.0.0.1:09092"}, seeds)
		for _, bad := range []string{"", "  ", ",a:1", "a:1, ", "a:1,,b:2", "a:1,b", ":12", "a:", "a:0", "a:65536", "a:-1", "a:+1", "a:1.0", "a:0x10", "a: 2", "a b:1", "::1:9092", "[bad]:90",
			"[127.0.0.1]:9092", "broker:1, host..name:9092", "-broker:9092", "broker-:9092",
			strings.Repeat("b", 64) + ":9092",
		} {
			_, err := integrationBrokers(bad, true)
			require.Error(t, err, bad)
		}
	})
	t.Run("unique per invocation", func(t *testing.T) {
		seen := map[string]bool{}
		for _, name := range []string{"service", "normal", "mirror", "missing", "incorrect", "deletion", "replacement", "source", "destination"} {
			for range 2 {
				topic := integrationTopic(name)
				id, ok := strings.CutPrefix(topic, "kmon-it-"+name+"-")
				require.True(t, ok)
				require.NoError(t, uuid.Validate(id))
				require.False(t, seen[topic])
				seen[topic] = true
			}
		}
	})
	t.Run("only named absence", func(t *testing.T) {
		f, s := stubFixture(t)
		require.NoError(t, f.reserve())
		require.ErrorIs(t, f.topics[0].last.Err, kerr.UnknownTopicOrPartition)
		require.False(t, f.topics[0].owned)
		require.NoError(t, f.shutdown(time.Second, time.Second))
		require.Equal(t, []string{"list test", "close"}, s.events)
	})
	t.Run("request and partition errors do not prove absence", func(t *testing.T) {
		t.Parallel()
		f, s := stubFixture(t)
		s.list = func(context.Context, string) (kadm.TopicDetails, error) {
			switch len(s.events) {
			case 1:
				return nil, kerr.UnknownTopicOrPartition
			case 2:
				return kadm.TopicDetails{"test": {Topic: "test", Partitions: kadm.PartitionDetails{
					0: {Topic: "test", Err: kerr.UnknownTopicOrPartition},
				}}}, nil
			case 3:
				return kadm.TopicDetails{"test": {Topic: "test", ID: kadm.TopicID{1}, Err: kerr.UnknownTopicOrPartition}}, nil
			default:
				return kadm.TopicDetails{"test": fixtureLayout()}, nil
			}
		}
		require.ErrorContains(t, f.reserve(), "collision")
		require.Len(t, s.events, 4)
		require.False(t, f.topics[0].owned)
	})
	t.Run("topic ID propagates before layout", func(t *testing.T) {
		t.Parallel()
		f, s := stubFixture(t)
		topic := f.topics[0]
		s.list = func(context.Context, string) (kadm.TopicDetails, error) {
			td := fixtureLayout()
			if len(s.events) == 1 {
				td.Err, td.Partitions = kerr.UnknownTopicOrPartition, nil
			}
			return kadm.TopicDetails{"test": td}, nil
		}
		p := topic.phase("visibility", time.Second)
		defer p.cancel()
		require.NoError(t, p.ready(3, 1, kadm.TopicID{}))
		require.Len(t, s.events, 2)
		require.Equal(t, fixtureLayout(), topic.last)
	})
	for _, tc := range []struct {
		name  string
		reply kadm.TopicDetails
		err   error
		want  string
	}{
		{"missing response", nil, nil, "malformed"},
		{"absence with partitions", kadm.TopicDetails{"test": {Topic: "test", Err: kerr.UnknownTopicOrPartition, Partitions: fixtureLayout().Partitions}}, nil, "malformed"},
		{"wrong detail name", kadm.TopicDetails{"test": {Topic: "other", Err: kerr.UnknownTopicOrPartition}}, nil, "malformed"},
		{"wrong name", kadm.TopicDetails{"other": {Topic: "other", Err: kerr.UnknownTopicOrPartition}}, nil, "malformed"},
		{"request error", nil, kerr.ClusterAuthorizationFailed, "CLUSTER_AUTHORIZATION_FAILED"},
		{"topic error", kadm.TopicDetails{"test": {Topic: "test", Err: kerr.TopicAuthorizationFailed}}, nil, "TOPIC_AUTHORIZATION_FAILED"},
		{"partition error", kadm.TopicDetails{"test": {Topic: "test", Partitions: kadm.PartitionDetails{
			0: {Topic: "test", Err: kerr.LeaderNotAvailable},
			1: {Topic: "test", Partition: 1, Err: kerr.InvalidRequest},
		}}}, nil, "INVALID_REQUEST"},
		{"existing topic", kadm.TopicDetails{"test": fixtureLayout()}, nil, "collision"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, s := stubFixture(t)
			s.list = func(context.Context, string) (kadm.TopicDetails, error) { return tc.reply, tc.err }
			require.ErrorContains(t, f.reserve(), tc.want)
			require.False(t, f.topics[0].owned)
			require.NoError(t, f.shutdown(time.Second, time.Second))
			require.Equal(t, []string{"list test", "close"}, s.events)
		})
	}
	t.Run("layout", func(t *testing.T) {
		require.True(t, topicReady(fixtureLayout(), 3, 1))
		for _, change := range []func(*kadm.TopicDetail){
			func(td *kadm.TopicDetail) { td.ID = kadm.TopicID{} },
			func(td *kadm.TopicDetail) { delete(td.Partitions, 1) },
			func(td *kadm.TopicDetail) {
				delete(td.Partitions, 0)
				td.Partitions[3] = kadm.PartitionDetail{Partition: 3, Replicas: []int32{3}}
			},
			func(td *kadm.TopicDetail) { p := td.Partitions[2]; p.Leader = -1; td.Partitions[2] = p },
			func(td *kadm.TopicDetail) { p := td.Partitions[1]; p.Replicas = []int32{1, 2}; td.Partitions[1] = p },
		} {
			td := fixtureLayout()
			change(&td)
			require.False(t, topicReady(td, 3, 1))
		}
	})
	t.Run("retry reads and stale ID", func(t *testing.T) {
		t.Parallel()
		f, s := stubFixture(t)
		p := f.topics[0].phase("retry", 5*time.Second)
		defer p.cancel()
		td := fixtureLayout()
		old := td.ID
		var last context.Context
		s.list = func(ctx context.Context, _ string) (kadm.TopicDetails, error) {
			deadline, ok := ctx.Deadline()
			require.True(t, ok)
			require.LessOrEqual(t, time.Until(deadline), 2*time.Second)
			if last != nil {
				require.ErrorIs(t, last.Err(), context.Canceled)
			}
			last = ctx
			switch len(s.events) {
			case 1:
				return nil, context.DeadlineExceeded
			case 2:
				return kadm.TopicDetails{"test": {Topic: "test", Err: kerr.LeaderNotAvailable}}, nil
			case 3:
				return kadm.TopicDetails{"test": td}, nil
			default:
				td.ID = kadm.TopicID{43}
				return kadm.TopicDetails{"test": td}, nil
			}
		}
		require.NoError(t, p.ready(3, 1, old))
		require.Len(t, s.events, 4)
		require.ErrorIs(t, last.Err(), context.Canceled)
	})
	t.Run("cancelled", func(t *testing.T) {
		f, s := stubFixture(t)
		f.cancel()
		require.ErrorIs(t, f.reserve(), context.Canceled)
		require.Empty(t, s.events)
	})
	t.Run("cancellation during successful read", func(t *testing.T) {
		f, s := stubFixture(t)
		s.list = func(context.Context, string) (kadm.TopicDetails, error) {
			f.cancel()
			return kadm.TopicDetails{"test": {Topic: "test", Err: kerr.UnknownTopicOrPartition}}, nil
		}
		require.ErrorIs(t, f.reserve(), context.Canceled)
		require.Len(t, s.events, 1)
	})
	t.Run("last observation survives timeout", func(t *testing.T) {
		t.Parallel()
		f, s := stubFixture(t)
		p := f.topics[0].phase("replacement", 250*time.Millisecond)
		defer p.cancel()
		td := fixtureLayout()
		s.list = func(ctx context.Context, _ string) (kadm.TopicDetails, error) {
			if len(s.events) == 1 {
				return kadm.TopicDetails{"test": td}, nil
			}
			<-ctx.Done()
			return nil, ctx.Err()
		}
		err := p.ready(3, 1, td.ID)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Len(t, s.events, 2)
		require.ErrorContains(t, err, "observed=id="+td.ID.String())
		require.ErrorContains(t, err, "last Kafka error=context deadline exceeded")
	})
	t.Run("ambiguous create", func(t *testing.T) {
		f, s := stubFixture(t)
		s.createErr = context.DeadlineExceeded
		s.deleteErr = kerr.UnknownTopicOrPartition
		require.ErrorIs(t, f.topics[0].createInitial(1, 1), s.createErr)
		require.True(t, f.topics[0].owned)
		require.NoError(t, f.shutdown(time.Second, time.Second))
		require.Equal(t, []string{"create test", "delete test", "list test", "close"}, s.events)
	})
	t.Run("intentional delete must succeed", func(t *testing.T) {
		f, s := stubFixture(t)
		f.topics[0].owned = true
		s.deleteErr = kerr.UnknownTopicOrPartition
		p := f.topics[0].phase("delete", time.Second)
		defer p.cancel()
		require.ErrorIs(t, p.delete(false), kerr.UnknownTopicOrPartition)
		require.Equal(t, []string{"delete test"}, s.events)
	})
	t.Run("cancel join delete confirm close", func(t *testing.T) {
		f, s := stubFixture(t)
		f.topics[0].owned = true
		f.start("owner", func() { <-f.work.Done() }, func() { s.events = append(s.events, "join") })
		s.onDelete = func(ctx context.Context, _ string) {
			require.ErrorIs(t, f.work.Err(), context.Canceled)
			require.NoError(t, ctx.Err())
			_, ok := ctx.Deadline()
			require.True(t, ok)
		}
		require.NoError(t, f.shutdown(time.Second, time.Second))
		require.Equal(t, []string{"join", "delete test", "list test", "close"}, s.events)
	})
	t.Run("failed join protects topic", func(t *testing.T) {
		f, s := stubFixture(t)
		f.topics[0].owned = true
		f.stage = "created"
		f.workers = []*fixtureWorker{{name: "live manager", done: make(chan struct{})}}
		err := f.shutdown(0, time.Second)
		require.ErrorContains(t, err, "live manager")
		require.ErrorContains(t, err, "created")
		require.Equal(t, []string{"close"}, s.events)
	})
	t.Run("early exit and cleanup error", func(t *testing.T) {
		f, s := stubFixture(t)
		f.topics[0].owned = true
		s.deleteErr = errors.New("delete failed")
		f.start("monitor", func() {}, nil)
		await(t, f.returned)
		err := f.shutdown(time.Second, time.Second)
		require.ErrorContains(t, err, "monitor returned")
		require.ErrorIs(t, err, s.deleteErr)
		require.Equal(t, []string{"delete test", "close"}, s.events)
	})
	t.Run("independent named observations and diagnostics", func(t *testing.T) {
		f, s := stubFixture(t, "source", "destination")
		require.NoError(t, f.reserve())
		require.Equal(t, []string{"list source", "list destination"}, s.events)
		source, destination := f.topics[0], f.topics[1]
		for _, topic := range f.topics {
			require.ErrorIs(t, topic.last.Err, kerr.UnknownTopicOrPartition)
			require.Equal(t, topic.name, topic.last.Topic)
			require.False(t, topic.owned)
		}

		ids := map[string]kadm.TopicID{"source": {1}, "destination": {2}}
		s.list = func(_ context.Context, name string) (kadm.TopicDetails, error) {
			return kadm.TopicDetails{name: namedLayout(name, ids[name])}, nil
		}
		for _, topic := range []*fixtureTopic{destination, source, destination} {
			p := topic.phase("observe", time.Second)
			require.NoError(t, p.ready(3, 1, topic.last.ID))
			p.cancel()
			ids["destination"] = kadm.TopicID{3}
		}
		require.Equal(t, kadm.TopicID{1}, source.last.ID)
		require.Equal(t, kadm.TopicID{3}, destination.last.ID)
		s.list = func(context.Context, string) (kadm.TopicDetails, error) {
			return nil, kerr.TopicAuthorizationFailed
		}
		for _, topic := range f.topics {
			p := topic.phase("check", time.Second)
			err := p.ready(3, 1, kadm.TopicID{})
			p.cancel()
			require.ErrorIs(t, err, kerr.TopicAuthorizationFailed)
			require.ErrorContains(t, err, "topic="+topic.name)
			require.ErrorContains(t, err, "observed=id="+ids[topic.name].String())
			require.Equal(t, ids[topic.name], topic.last.ID)
		}
		require.NoError(t, f.shutdown(time.Second, time.Second))
		require.Equal(t, "close", s.events[len(s.events)-1])
	})
	t.Run("partial reservation closes acquired resources", func(t *testing.T) {
		f, s := stubFixture(t, "source", "destination")
		s.list = func(_ context.Context, name string) (kadm.TopicDetails, error) {
			if name == "source" {
				return kadm.TopicDetails{name: {Topic: name, Err: kerr.UnknownTopicOrPartition}}, nil
			}
			return kadm.TopicDetails{name: namedLayout(name, kadm.TopicID{7})}, nil
		}
		closed := false
		f.onClose("reader", func() error { closed = true; return nil })
		err := f.reserve()
		require.ErrorContains(t, err, "topic=destination")
		require.ErrorContains(t, err, "collision")
		require.NoError(t, f.shutdown(time.Second, time.Second))
		require.True(t, closed)
		require.Equal(t, []string{"list source", "list destination", "close"}, s.events)
	})
	t.Run("collision leaves only the other name armed", func(t *testing.T) {
		f, s := stubFixture(t, "source", "destination")
		require.NoError(t, f.reserve())
		source, dest := f.topics[0], f.topics[1]
		source.owned = true
		s.onCreate = func(ctx context.Context, name string) {
			require.Equal(t, dest.name, name)
			require.True(t, dest.owned)
			require.Positive(t, s.timeout)
			require.LessOrEqual(t, s.timeout, int32(8000))
			deadline, ok := ctx.Deadline()
			require.True(t, ok)
			require.LessOrEqual(t, time.Until(deadline), 8*time.Second)
		}
		s.createErr = kerr.TopicAlreadyExists
		require.ErrorIs(t, dest.createInitial(3, 3), s.createErr)
		require.False(t, dest.owned)
		require.True(t, source.owned)
		require.NoError(t, f.shutdown(time.Second, time.Second))
		require.Equal(t, []string{"list source", "list destination", "create destination", "delete source", "list source", "close"}, s.events)
	})
	t.Run("ambiguous second create before launch", func(t *testing.T) {
		f, s := stubFixture(t, "source", "destination")
		require.NoError(t, f.reserve())
		s.createRequestErr = context.DeadlineExceeded
		require.ErrorIs(t, f.topics[1].createInitial(3, 3), s.createRequestErr)
		require.False(t, f.topics[0].owned)
		require.True(t, f.topics[1].owned)
		require.NoError(t, f.shutdown(time.Second, time.Second))
		require.Equal(t, []string{"list source", "list destination", "create destination", "delete destination", "list destination", "close"}, s.events)
	})
	t.Run("request error cannot disarm ownership", func(t *testing.T) {
		f, s := stubFixture(t)
		s.createRequestErr = kerr.TopicAlreadyExists
		require.ErrorIs(t, f.topics[0].createInitial(1, 1), s.createRequestErr)
		require.True(t, f.topics[0].owned)
		require.NoError(t, f.shutdown(time.Second, time.Second))
		require.Equal(t, []string{"create test", "delete test", "list test", "close"}, s.events)
	})
	t.Run("only definite named mutation results", func(t *testing.T) {
		require.ErrorContains(t, mutationResult("a", "b", kerr.TopicAlreadyExists, kerr.TopicAlreadyExists), "malformed")
		require.ErrorContains(t, mutationResult("a", "", nil, nil), "malformed")
		require.ErrorIs(t, mutationResult("a", "a", kerr.InvalidRequest, nil), kerr.InvalidRequest)
		require.ErrorIs(t, mutationResult("a", "a", kerr.TopicAlreadyExists, context.DeadlineExceeded), context.DeadlineExceeded)
	})
	for _, tc := range []struct {
		name      string
		competing bool
	}{
		{"retry during deletion", false},
		{"do not retry competing creation", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f, s := stubFixture(t, "source", "destination")
			topic := f.topics[1]
			topic.owned = true
			topic.last = namedLayout(topic.name, kadm.TopicID{1})
			p := topic.phase("recreation", time.Second)
			defer p.cancel()
			require.NoError(t, p.delete(false))
			s.createErr = kerr.TopicAlreadyExists
			s.list = func(_ context.Context, name string) (kadm.TopicDetails, error) {
				s.createErr = nil
				if tc.competing {
					return kadm.TopicDetails{name: namedLayout(name, kadm.TopicID{2})}, nil
				}
				return kadm.TopicDetails{name: topic.last}, nil
			}
			err := p.createFourPartitions()
			want := []string{"delete destination", "create destination", "list destination"}
			if tc.competing {
				require.ErrorIs(t, err, kerr.TopicAlreadyExists)
			} else {
				require.NoError(t, err)
				want = append(want, "create destination")
			}
			require.True(t, topic.owned)
			s.list = nil
			require.NoError(t, f.shutdown(time.Second, time.Second))
			require.Equal(t, append(want, "delete destination", "list destination", "close"), s.events)
		})
	}
	t.Run("join launches and auxiliary clients before either delete", func(t *testing.T) {
		f, s := stubFixture(t, "source", "destination")
		for _, topic := range f.topics {
			topic.owned = true
		}
		workerErr, closeErr := errors.New("send failed"), errors.New("reader failed")
		readerClosed := make(chan struct{})
		f.onClose("reader", func() error {
			close(readerClosed)
			return closeErr
		})
		var senderClosed bool
		f.onClose("sender", func() error { senderClosed = true; return nil })
		relay := f.run("relay", func() error {
			<-f.work.Done()
			<-readerClosed
			return workerErr
		})
		var managerReturned, launchJoined bool
		f.start("manager", func() { <-f.work.Done(); managerReturned = true }, func() {
			launchJoined = managerReturned
		})
		s.onDelete = func(context.Context, string) {
			require.True(t, launchJoined)
			require.True(t, senderClosed)
			select {
			case <-relay.done:
			default:
				require.FailNow(t, "delete before relay returned")
			}
		}
		err := f.shutdown(time.Second, time.Second)
		require.ErrorIs(t, err, workerErr)
		require.ErrorIs(t, err, closeErr)
		require.Equal(t, []string{"delete source", "list source", "delete destination", "list destination", "close"}, s.events)
	})
	t.Run("unjoined writer protects both names", func(t *testing.T) {
		t.Parallel()
		f, s := stubFixture(t, "source", "destination")
		for _, topic := range f.topics {
			topic.owned = true
		}
		block := make(chan struct{})
		relay := f.run("relay", func() error { <-block; return nil })
		f.start("manager", func() { <-f.work.Done() }, nil)
		err := f.shutdown(100*time.Millisecond, time.Second)
		close(block)
		await(t, relay.done)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		for _, name := range []string{"source", "destination", "relay"} {
			require.ErrorContains(t, err, name)
		}
		require.Equal(t, []string{"close"}, s.events)
	})
	for _, tc := range []struct {
		name    string
		failure error
	}{
		{"first cleanup fails", kerr.TopicAuthorizationFailed},
		{"first cleanup times out", context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f, s := stubFixture(t, "source", "destination")
			for _, topic := range f.topics {
				topic.owned = true
			}
			f.cancel()
			var first context.Context
			s.onDelete = func(ctx context.Context, name string) {
				require.NoError(t, ctx.Err())
				require.Positive(t, s.timeout)
				if name == "source" {
					first = ctx
					require.LessOrEqual(t, s.timeout, int32(250))
					if tc.failure == context.DeadlineExceeded {
						<-ctx.Done()
						s.deleteErr = ctx.Err()
					} else {
						s.deleteErr = tc.failure
					}
					return
				}
				require.Error(t, first.Err())
				s.deleteErr = nil
			}
			var confirmed []string
			f.logf = func(_ string, args ...any) { confirmed = append(confirmed, args[0].(string)) }
			err := f.shutdown(time.Second, 500*time.Millisecond)
			require.ErrorIs(t, err, tc.failure)
			require.ErrorContains(t, err, "topic=source")
			require.Equal(t, []string{"destination"}, confirmed)
			require.Equal(t, []string{"delete source", "delete destination", "list destination", "close"}, s.events)
		})
	}
}

func testServiceEvents(t *testing.T) {
	f, _ := stubFixture(t)
	tm := &TopicManager{wake: make(chan struct{}, 1)}
	k := &KMon{rootCtx: f.work, topicManager: tm, beforeMonitorLaunch: f.events.install}
	t.Cleanup(func() {
		f.cancel()
		runPromptly(t, k.monitorWG.Wait)
	})
	// Merely recording an observation must never signal the manager.
	f.events.record(staleIncident{topic: "test", err: kerr.UnknownTopicID})
	require.Empty(t, tm.wake)
	require.Nil(t, k.currentMonitor())
	for n, id := range []string{"A", "B"} {
		client := newProbeClient()
		client.fetches <- kgo.Fetches{namedFetch("test", kgo.FetchPartition{Partition: 2, Err: kerr.UnknownTopicID})}
		poll := time.Now().Add(-time.Second)
		k.newMonitor = func(_ *config.KMonConfig, partitions int) (*Monitor, error) {
			m := NewMonitorWithClients(client, "test", client, id, partitions, time.Hour, time.Minute, false)
			m.clock.warmupTimer = func(time.Duration) *time.Timer { return time.NewTimer(0) }
			m.clock.now = func() time.Time { return poll }
			return m, nil
		}
		tm.reconcileMu.Lock()
		k.doneReconcilingCallback(3)
		m := k.currentMonitor()
		// The very first poll can report an incident while the guard is held.
		await(t, tm.wake)
		tm.reconcileMu.Unlock()
		h := f.events.snapshot()
		require.Len(t, h.installations, n+1)
		require.Same(t, m, h.installations[n].monitor)
		require.Equal(t, id, h.installations[n].uuid)
		require.Len(t, h.incidents, n+2)
		require.Equal(t, staleIncident{id, "test", 2, kerr.UnknownTopicID, poll}, h.incidents[n+1])
		require.Same(t, m, k.currentMonitor())
		k.changeDetectedCallback()
	}
}

func stubService(t *testing.T, mirror bool) (*integrationFixture, *fixtureStub, *KMon, serviceObservation) {
	t.Helper()
	f, s := stubFixture(t)
	client := &MockKgoClient{}
	m := NewMonitorWithClients(client, "test", client, "A", 3, time.Second, time.Minute, mirror)
	var target serviceTarget
	if mirror {
		f.addTopic("destination")
		target.destination = f.topics[1]
		m.consumerTopic = target.destination.name
	}
	s.list = func(_ context.Context, name string) (kadm.TopicDetails, error) {
		td := namedLayout(name, kadm.TopicID{1})
		if name == "destination" {
			td.ID = kadm.TopicID{2}
			for i, part := range td.Partitions {
				part.Replicas = []int32{1, 2, 3}
				td.Partitions[i] = part
			}
		}
		return kadm.TopicDetails{name: td}, nil
	}
	k := &KMon{}
	f.events.install(m)
	k.monitor.Store(m)
	p := f.topics[0].phase("startup", time.Second)
	defer p.cancel()
	start, err := p.waitService(k.currentMonitor, target)
	require.NoError(t, err)
	return f, s, k, start
}

func testFaultTiming(t *testing.T) {
	f, _, k, start := stubService(t, false)
	topic := f.topics[0]
	now := time.Now()
	incident := staleIncident{"A", "test", 2, fmt.Errorf("fetch: %w", kerr.UnknownTopicID), now.Add(-10 * time.Second)}
	f.events.record(incident)
	fault, err := topic.beginFault(k, start)
	require.NoError(t, err)
	require.Equal(t, 1, fault.position)
	fault.initiated = now.Add(-12 * time.Second)
	for _, other := range []staleIncident{
		{"A", "test", 2, kerr.UnknownTopicID, fault.initiated.Add(-time.Nanosecond)},
		{"B", "test", 2, kerr.UnknownTopicID, incident.observedAt},
		{"A", "other", 2, kerr.UnknownTopicID, incident.observedAt},
		{"A", "test", 2, kerr.UnknownTopicOrPartition, incident.observedAt},
		{"A", "test", 2, kerr.RequestTimedOut, incident.observedAt},
	} {
		f.events.record(other)
		_, found := fault.firstIncident()
		require.False(t, found)
	}
	// Guarded setup finished eight seconds after the first relevant poll.
	incident.observedAt = now.Add(-8 * time.Second)
	later := incident
	later.observedAt = now.Add(-time.Second)
	f.events.record(later)
	f.events.record(incident)
	p, err := fault.waitRecovery()
	require.NoError(t, err)
	defer p.cancel()
	require.Equal(t, incident.observedAt, p.started)
	deadline, ok := p.ctx.Deadline()
	require.True(t, ok)
	require.Equal(t, incident.observedAt.Add(15*time.Second), deadline)

	f.work, f.cancel = context.WithTimeout(f.work, time.Second)
	t.Cleanup(f.cancel)
	capped, err := fault.waitRecovery()
	require.NoError(t, err)
	defer capped.cancel()
	workEnd, _ := f.work.Deadline()
	cappedEnd, _ := capped.ctx.Deadline()
	require.Equal(t, workEnd, cappedEnd)

	missing, err := topic.beginFault(k, start)
	require.NoError(t, err)
	missing.initiated = now.Add(-17 * time.Second)
	// A first poll after the evidence deadline cannot start a new budget.
	f.events.record(later)
	_, err = missing.waitRecovery()
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorContains(t, err, "phase=first stale ID")
	require.ErrorContains(t, err, "UNKNOWN_TOPIC_ID on test")
	incident.observedAt = now.Add(-16 * time.Second)
	f.events.record(incident)
	_, err = missing.waitRecovery()
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorContains(t, err, "phase=stale ID recovery")
	require.ErrorContains(t, err, "t0="+incident.observedAt.String())

	k.monitor.Store(nil)
	_, err = topic.beginFault(k, start)
	require.ErrorContains(t, err, "before fault")
}

func testMirrorAbsence(t *testing.T) {
	f, s, k, start := stubService(t, true)
	p := f.topics[0].phase("confirm destination absence", time.Second)
	defer p.cancel()
	target := serviceTarget{
		id: start.id, unchanged: &start, installations: start.installations,
		destination: start.destination, destinationID: start.destinationID, destinationAbsent: true,
	}
	_, ready, err := p.observeService(p.ctx, k.currentMonitor, target)
	require.NoError(t, err)
	require.False(t, ready, "the deleted ID is still visible")

	original := s.list
	dest := kadm.TopicDetail{Topic: start.destination.name, Err: kerr.UnknownTopicOrPartition}
	s.list = func(ctx context.Context, name string) (kadm.TopicDetails, error) {
		if name == dest.Topic {
			return kadm.TopicDetails{name: dest}, nil
		}
		return original(ctx, name)
	}
	_, ready, err = p.observeService(p.ctx, k.currentMonitor, target)
	require.NoError(t, err)
	require.True(t, ready)

	dest = namedLayout(dest.Topic, kadm.TopicID{3})
	_, err = p.waitService(k.currentMonitor, target)
	require.ErrorContains(t, err, "competing destination")
}

func stubRelay(t *testing.T, f *integrationFixture, next int64) (*mirrorRelay, *probeClient) {
	t.Helper()
	c := newProbeClient()
	c.mode[2] = holdCallback
	r := f.startRelay(c, "source", "destination", "A", next)
	t.Cleanup(func() {
		f.cancel()
		await(t, r.worker.done)
	})
	await(t, c.polling)
	return r, c
}

func relayBatch(offset int64) kgo.Fetches {
	return kgo.Fetches{namedFetch("source", kgo.FetchPartition{Partition: 1, Records: []*kgo.Record{
		{Topic: "source", Partition: 1, Offset: offset, Key: []byte("A"), Value: []byte("123")},
		{Topic: "source", Partition: 1, Offset: offset + 1, Key: []byte("A"), Value: []byte("456")},
	}})}
}

func testRelayContinuation(t *testing.T) {
	f, _ := stubFixture(t, "source", "destination")
	checkOffset := func(next int64, want kgo.Offset) {
		client, err := newRelayClient([]string{"broker:9092"}, "source", next)
		require.NoError(t, err)
		defer client.Close()
		require.Equal(t, map[string]map[int32]kgo.Offset{"source": {1: want}}, client.OptValue(kgo.ConsumePartitions))
	}
	checkOffset(0, kgo.NewOffset().AtStart())
	first, c := stubRelay(t, f, 0)
	c.sendFetches(t, relayBatch(7))
	write := await(t, c.probes)
	require.Equal(t, "destination", write.record.Topic)
	require.Equal(t, int32(2), write.record.Partition)
	require.Equal(t, []byte("A"), write.record.Key)
	require.Equal(t, []byte("123"), write.record.Value)
	first.stop()
	require.NoError(t, write.ctx.Err())
	write.record.Offset = 30 // The restart position comes from the source.
	write.complete(&write.record, nil)
	require.NoError(t, first.stopAndJoin(f.work))
	require.Equal(t, 1, first.copies)
	require.Equal(t, int64(8), first.next)
	c.requireClosed(t, [3]int{0, 0, 1})

	checkOffset(first.next, kgo.NewOffset().At(8))
	second, fresh := stubRelay(t, f, first.next)
	batch := relayBatch(first.next)
	batch.Records()[0].Key = []byte("foreign")
	fresh.sendFetches(t, batch)
	write = await(t, fresh.probes)
	require.Equal(t, []byte("456"), write.record.Value)
	write.complete(&write.record, nil)
	await(t, fresh.polling)
	require.NoError(t, second.stopAndJoin(f.work))
	require.Equal(t, 1, second.copies)
	require.Equal(t, int64(10), second.next)
	fresh.requireClosed(t, [3]int{0, 0, 1})
}

func testRelayFailures(t *testing.T) {
	for _, failure := range []string{"poll", "delivery", "wrong partition", "nil acknowledgement", "unconfirmed"} {
		t.Run(failure, func(t *testing.T) {
			f, _ := stubFixture(t, "source", "destination")
			r, c := stubRelay(t, f, 9)
			batch := relayBatch(9)
			if failure == "poll" {
				batch[0].Topics[0].Partitions[0].Err = kerr.NotLeaderForPartition
			}
			c.sendFetches(t, batch)
			var calls [3]int
			if failure != "poll" {
				calls[2] = 1
				write := await(t, c.probes)
				switch failure {
				case "delivery":
					write.complete(&write.record, kerr.RequestTimedOut)
				case "nil acknowledgement":
					write.complete(nil, nil)
				case "wrong partition":
					write.record.Partition = 0
					write.complete(&write.record, nil)
				case "unconfirmed":
					f.cancel()
				}
			}
			await(t, r.worker.done)
			switch failure {
			case "poll":
				require.ErrorIs(t, r.worker.err, kerr.NotLeaderForPartition)
			case "delivery":
				require.ErrorIs(t, r.worker.err, kerr.RequestTimedOut)
			case "wrong partition", "nil acknowledgement":
				require.ErrorContains(t, r.worker.err, "unexpected destination acknowledgement")
			case "unconfirmed":
				require.ErrorIs(t, r.worker.err, context.Canceled)
			}
			require.Equal(t, int64(9), r.next)
			require.Zero(t, r.copies)
			c.requireClosed(t, calls)
			require.ErrorIs(t, f.shutdown(time.Second, time.Second), r.worker.err)
		})
	}
}

func testRelayCleanup(t *testing.T) {
	f, s := stubFixture(t, "source", "destination")
	for _, topic := range f.topics {
		topic.owned = true
	}
	r, c := stubRelay(t, f, 0)
	s.onDelete = func(context.Context, string) {
		select {
		case <-r.worker.done:
			c.requireClosed(t, [3]int{})
		default:
			require.FailNow(t, "deletion before relay joined")
		}
	}
	require.NoError(t, f.shutdown(time.Second, time.Second))
	require.Equal(t, []string{"delete source", "list source", "delete destination", "list destination", "close"}, s.events)
}
