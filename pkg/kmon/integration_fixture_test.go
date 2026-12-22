//go:build integration

package kmon

import (
	"context"
	"errors"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

type fixtureStub struct {
	events               []string
	list                 func(context.Context) (kadm.TopicDetails, error)
	createErr, deleteErr error
	onDelete             func(context.Context)
}

func (s *fixtureStub) BrokerMetadata(context.Context) (kadm.Metadata, error) {
	return kadm.Metadata{Controller: 1, Brokers: kadm.BrokerDetails{{NodeID: 1}, {NodeID: 2}, {NodeID: 3}}}, nil
}

func (s *fixtureStub) ListTopics(ctx context.Context, names ...string) (kadm.TopicDetails, error) {
	s.events = append(s.events, "list "+strings.Join(names, ","))
	if s.list != nil {
		return s.list(ctx)
	}
	return kadm.TopicDetails{"test": {Topic: "test", Err: kerr.UnknownTopicOrPartition}}, nil
}

func (s *fixtureStub) CreateTopic(_ context.Context, _ int32, _ int16, _ map[string]*string, name string) (kadm.CreateTopicResponse, error) {
	s.events = append(s.events, "create "+name)
	return kadm.CreateTopicResponse{}, s.createErr
}

func (s *fixtureStub) DeleteTopic(ctx context.Context, name string) (kadm.DeleteTopicResponse, error) {
	s.events = append(s.events, "delete "+name)
	if s.onDelete != nil {
		s.onDelete(ctx)
	}
	return kadm.DeleteTopicResponse{}, s.deleteErr
}

func (*fixtureStub) SetTimeoutMillis(int32) {}
func (s *fixtureStub) Close()               { s.events = append(s.events, "close") }

func stubFixture(t *testing.T) (*integrationFixture, *fixtureStub) {
	t.Helper()
	s := &fixtureStub{}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	return &integrationFixture{test: t.Name(), topic: "test", work: ctx, cancel: cancel, admin: s}, s
}

func fixtureLayout() kadm.TopicDetail {
	return kadm.TopicDetail{
		Topic: "test", ID: kadm.TopicID{42},
		Partitions: kadm.PartitionDetails{
			0: {Topic: "test", Partition: 0, Leader: 1, Replicas: []int32{1}},
			1: {Topic: "test", Partition: 1, Leader: 2, Replicas: []int32{2}},
			2: {Topic: "test", Partition: 2, Leader: 3, Replicas: []int32{3}},
		},
	}
}

func TestIntegrationFixture(t *testing.T) {
	t.Run("automatic request retries disabled", func(t *testing.T) {
		client, err := newFixtureClient([]string{"broker:9092"})
		require.NoError(t, err)
		t.Cleanup(client.Close)
		require.Equal(t, int64(0), client.OptValue(kgo.RequestRetries))
	})
	t.Run("transient metadata connection errors", func(t *testing.T) {
		f, s := stubFixture(t)
		s.list = func(context.Context) (kadm.TopicDetails, error) {
			if len(s.events) == 1 {
				return nil, os.NewSyscallError("read", syscall.ECONNRESET)
			}
			return kadm.TopicDetails{"test": fixtureLayout()}, nil
		}
		p := f.phase(f.work, "metadata", time.Second)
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
		for _, bad := range []string{"", "  ", ",a:1", "a:1, ", "a:1,,b:2", "a:1,b", ":12", "a:", "a:0", "a:65536", "a:-1", "a:+1", "a:1.0", "a:0x10", "a: 2", "a b:1", "::1:9092", "[bad]:90"} {
			_, err := integrationBrokers(bad, true)
			require.Error(t, err, bad)
		}
	})
	t.Run("unique per invocation", func(t *testing.T) {
		seen := map[string]bool{}
		for _, name := range []string{"service", "normal", "mirror", "missing", "incorrect"} {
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
		require.ErrorIs(t, f.last.Err, kerr.UnknownTopicOrPartition)
		require.False(t, f.owned)
		require.NoError(t, f.shutdown(time.Second))
		require.Equal(t, []string{"list test", "close"}, s.events)
	})
	t.Run("request and partition errors do not prove absence", func(t *testing.T) {
		f, s := stubFixture(t)
		s.list = func(context.Context) (kadm.TopicDetails, error) {
			switch len(s.events) {
			case 1:
				return nil, kerr.UnknownTopicOrPartition
			case 2:
				return kadm.TopicDetails{"test": {Topic: "test", Partitions: kadm.PartitionDetails{
					0: {Topic: "test", Err: kerr.UnknownTopicOrPartition},
				}}}, nil
			default:
				return kadm.TopicDetails{"test": fixtureLayout()}, nil
			}
		}
		require.ErrorContains(t, f.reserve(), "collision")
		require.Len(t, s.events, 3)
	})
	for _, tc := range []struct {
		name  string
		reply kadm.TopicDetails
		err   error
		want  string
	}{
		{"missing response", nil, nil, "malformed"},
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
			s.list = func(context.Context) (kadm.TopicDetails, error) { return tc.reply, tc.err }
			require.ErrorContains(t, f.reserve(), tc.want)
			require.False(t, f.owned)
			require.NoError(t, f.shutdown(time.Second))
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
		f, s := stubFixture(t)
		p := f.phase(f.work, "retry", 5*time.Second)
		defer p.cancel()
		td := fixtureLayout()
		old := td.ID
		var last context.Context
		s.list = func(ctx context.Context) (kadm.TopicDetails, error) {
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
		s.list = func(context.Context) (kadm.TopicDetails, error) {
			f.cancel()
			return kadm.TopicDetails{"test": {Topic: "test", Err: kerr.UnknownTopicOrPartition}}, nil
		}
		require.ErrorIs(t, f.reserve(), context.Canceled)
		require.Len(t, s.events, 1)
	})
	t.Run("last observation survives timeout", func(t *testing.T) {
		f, s := stubFixture(t)
		p := f.phase(f.work, "replacement", 250*time.Millisecond)
		defer p.cancel()
		td := fixtureLayout()
		s.list = func(ctx context.Context) (kadm.TopicDetails, error) {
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
	t.Run("initial create collision", func(t *testing.T) {
		f, s := stubFixture(t)
		s.createErr = kerr.TopicAlreadyExists
		require.ErrorIs(t, f.createInitial(1, 1), s.createErr)
		require.False(t, f.owned)
		require.NoError(t, f.shutdown(time.Second))
		require.Equal(t, []string{"create test", "close"}, s.events)
	})
	t.Run("ambiguous create", func(t *testing.T) {
		f, s := stubFixture(t)
		s.createErr = context.DeadlineExceeded
		s.deleteErr = kerr.UnknownTopicOrPartition
		require.ErrorIs(t, f.createInitial(1, 1), s.createErr)
		require.True(t, f.owned)
		require.NoError(t, f.shutdown(time.Second))
		require.Equal(t, []string{"create test", "delete test", "list test", "close"}, s.events)
	})
	t.Run("intentional delete must succeed", func(t *testing.T) {
		f, s := stubFixture(t)
		f.owned = true
		s.deleteErr = kerr.UnknownTopicOrPartition
		p := f.phase(f.work, "delete", time.Second)
		defer p.cancel()
		require.ErrorIs(t, p.delete(false), kerr.UnknownTopicOrPartition)
		require.Equal(t, []string{"delete test"}, s.events)
	})
	t.Run("cancel join delete confirm close", func(t *testing.T) {
		f, s := stubFixture(t)
		f.owned = true
		f.start("owner", func() { <-f.work.Done() }, func() { s.events = append(s.events, "join") })
		s.onDelete = func(ctx context.Context) {
			require.ErrorIs(t, f.work.Err(), context.Canceled)
			require.NoError(t, ctx.Err())
			_, ok := ctx.Deadline()
			require.True(t, ok)
		}
		require.NoError(t, f.shutdown(time.Second))
		require.Equal(t, []string{"join", "delete test", "list test", "close"}, s.events)
	})
	t.Run("failed join protects topic", func(t *testing.T) {
		f, s := stubFixture(t)
		f.owned = true
		f.stage = "created"
		f.owner = "live manager"
		f.done = make(chan struct{})
		err := f.shutdown(0)
		require.ErrorContains(t, err, "live manager")
		require.ErrorContains(t, err, "created")
		require.Equal(t, []string{"close"}, s.events)
	})
	t.Run("early exit and cleanup error", func(t *testing.T) {
		f, s := stubFixture(t)
		f.owned = true
		s.deleteErr = errors.New("delete failed")
		f.start("monitor", func() {}, nil)
		<-f.done
		err := f.shutdown(time.Second)
		require.ErrorContains(t, err, "monitor returned")
		require.ErrorIs(t, err, s.deleteErr)
		require.Equal(t, []string{"delete test", "close"}, s.events)
	})
}
