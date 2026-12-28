package kmon

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/pliu/kmon/pkg/config"
	"github.com/pliu/kmon/pkg/set"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Signal when the delay actually selects on cancellation.
type delayContext struct {
	context.Context
	entered chan struct{}
	once    sync.Once
}

func (ctx *delayContext) Done() <-chan struct{} {
	ctx.once.Do(func() { close(ctx.entered) })
	return ctx.Context.Done()
}

func TestLegacyDeleteRetries(t *testing.T) {
	tm, err := NewTopicManagerFromConfig(&config.KMonConfig{
		ProducerKafkaConfig:     &config.KafkaConfig{SeedBrokers: []string{"127.0.0.1:19092"}},
		ProducerMonitoringTopic: identityTopic,
	})
	require.NoError(t, err)
	t.Cleanup(tm.admin.Close)
	admin := tm.admin.(kafkaTopicAdmin)
	legacy, err := kgo.NewClient(admin.legacyDeleteOpts...)
	require.NoError(t, err)
	t.Cleanup(legacy.Close)
	require.Zero(t, legacy.OptValue(kgo.RequestRetries))
	require.Positive(t, admin.Requestor.(*kgo.Client).OptValue(kgo.RequestRetries))
}

func TestTopicManagerCancellation(t *testing.T) {
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()

	t.Run("before metadata or lock", func(t *testing.T) {
		tm := &TopicManager{}
		tm.reconcileMu.Lock()
		defer tm.reconcileMu.Unlock()
		for _, wait := range []func(context.Context) error{
			tm.maybeReconcileTopic,
			func(ctx context.Context) error {
				_, err := tm.getTopicNumPartitions(ctx)
				return err
			},
		} {
			result := make(chan error, 1)
			go func() { result <- wait(cancelled) }()
			require.ErrorIs(t, await(t, result), context.Canceled)
		}
	})

	t.Run("cancelled start closes admin and failed pass unlocks", func(t *testing.T) {
		tm, err := NewTopicManagerFromConfig(&config.KMonConfig{
			ProducerKafkaConfig:     &config.KafkaConfig{SeedBrokers: []string{"127.0.0.1:19092"}},
			ProducerMonitoringTopic: "cancelled",
		})
		require.NoError(t, err)
		runPromptly(t, func() { tm.Start(cancelled) })
		client := tm.admin.(kafkaTopicAdmin).Requestor.(*kgo.Client)
		require.ErrorIs(t, client.Context().Err(), context.Canceled)

		// A closed client fails the first request after acquiring the lock.
		result := make(chan error, 1)
		go func() { result <- tm.maybeReconcileTopic(context.Background()) }()
		require.Error(t, await(t, result))
		require.True(t, tm.reconcileMu.TryLock())
		tm.reconcileMu.Unlock()
	})

	t.Run("during retry", func(t *testing.T) {
		parent, cancel := context.WithCancel(context.Background())
		defer cancel()
		ctx := &delayContext{Context: parent, entered: make(chan struct{})}
		result := make(chan error, 1)
		go func() { result <- waitForDelay(ctx, time.Hour) }()
		await(t, ctx.entered)
		cancel()
		require.ErrorIs(t, await(t, result), context.Canceled)
	})
}

func TestPartitionAssignment(t *testing.T) {
	want := []kmsg.CreateTopicsRequestTopicReplicaAssignment{
		{Partition: 0, Replicas: []int32{2}},
		{Partition: 1, Replicas: []int32{7}},
		{Partition: 2, Replicas: []int32{11}},
	}
	var first []kmsg.CreateTopicsRequestTopicReplicaAssignment
	for _, order := range [][]int32{
		{11, 2, 7}, {11, 7, 2}, {2, 11, 7},
		{2, 7, 11}, {7, 11, 2}, {7, 2, 11},
	} {
		t.Run(fmt.Sprint(order), func(t *testing.T) {
			s := newTopicScript()
			brokers := set.NewSet[int32]()
			for _, id := range order {
				brokers.Add(id)
			}
			require.Equal(t, want, s.tm.generatePartitionAssignment(brokers))
			require.ElementsMatch(t, order, brokers.Items())

			for range 2 {
				require.NoError(t, s.tm.createTopic(context.Background(), brokers))
				require.ElementsMatch(t, order, brokers.Items())
			}
			require.Len(t, s.requests, 2)
			for _, req := range s.requests {
				requireManagedCreate(t, req, 2, 7, 11)
				got := req.(*kmsg.CreateTopicsRequest).Topics[0].ReplicaAssignment
				if first == nil {
					require.Equal(t, want, got)
					first = got
				} else {
					require.Equal(t, first, got)
				}
			}
		})
	}

	t.Run("empty set", func(t *testing.T) {
		tm := newTopicScript().tm
		require.Equal(t, []kmsg.CreateTopicsRequestTopicReplicaAssignment{}, tm.generatePartitionAssignment(set.NewSet[int32]()))
	})

	t.Run("broker zero", func(t *testing.T) {
		tm := newTopicScript().tm
		brokers := set.NewSet[int32]()
		brokers.Add(0)
		require.Equal(t, []kmsg.CreateTopicsRequestTopicReplicaAssignment{
			{Partition: 0, Replicas: []int32{0}},
		}, tm.generatePartitionAssignment(brokers))
	})
}

func TestTopicManagerCreateResponse(t *testing.T) {
	response := func(code int16, detail *string) *kmsg.CreateTopicsResponse {
		return &kmsg.CreateTopicsResponse{Topics: []kmsg.CreateTopicsResponseTopic{
			{Topic: identityTopic, TopicID: kadm.TopicID{2}, ErrorCode: code, ErrorMessage: detail},
		}}
	}
	transportErr := errors.New("request failed")
	detail := "rejected for private-user"
	for _, tc := range []struct {
		name       string
		resp       *kmsg.CreateTopicsResponse
		requestErr error
		wantErr    error
		wantText   string
	}{
		{name: "created", resp: response(0, nil)},
		{name: "created with detail", resp: response(0, &detail)},
		{name: "already exists", resp: response(kerr.TopicAlreadyExists.Code, nil)},
		{name: "already exists with detail", resp: response(kerr.TopicAlreadyExists.Code, &detail)},
		{name: "request failed", resp: response(0, nil), requestErr: transportErr, wantErr: transportErr},
		{name: "missing response", wantText: "missing"},
		{name: "no topics", resp: &kmsg.CreateTopicsResponse{}, wantText: "response: 0"},
		{name: "multiple topics", resp: &kmsg.CreateTopicsResponse{Topics: make([]kmsg.CreateTopicsResponseTopic, 2)}, wantText: "response: 2"},
		{name: "with detail", resp: response(kerr.InvalidReplicaAssignment.Code, &detail), wantErr: kerr.InvalidReplicaAssignment, wantText: "(code 39): INVALID_REPLICA_ASSIGNMENT"},
		{name: "without detail", resp: response(kerr.InvalidTopicException.Code, nil), wantErr: kerr.InvalidTopicException},
		{name: "unknown code", resp: response(12345, nil), wantText: "12345"},
		{name: "unknown code with detail", resp: response(12345, &detail), wantText: "12345"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			old := set.NewSet[int32]()
			brokers := set.NewSet[int32]()
			brokers.Add(1)
			tm := &TopicManager{topicName: identityTopic, previousBrokerSet: old}
			prior := kadm.TopicID{1}
			tm.ids.rememberCandidate(prior)
			err := tm.handleCreateResponse(tc.resp, tc.requestErr, brokers)
			if tc.wantErr == nil && tc.wantText == "" {
				require.NoError(t, err)
				require.Same(t, brokers, tm.previousBrokerSet)
				require.True(t, tm.ids.unexpectedZero(kadm.TopicID{}))
				require.Equal(t, tc.resp.Topics[0].ErrorCode == 0, tm.ids.isRetired(prior))
				return
			}
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
			}
			if tc.wantText != "" {
				require.ErrorContains(t, err, tc.wantText)
			}
			require.NotContains(t, err.Error(), detail)
			require.Same(t, old, tm.previousBrokerSet)
			require.False(t, tm.ids.unexpectedZero(kadm.TopicID{}))
			require.False(t, tm.ids.isRetired(prior))
		})
	}
}

func TestCreateRejectionRedaction(t *testing.T) {
	const sentinel = "private-user"
	s := newTopicScript()
	check := trackReconciliation(t, s.tm)
	s.see(namedRead(kadm.TopicDetail{Topic: identityTopic, Err: kerr.UnknownTopicOrPartition}), 5)
	s.reply = func(kmsg.Request) (kmsg.Response, error) {
		resp := createReply(kerr.TopicAuthorizationFailed.Code)
		detail := "principal User:" + sentinel + " may not create topics"
		resp.Topics[0].ErrorMessage = &detail
		return resp, nil
	}

	err := s.pass(t, context.Background())
	require.ErrorIs(t, err, kerr.TopicAuthorizationFailed)
	require.ErrorContains(t, err, identityTopic)
	require.ErrorContains(t, err, "(code 29): TOPIC_AUTHORIZATION_FAILED")
	require.NotContains(t, err.Error(), sentinel)
	require.Equal(t, []string{"withdraw", "create"}, s.events)
	check(0, 1, 0)
}

func TestAuthenticationErrorRedaction(t *testing.T) {
	const sentinel = "private-user"
	ctx := context.Background()
	expired, stop := context.WithDeadline(ctx, time.Time{})
	defer stop()
	for _, pass := range []struct {
		name   string
		ctxErr error
	}{
		{name: "in time"},
		{name: "timed out", ctxErr: expired.Err()},
	} {
		t.Run(pass.name, func(t *testing.T) {
			for _, want := range []*kerr.Error{
				kerr.SaslAuthenticationFailed, kerr.UnsupportedSaslMechanism, kerr.IllegalSaslState,
			} {
				// franz-go appends the broker's message in this form.
				reply := fmt.Errorf("%w: rejected %s", want, sentinel)
				for _, tc := range []struct {
					name string
					err  error
				}{
					{"direct", reply},
					{"wrapped", fmt.Errorf("list brokers for %s: %w", sentinel, fmt.Errorf("unable to dial: %w", reply))},
					{"joined", errors.Join(errors.New(sentinel), reply)},
				} {
					t.Run(want.Message+" "+tc.name, func(t *testing.T) {
						tm := newTopicScript().tm
						check := trackReconciliation(t, tm)
						err := tm.finishReconciliation(ctx, tc.err, pass.ctxErr)
						require.ErrorIs(t, err, want)
						require.ErrorContains(t, err, identityTopic)
						require.ErrorContains(t, err, want.Message)
						require.NotContains(t, err.Error(), sentinel)
						require.Equal(t, pass.ctxErr != nil, errors.Is(err, context.DeadlineExceeded))
						check(0, 1, 0)
					})
				}
			}

			// The broker can choose any other code, or even an unknown one. Keep
			// what kmon added in front.
			for _, want := range []*kerr.Error{kerr.UnknownServerError, kerr.TopicAuthorizationFailed, kerr.CoordinatorLoadInProgress} {
				reply := fmt.Errorf("%w: rejected %s", want, sentinel)
				shards := &kadm.ShardErrors{Name: "DescribeConfigs", Errs: []kadm.ShardError{{Err: reply}, {Err: reply}}}
				for prefix, cause := range map[string]error{
					"":                                   reply,
					"cannot correct topic: named read: ": fmt.Errorf("cannot correct topic: %w", fmt.Errorf("named read: %w", reply)),
					"configs: request DescribeConfigs has 2 separate shard errors, first: ": fmt.Errorf("configs: %w", shards),
				} {
					err := newTopicScript().tm.finishReconciliation(ctx, cause, pass.ctxErr)
					text := fmt.Sprintf("reconcile topic %q: %s%s", identityTopic, prefix, want)
					if pass.ctxErr != nil {
						text += ": " + pass.ctxErr.Error()
					}
					require.EqualError(t, err, text)
					require.ErrorIs(t, err, want)
					require.Equal(t, pass.ctxErr != nil, errors.Is(err, context.DeadlineExceeded))
				}
			}

			t.Run("other errors keep their text", func(t *testing.T) {
				cause := fmt.Errorf("dial broker.example:9093: %w", kerr.RequestTimedOut)
				want := fmt.Sprintf("reconcile topic %q: %s", identityTopic, cause)
				if pass.ctxErr != nil {
					want += ": " + pass.ctxErr.Error()
				}
				err := newTopicScript().tm.finishReconciliation(ctx, cause, pass.ctxErr)
				require.EqualError(t, err, want)
				require.ErrorIs(t, err, cause)
				require.ErrorIs(t, err, kerr.RequestTimedOut)
			})
		})
	}
}
