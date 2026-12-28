package kmon

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/phuslu/log"
	"github.com/pliu/kmon/pkg/config"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Run the real client, because it is what remembers a refusal.
func TestWriteGrantedAfterStart(t *testing.T) {
	const topic = "late-write"
	for _, mirror := range []bool{false, true} {
		for _, tc := range []struct {
			name    string
			refuse  func(request, node int32) bool // Requests count from one.
			clients int32                          // Including the accepted one. Zero if it varies.
		}{
			{"every broker agrees", func(request, _ int32) bool { return request <= 2 }, 3},
			// Two separate checks would pass here before the client's own request
			// reaches a broker that has not applied the grant yet.
			{"brokers disagree", func(request, _ int32) bool { return request == 1 || request == 4 }, 2},
			{"one broker never learns", func(request, node int32) bool { return request == 1 || node == 0 }, 0},
		} {
			t.Run(fmt.Sprintf("%s/mirror=%t", tc.name, mirror), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				t.Cleanup(cancel)
				cluster, err := kfake.NewCluster(kfake.NumBrokers(3), kfake.SeedTopics(1, topic))
				require.NoError(t, err)
				t.Cleanup(cluster.Close)
				var asked atomic.Int32
				cluster.ControlKey(int16(kmsg.InitProducerID), func(req kmsg.Request) (kmsg.Response, error, bool) {
					cluster.KeepControl()
					resp := req.ResponseKind().(*kmsg.InitProducerIDResponse)
					resp.ErrorCode = kerr.ClusterAuthorizationFailed.Code
					return resp, nil, tc.refuse(asked.Add(1), cluster.CurrentNode())
				})

				kafka := &config.KafkaConfig{SeedBrokers: cluster.ListenAddrs()}
				cfg := &config.KMonConfig{ProducerKafkaConfig: kafka, ProducerMonitoringTopic: topic}
				if mirror {
					cfg.ConsumerKafkaConfig, cfg.ConsumerMonitoringTopic = kafka, topic
				}
				m, err := NewMonitorFromConfig(cfg, 1)
				require.NoError(t, err)
				var output bytes.Buffer
				m.producerAccess.logger = &log.Logger{Writer: log.IOWriter{Writer: &output}}
				var elapsed atomic.Int64
				m.producerAccess.now = func() time.Time { return time.Unix(0, elapsed.Load()) }
				consumer, first := m.consumerClient, m.producerClient
				causes := gatherFailureCauses(t)
				before := readProduceCounts(t)
				work, stop := startSecureConsumer(t, m)
				probe := func(n int) {
					t.Helper()
					for range n {
						m.publishProbe(work, 0)
						repeatUntil(t, ctx, func() bool {
							m.mu.Lock()
							defer m.mu.Unlock()
							return len(m.publishers[0].pending) == 0
						}, func() {})
					}
				}

				rounds := 0
				for readProduceCounts(t).success[0] == before.success[0] {
					require.Less(t, rounds, 10, "a refusal must not be permanent")
					rounds++
					start := asked.Load()
					probe(5)
					require.Equal(t, start+1, asked.Load(), "refused probes must not each ask again")
					elapsed.Add(int64(producerAccessDelay))
				}
				require.Greater(t, rounds, 1)
				if tc.clients != 0 {
					require.EqualValues(t, tc.clients, rounds)
				}
				requests := asked.Load()
				repeatUntil(t, ctx, func() bool { return m.e2eStats[0].Len() > 0 }, func() { m.publishProbe(work, 0) })
				require.Equal(t, requests, asked.Load(), "nothing asks once probes flow")
				stop()
				causes.check(t, m, failureSnapshot{0: {callbackErrors: 5 * (rounds - 1)}})
				require.Same(t, consumer, m.consumerClient)
				require.Same(t, first, m.producerClient)
				require.NotSame(t, first, m.producerAccess.client)
				require.Equal(t, 1, strings.Count(output.String(), "Kafka refused a producer ID"), output.String())
				require.Equal(t, 1, strings.Count(output.String(), "Kafka granted a producer ID"), output.String())
				require.Contains(t, output.String(), "CLUSTER_AUTHORIZATION_FAILED")
				require.Contains(t, output.String(), m.instanceUUID)
			})
		}
	}
}

type scriptedProducer struct {
	*probeClient
	load func(context.Context) error
}

func (p *scriptedProducer) ProducerID(ctx context.Context) (int64, int16, error) {
	return 0, 0, p.load(ctx)
}

// requireReleased waits until the partition holds no reservation.
func requireReleased(t *testing.T, m *Monitor, partition int) {
	t.Helper()
	require.Eventually(t, func() bool {
		m.mu.Lock()
		defer m.mu.Unlock()
		return len(m.publishers[partition].pending) == 0
	}, 2*time.Second, time.Millisecond, "partition %d still holds a reservation", partition)
}

func TestProducerAccess(t *testing.T) {
	// The client returns a refusal bare and wraps every error it retries.
	refused := error(kerr.ClusterAuthorizationFailed)
	retried := fmt.Errorf("load failed: %w", kerr.SaslAuthenticationFailed)
	for _, consuming := range []bool{true, false} {
		t.Run(fmt.Sprintf("replacement/consuming=%t", consuming), func(t *testing.T) {
			var now time.Time
			var reply error
			var created []*scriptedProducer
			loads := 0
			create := func() (idempotentClient, error) {
				client := &scriptedProducer{newProbeClient(), func(context.Context) error {
					loads++
					return reply
				}}
				created = append(created, client)
				return client, nil
			}
			first, err := create()
			require.NoError(t, err)
			a := &producerAccess{
				client:    first,
				newClient: create,
				now:       func() time.Time { return now },
				logger:    &log.Logger{Writer: log.IOWriter{Writer: new(bytes.Buffer)}},
			}
			if consuming {
				a.consuming = first
			}
			// want counts the clients created so far. Zero expects the refusal.
			step := func(result error, want int) {
				t.Helper()
				reply = result
				client, err := a.producer(context.Background())
				if want == 0 {
					require.Same(t, kerr.ClusterAuthorizationFailed, err)
					require.Nil(t, client)
					return
				}
				require.NoError(t, err)
				require.Same(t, created[want-1], client)
				require.Len(t, created, want)
			}

			step(retried, 1) // Not a refusal, so the client gets the probe.
			step(retried, 1)
			step(refused, 0) // It was refused while handling them.
			require.Equal(t, 3, loads)
			now = now.Add(producerAccessDelay - 1)
			step(nil, 0)
			require.Equal(t, 3, loads, "asked before the delay was over")
			now = now.Add(1)

			step(refused, 0)
			require.Len(t, created, 2)
			now = now.Add(producerAccessDelay)
			a.newClient = func() (idempotentClient, error) { return nil, errors.New("no client") }
			step(nil, 0)
			require.Len(t, created, 2)
			now = now.Add(producerAccessDelay)
			a.newClient = create
			step(retried, 3)
			step(nil, 3)
			loads = 0
			step(refused, 3)
			require.Zero(t, loads, "the accepted client is final")

			// The consumer still needs the first client, and nothing here may
			// close the last one.
			require.Equal(t, consuming, created[0].closes == 0)
			require.Equal(t, 1, created[1].closes)
			require.Zero(t, created[2].closes)
		})
	}

	for _, mirror := range []bool{false, true} {
		t.Run(fmt.Sprintf("teardown/mirror=%t", mirror), func(t *testing.T) {
			var replies []error
			load := func(context.Context) error {
				reply := replies[0]
				replies = replies[1:]
				return reply
			}
			first, second := &scriptedProducer{newProbeClient(), load}, &scriptedProducer{newProbeClient(), load}
			consumer := first.probeClient
			m := NewMonitorWithClients(first, "source", first, "id", 1, time.Second, time.Minute, mirror)
			m.producerAccess = &producerAccess{
				client:    first,
				newClient: func() (idempotentClient, error) { return second, nil },
				now:       func() time.Time { return time.Time{} },
				logger:    &log.Logger{Writer: log.IOWriter{Writer: new(bytes.Buffer)}},
			}
			if mirror {
				consumer = newProbeClient()
				m.consumerClient = consumer
			} else {
				m.producerAccess.consuming = first
			}
			ctx, stop := startTestPublisher(t, m)
			replies = []error{refused, nil}
			m.publishProbe(ctx, 0)
			requireReleased(t, m, 0)
			m.producerAccess.now = func() time.Time { return time.Time{}.Add(producerAccessDelay) }
			m.publishProbe(ctx, 0)
			second.takeProbes(t, 1)
			stop()
			first.requireClosed(t, [3]int{})
			second.requireClosed(t, [3]int{1})
			require.Equal(t, 1, consumer.closes)
		})
	}

	// A probe can be due before its context is cancelled.
	t.Run("due", func(t *testing.T) {
		loads := 0
		client := &scriptedProducer{newProbeClient(), func(context.Context) error {
			loads++
			return nil
		}}
		ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
		defer cancel()
		deadline, _ := ctx.Deadline()
		now := deadline
		a := &producerAccess{
			client:    client,
			newClient: func() (idempotentClient, error) { return nil, errors.New("replaced for an expired probe") },
			now:       func() time.Time { return now },
		}
		for _, refusal := range []error{nil, refused} {
			a.refusal = refusal // Due for replacement.
			got, err := a.producer(ctx)
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.Nil(t, got)
		}
		require.Zero(t, loads)
		require.Zero(t, a.next)

		a.refusal, now = nil, deadline.Add(-1)
		got, err := a.producer(ctx)
		require.NoError(t, err)
		require.Same(t, client, got)
		require.Equal(t, 1, loads)
		now = deadline // The publisher alone decides once a client is accepted.
		got, err = a.producer(ctx)
		require.NoError(t, err)
		require.Same(t, client, got)
	})

	// An unresponsive broker must not hold a worker past its probe, or delay
	// shutdown. Nothing reaches the client either.
	t.Run("cancelled", func(t *testing.T) {
		requests := make(chan struct{}, 3)
		client := &scriptedProducer{newProbeClient(), func(ctx context.Context) error {
			requests <- struct{}{}
			<-ctx.Done()
			return ctx.Err()
		}}
		m := newMonitorWithClients(client, "source", client, "id", 3, time.Second, time.Minute, false, 5)
		clock := useManualClock(m)
		m.producerAccess = &producerAccess{client: client, consuming: client, now: m.clock.now}
		causes := gatherFailureCauses(t)
		ctx, stop := startTestPublisher(t, m)
		m.publishProbeBatch(ctx)
		await(t, requests)
		clock.advance(t, probeDeliveryBudget)
		for p := range 3 {
			requireReleased(t, m, p)
		}
		want := failureSnapshot{0: {expirations: 1}, 1: {expirations: 1}, 2: {expirations: 1}}
		causes.check(t, m, want)
		require.Empty(t, requests, "an expired probe asked Kafka")

		m.publishProbeBatch(ctx)
		await(t, requests)
		stop()
		causes.check(t, m, want)
		client.requireClosed(t, [3]int{})
	})
}
