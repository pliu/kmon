package kmon

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

type partitionCounters struct{ produced, rejected, consumed, failures int }

type fetchSnapshot struct {
	measurementCounts
	ack, p2b, b2c, e2e [3]int
	outside            map[int]partitionCounters
}

func readFetchSnapshot(t *testing.T, m *Monitor) fetchSnapshot {
	t.Helper()
	s := fetchSnapshot{measurementCounts: readMeasurementCounts(t)}
	windows := 3
	if m.isMirror {
		windows = 1
	}
	require.Len(t, m.producerAckStats, windows)
	require.Len(t, m.p2bStats, windows)
	require.Len(t, m.b2cStats, windows)
	require.Len(t, m.e2eStats, windows)
	for p := range windows {
		s.ack[p] = m.producerAckStats[p].Len()
		s.p2b[p] = m.p2bStats[p].Len()
		s.b2c[p] = m.b2cStats[p].Len()
		s.e2e[p] = m.e2eStats[p].Len()
	}
	s.outside = make(map[int]partitionCounters)
	for _, p := range []int{-1, 7} {
		label := strconv.Itoa(p)
		s.outside[p] = partitionCounters{
			readCounter(t, ProduceMessageCount.WithLabelValues(label)),
			readCounter(t, ProduceMessageFailureCount.WithLabelValues(label)),
			readCounter(t, ConsumeMessageCount.WithLabelValues(label)),
			readCounter(t, ConsumeMessageFailureCount.WithLabelValues(label)),
		}
	}
	return s
}

// Expectations are indexed by exported label, including in mirror mode.
func (before fetchSnapshot) checkFetch(t *testing.T, m *Monitor, consumed [3]int, failures map[int]int) {
	t.Helper()
	after := readFetchSnapshot(t, m)
	before.checkConsumeDeltas(t, after.measurementCounts, consumed, [3]int{failures[0], failures[1], failures[2]})
	require.Equal(t, before.produce, after.produce)
	require.Equal(t, before.ack, after.ack)
	for p, n := range consumed {
		require.Equal(t, n, after.p2b[p]-before.p2b[p], "producer to broker on %d", p)
		require.Equal(t, n, after.b2c[p]-before.b2c[p], "broker to consumer on %d", p)
		require.Equal(t, n, after.e2e[p]-before.e2e[p], "end to end on %d", p)
	}
	for p, want := range before.outside {
		want.failures += failures[p]
		require.Equal(t, want, after.outside[p], "counters on %d", p)
	}
}

func testFetch(partitions ...kgo.FetchPartition) kgo.Fetch {
	return kgo.Fetch{Topics: []kgo.FetchTopic{{Topic: "topic", Partitions: partitions}}}
}

func TestFetchRecovery(t *testing.T) {
	for _, mirror := range []bool{false, true} {
		t.Run(fmt.Sprintf("mirror=%t", mirror), func(t *testing.T) {
			t.Run("error only", func(t *testing.T) {
				client := newProbeClient()
				m := NewMonitorWithClients(client, "topic", client, "id", 3, time.Second, time.Minute, mirror)
				client.startTestConsumer(t, m)
				before := readFetchSnapshot(t, m)
				client.sendFetches(t, kgo.Fetches{
					testFetch(kgo.FetchPartition{Partition: 1, Err: kerr.UnknownTopicID},
						kgo.FetchPartition{Partition: 2, Err: fmt.Errorf("stale: %w", kerr.UnknownTopicID)}),
					testFetch(kgo.FetchPartition{Partition: 2, Err: kerr.RequestTimedOut}),
				})
				await(t, client.polling)
				failures := map[int]int{1: 1, 2: 2}
				if mirror {
					failures = map[int]int{0: 3}
				}
				before.checkFetch(t, m, [3]int{}, failures)
			})
			t.Run("mixed", func(t *testing.T) { testMixedFetch(t, mirror) })
			t.Run("partition bounds", func(t *testing.T) {
				client := newProbeClient()
				m := NewMonitorWithClients(client, "topic", client, "id", 3, time.Second, time.Minute, mirror)
				client.startTestConsumer(t, m)
				before := readFetchSnapshot(t, m)
				client.sendFetches(t, kgo.Fetches{testFetch(
					kgo.FetchPartition{Partition: -1, Err: kerr.UnknownTopicID},
					kgo.FetchPartition{Partition: 7, Err: kerr.RequestTimedOut},
				)})
				await(t, client.polling)
				failures := map[int]int{-1: 1, 7: 1}
				if mirror {
					failures = map[int]int{0: 2}
				}
				before.checkFetch(t, m, [3]int{}, failures)

				before = readFetchSnapshot(t, m)
				records := []*kgo.Record{{Partition: 7, Key: []byte("id"), Value: []byte("1")}}
				var consumed [3]int
				if mirror {
					consumed[0] = 1
				} else {
					records = append(records, &kgo.Record{Partition: -1, Key: []byte("id"), Value: []byte("2")})
				}
				client.deliver(t, "topic", records)
				before.checkFetch(t, m, consumed, nil)
			})
			t.Run("control results", func(t *testing.T) { testFetchControls(t, mirror) })
			t.Run("parent shutdown", func(t *testing.T) { testFetchShutdown(t, mirror) })
		})
	}
}

func testMixedFetch(t *testing.T, mirror bool) {
	client := newProbeClient()
	m := NewMonitorWithClients(client, "topic", client, "id", 3, time.Second, time.Minute, mirror)
	clock := useManualClock(m)
	ctx := client.startTestConsumer(t, m)
	m.publishProbeBatch(ctx)
	probes := client.takeProbes(t, 3)
	clock.advance(t, 2500*time.Microsecond)
	var records [3]*kgo.Record
	for p, probe := range probes {
		record := probe.record
		record.Timestamp = wireTime(t, probe).Add(time.Millisecond)
		records[p] = &record
		if p == 1 {
			probe.complete(&record, kgo.ErrMaxBuffered)
		} else {
			probe.complete(&record, nil)
		}
	}
	clock.advance(t, 5*time.Millisecond)
	foreign, malformed := *records[0], *records[2]
	foreign.Key = []byte("other")
	malformed.Value = []byte("bad timestamp")
	before := readFetchSnapshot(t, m)
	client.sendFetches(t, kgo.Fetches{testFetch(
		kgo.FetchPartition{Partition: 0, Records: []*kgo.Record{&foreign, records[0]}},
		kgo.FetchPartition{Partition: 1, Err: kerr.UnknownTopicID, Records: []*kgo.Record{records[1]}},
		kgo.FetchPartition{Partition: 2, Err: kerr.NotLeaderForPartition, Records: []*kgo.Record{&malformed, records[2]}},
	)})
	await(t, client.polling)
	consumed, failures := [3]int{1, 0, 1}, map[int]int{1: 1, 2: 1}
	if mirror {
		consumed, failures = [3]int{2}, map[int]int{0: 2}
	}
	before.checkFetch(t, m, consumed, failures)
	for p := range m.measurements {
		require.Equal(t, slices.Repeat([]int64{1}, consumed[p]), m.p2bStats[p].Values())
		require.Equal(t, slices.Repeat([]int64{6}, consumed[p]), m.b2cStats[p].Values())
		require.Equal(t, slices.Repeat([]int64{7}, consumed[p]), m.e2eStats[p].Values())
	}

	// A subsequent fetch can arrive before acknowledgement. Keep its poll time.
	m.publishProbe(ctx, 2)
	next := client.takeProbes(t, 1)[2]
	next.record.Timestamp = clock.read().Add(time.Millisecond)
	clock.advance(t, 3*time.Millisecond)
	before = readFetchSnapshot(t, m)
	client.deliver(t, "topic", []*kgo.Record{&next.record})
	before.checkFetch(t, m, [3]int{}, nil)
	clock.advance(t, 5*time.Millisecond)
	next.complete(&next.record, nil)
	p := 2
	if mirror {
		p = 0
	}
	var released [3]int
	released[p] = 1
	before.checkConsumeDeltas(t, readMeasurementCounts(t), released, [3]int{})
	require.Contains(t, m.e2eStats[p].Values(), int64(3))
	require.Contains(t, m.b2cStats[p].Values(), int64(2))
}

func testFetchControls(t *testing.T, mirror bool) {
	for _, control := range []error{context.Canceled, context.DeadlineExceeded, kgo.ErrClientClosed} {
		for _, mixed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%v/mixed=%t", control, mixed), func(t *testing.T) {
				client := newProbeClient()
				m := NewMonitorWithClients(client, "topic", client, "id", 3, time.Second, time.Minute, mirror)
				client.startTestConsumer(t, m)
				err := control
				if mixed {
					err = fmt.Errorf("poll: %w", control)
				}
				batch := kgo.Fetches{testFetch(kgo.FetchPartition{Partition: -1, Err: err})}
				var consumed [3]int
				failures := map[int]int{}
				if mixed {
					record := &kgo.Record{Partition: 2, Key: []byte("id"), Value: []byte("1")}
					batch = append(batch, testFetch(
						kgo.FetchPartition{Partition: 1, Err: kerr.RequestTimedOut},
						kgo.FetchPartition{Partition: 2, Records: []*kgo.Record{record}},
					))
					consumed[2], failures[1] = 1, 1
					if mirror {
						consumed, failures = [3]int{1}, map[int]int{0: 1}
					}
				}
				before := readFetchSnapshot(t, m)
				client.sendFetches(t, batch)
				await(t, client.consumerDone)
				require.Equal(t, 1, client.polls)
				before.checkFetch(t, m, consumed, failures)
			})
		}
	}
}

func testFetchShutdown(t *testing.T, mirror bool) {
	for _, phase := range []string{"cancelled before poll", "expired before poll", "cancelled on return"} {
		t.Run(phase, func(t *testing.T) {
			client := newProbeClient()
			m := NewMonitorWithClients(client, "topic", client, "id", 3, time.Second, time.Minute, mirror)
			var ctx context.Context
			var cancel context.CancelFunc
			if phase == "expired before poll" {
				ctx, cancel = context.WithDeadline(context.Background(), time.Unix(0, 0))
			} else {
				ctx, cancel = context.WithCancel(context.Background())
				if phase == "cancelled before poll" {
					cancel()
				} else {
					client.beforePollReturn = cancel
				}
			}
			var stop func()
			t.Cleanup(func() {
				cancel()
				runPromptly(t, stop)
				client.requireClosed(t, [3]int{})
			})
			stop = m.startPublishing(ctx)
			before := readFetchSnapshot(t, m)
			client.startConsumerLoop(m, ctx)
			wantPolls := 0
			if phase == "cancelled on return" {
				wantPolls = 1
				await(t, client.polling)
				client.sendFetches(t, kgo.Fetches{testFetch(
					kgo.FetchPartition{Partition: 1, Err: kerr.RequestTimedOut},
					kgo.FetchPartition{Partition: 2, Records: []*kgo.Record{{Partition: 2, Key: []byte("id"), Value: []byte("1")}}},
				)})
			}
			await(t, client.consumerDone)
			require.Equal(t, wantPolls, client.polls)
			before.checkFetch(t, m, [3]int{}, nil)
		})
	}
}
