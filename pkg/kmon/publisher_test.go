package kmon

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
)

func requireReservations(t *testing.T, m *Monitor, pending, queued int) {
	t.Helper()
	m.mu.Lock()
	defer m.mu.Unlock()
	require.Len(t, m.publishers, 3)
	for p, pub := range m.publishers {
		require.Equal(t, m.partitionLimit, cap(pub.queue))
		if p == 1 {
			require.Len(t, pub.pending, pending)
			require.Len(t, pub.queue, queued)
		} else {
			require.Empty(t, pub.pending)
		}
	}
}

func TestPartitionPublisher(t *testing.T) {
	t.Run("zero partitions", func(t *testing.T) {
		client := newProbeClient()
		m := NewMonitorWithClients(client, "source", client, "id", 0, time.Second, time.Minute, false)
		ctx, stop := startTestPublisher(t, m)
		m.publishProbeBatch(ctx)
		require.Empty(t, m.publishers)
		stop()
		client.requireClosed(t, [3]int{})
	})
	for _, mirror := range []bool{false, true} {
		t.Run(fmt.Sprintf("enqueue rejection/mirror=%t", mirror), func(t *testing.T) {
			client := newProbeClient()
			m := newMonitorWithClients(client, "source", client, "id", 3, time.Second, time.Minute, mirror, 5)
			clock := useManualClock(m)
			before := readMeasurementCounts(t)
			causes := gatherFailureCauses(t)
			ctx, stop := startTestPublisher(t, m)

			// The worker listens on the original queue. Force the nonblocking
			// send to fail while there is still a reservation available.
			m.mu.Lock()
			queue := m.publishers[1].queue
			m.publishers[1].queue = make(chan *probeAttempt)
			m.mu.Unlock()
			runPromptly(t, func() { m.publishProbe(ctx, 1) })
			m.mu.Lock()
			m.publishers[1].queue = queue
			m.mu.Unlock()

			requireReservations(t, m, 0, 0)
			require.Zero(t, clock.registrations())
			require.Empty(t, client.probes)
			before.check(t, m, [3]int{}, [3]int{0, 1}, [3]int{})
			causes.check(t, m, failureSnapshot{1: {rejections: 1}})
			m.publishProbe(ctx, 1)
			client.takeProbes(t, 1)
			clock.advance(t, 5*time.Second)
			requireReservations(t, m, 0, 0)
			before.check(t, m, [3]int{0, 1}, [3]int{0, 1}, [3]int{})
			stop()
			client.requireClosed(t, [3]int{0, 1})
			causes.check(t, m, failureSnapshot{1: {rejections: 1}})
		})
		t.Run(fmt.Sprintf("blocked/mirror=%t", mirror), func(t *testing.T) {
			testPartitionStall(t, mirror, blockSubmission)
		})
		t.Run(fmt.Sprintf("withheld/mirror=%t", mirror), func(t *testing.T) {
			testPartitionStall(t, mirror, holdCallback)
		})
	}
}

func testPartitionStall(t *testing.T, mirror bool, mode submissionMode) {
	client := newProbeClient()
	client.mode[1] = mode
	m := newMonitorWithClients(client, "source", client, "id", 3, time.Second, 5*time.Minute, mirror, 7)
	require.Equal(t, 2, m.partitionLimit)
	before := readProduceCounts(t)
	causes := gatherFailureCauses(t)
	ctx, stop := startTestPublisher(t, m)

	failureLabel := 1
	if mirror {
		failureLabel = 0
	}
	var held []capturedProbe
	queued := 0
	for round := 1; round <= 4; round++ {
		runPromptly(t, func() { m.publishProbeBatch(ctx) })
		// Rejections are visible as soon as admission returns.
		rejected := max(0, round-2)
		require.Equal(t, rejected, readProduceCounts(t).failure[failureLabel]-before.failure[failureLabel])
		wantMiddle := round == 1 || (round == 2 && mode == holdCallback)
		n := 2
		if wantMiddle {
			n++
		}
		probes := client.takeProbes(t, n)
		require.Contains(t, probes, 0)
		require.Contains(t, probes, 2)
		require.WithinDuration(t, time.Now(), wireTime(t, probes[0]), time.Second)
		if wantMiddle {
			held = append(held, probes[1])
		}
		if mode == blockSubmission && round >= 2 {
			queued = 1
		}
		requireReservations(t, m, min(round, 2), queued)
		requireProduceDeltas(t, m, before, [3]int{round, 0, round}, [3]int{0, rejected})
		causes.check(t, m, failureSnapshot{1: {rejections: rejected}})
	}

	if mode == blockSubmission {
		stop()
		client.requireClosed(t, [3]int{4, 1, 4})
		require.Empty(t, m.publishers)
		requireProduceDeltas(t, m, before, [3]int{4, 0, 4}, [3]int{0, 2})
		causes.check(t, m, failureSnapshot{1: {rejections: 2}})
		return
	}

	// A callback frees exactly one slot, even with a changed partition.
	returned := &kgo.Record{Partition: 0}
	held[0].complete(returned, nil)
	requireReservations(t, m, 1, 0)
	m.publishProbeBatch(ctx)
	fresh := client.takeProbes(t, 3)[1]
	requireReservations(t, m, 2, 0)
	held[0].complete(returned, kgo.ErrMaxBuffered)
	causes.check(t, m, failureSnapshot{1: {rejections: 2}})
	m.publishProbe(ctx, 1)
	requireReservations(t, m, 2, 0)
	requireProduceDeltas(t, m, before, [3]int{5, 1, 5}, [3]int{0, 3})
	causes.check(t, m, failureSnapshot{1: {rejections: 3}})

	held[1].complete(returned, kgo.ErrMaxBuffered)
	want := failureSnapshot{1: {rejections: 3, callbackErrors: 1}}
	causes.check(t, m, want)
	held[1].complete(returned, nil)
	causes.check(t, m, want)
	requireReservations(t, m, 1, 0)
	requireProduceDeltas(t, m, before, [3]int{5, 1, 5}, [3]int{0, 4})
	fresh.complete(returned, nil)
	requireReservations(t, m, 0, 0)
	requireProduceDeltas(t, m, before, [3]int{5, 2, 5}, [3]int{0, 4})
	stop()
	client.requireClosed(t, [3]int{5, 3, 5})
	causes.check(t, m, want)
}

func TestMonitorCancellation(t *testing.T) {
	t.Run("parent cancelled before teardown", func(t *testing.T) {
		client := newProbeClient()
		client.mode[1] = holdCallback
		m := newMonitorWithClients(client, "source", client, "id", 3, time.Second, time.Minute, false, 5)
		before := readProduceCounts(t)
		ctx, cancel := context.WithCancel(context.Background())
		var stop func()
		t.Cleanup(func() {
			cancel()
			runPromptly(t, stop)
		})
		stop = m.startPublishing(ctx)
		m.publishProbe(ctx, 1)
		probe := client.takeProbes(t, 1)[1]

		// Hold off teardown until the callback and a further admission
		// have both observed cancellation on the parent alone.
		cancel()
		probe.complete(&probe.record, context.Canceled)
		m.publishProbe(context.Background(), 1)
		requireProduceDeltas(t, m, before, [3]int{}, [3]int{})
	})

	for _, mirror := range []bool{false, true} {
		for _, phase := range []string{"before start", "warmup", "blocked submission", "polling"} {
			t.Run(fmt.Sprintf("%s/mirror=%t", phase, mirror), func(t *testing.T) {
				h := newMonitorHarness(t, mirror)
				if phase == "blocked submission" {
					h.producer.mode[1] = blockSubmission
				}
				if phase == "before start" {
					h.cancel()
				}
				done := h.start(t)

				var calls [3]int
				var saved map[int]capturedProbe
				if phase != "before start" {
					require.Equal(t, 3*time.Second, await(t, h.warming))
					saved = h.producer.takeProbes(t, 3)
					calls = [3]int{1, 1, 1}
					h.producer.mu.Lock()
					h.producer.onClose = func() { saved[0].complete(&kgo.Record{}, kgo.ErrMaxBuffered) }
					h.producer.mu.Unlock()
					if phase == "polling" {
						h.timer.Reset(0)
						await(t, h.consumer.polling)
					}
				}

				h.cancel()
				await(t, done)
				require.Empty(t, h.warming)
				require.Empty(t, h.consumer.polling)
				require.Empty(t, h.monitor.publishers)
				h.producer.requireClosed(t, calls)
				if mirror {
					h.consumer.requireClosed(t, [3]int{})
				}
				requireProduceDeltas(t, h.monitor, h.before, [3]int{}, [3]int{})
				for _, probe := range saved {
					probe.complete(&probe.record, nil)
					probe.complete(&probe.record, kgo.ErrMaxBuffered)
				}
				requireProduceDeltas(t, h.monitor, h.before, [3]int{}, [3]int{})
			})
		}
	}
}
