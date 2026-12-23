package kmon

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestProbeDeadline(t *testing.T) {
	t.Run("production scheduler", testProductionScheduler)
	for _, mirror := range []bool{false, true} {
		t.Run(fmt.Sprintf("mirror=%t", mirror), func(t *testing.T) {
			for _, tc := range []struct {
				name     string
				mode     submissionMode
				delay    time.Duration
				err      error
				failures causeCounts
			}{
				{"just before", holdCallback, 5*time.Second - time.Nanosecond, nil, causeCounts{}},
				{"exactly due", holdCallback, 5 * time.Second, nil, causeCounts{expirations: 1}},
				{"error at deadline", holdCallback, 5 * time.Second, kgo.ErrMaxBuffered, causeCounts{expirations: 1}},
				{"overdue", holdCallback, 5*time.Second + time.Nanosecond, nil, causeCounts{expirations: 1}},
				{"inline error", inlineError, 0, kgo.ErrMaxBuffered, causeCounts{callbackErrors: 1}},
				{"delayed error", holdCallback, time.Second, kgo.ErrMaxBuffered, causeCounts{callbackErrors: 1}},
				{"client timeout", holdCallback, time.Second, context.DeadlineExceeded, causeCounts{callbackErrors: 1}},
			} {
				t.Run(tc.name, func(t *testing.T) {
					client := newProbeClient()
					client.mode[1] = tc.mode
					m := newMonitorWithClients(client, "source", client, "id", 3, time.Hour, time.Minute, mirror, 5)
					clock := useManualClock(m)
					before := readProduceCounts(t)
					causes := gatherFailureCauses(t)
					ctx, _ := startTestPublisher(t, m)
					m.publishProbe(ctx, 1)
					probe := client.takeProbes(t, 1)[1]
					deadline, ok := probe.ctx.Deadline()
					require.True(t, ok)
					require.Equal(t, clock.read().Add(5*time.Second), deadline)
					resume := clock.advancePaused(t, tc.delay)
					defer resume()
					if tc.mode == holdCallback {
						requireProduceDeltas(t, m, before, [3]int{}, [3]int{})
						probe.complete(&kgo.Record{}, tc.err)
					}
					require.Error(t, probe.ctx.Err())
					requireReservations(t, m, 0, 0)
					var successes, failures [3]int
					if tc.failures == (causeCounts{}) {
						successes[1] = 1
						require.Equal(t, []int64{4999}, m.producerAckStats[m.measurementPartition(1)].Values())
					} else {
						failures[1] = 1
					}
					check := func() {
						t.Helper()
						requireProduceDeltas(t, m, before, successes, failures)
						causes.check(t, m, failureSnapshot{1: tc.failures})
					}
					check()
					resume()
					probe.complete(&probe.record, nil)
					check()
					probe.complete(&probe.record, kgo.ErrMaxBuffered)
					clock.advance(t, 6*time.Second)
					require.Zero(t, clock.registrations())
					check()
				})
			}

			for _, lateErr := range []error{nil, kgo.ErrMaxBuffered} {
				t.Run(fmt.Sprintf("withheld/error=%t", lateErr != nil), func(t *testing.T) {
					testWithheldDeadline(t, mirror, lateErr)
				})
			}
			t.Run("expired in queue", func(t *testing.T) {
				testQueuedDeadline(t, mirror, false)
			})
			t.Run("expired in queue before notification", func(t *testing.T) {
				testQueuedDeadline(t, mirror, true)
			})
			t.Run("delayed submission succeeds", func(t *testing.T) {
				m, clock, probe := submitDelayedProbe(t, mirror)
				before := readProduceCounts(t)
				causes := gatherFailureCauses(t)
				clock.advance(t, 13*time.Millisecond)
				probe.complete(&probe.record, nil)
				requireReservations(t, m, 0, 0)
				requireProduceDeltas(t, m, before, [3]int{0, 1}, [3]int{})
				causes.check(t, m, nil)
				require.Equal(t, []int64{13}, m.producerAckStats[m.measurementPartition(1)].Values())
			})
			t.Run("delayed submission expires before callback", func(t *testing.T) {
				testDelayedExpiry(t, mirror, false)
			})
			t.Run("delayed submission callback before notification", func(t *testing.T) {
				testDelayedExpiry(t, mirror, true)
			})
		})
	}
}

func testProductionScheduler(t *testing.T) {
	client := newProbeClient()
	m := NewMonitorWithClients(client, "source", client, "id", 3, time.Hour, time.Minute, false)
	schedule := m.clock.schedule

	t.Run("already expired", func(t *testing.T) {
		notified := make(chan struct{})
		deadline := time.Now().Add(-time.Second)
		ctx, cancel, stop := schedule(context.Background(), deadline, func() { close(notified) })
		defer cancel()
		require.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
		await(t, notified)
		require.False(t, stop())
	})

	t.Run("stop before deadline", func(t *testing.T) {
		notified := make(chan struct{})
		deadline := time.Now().Add(time.Hour)
		ctx, cancel, stop := schedule(context.Background(), deadline, func() { close(notified) })
		defer cancel()
		got, ok := ctx.Deadline()
		require.True(t, ok)
		require.Equal(t, deadline, got)
		require.NoError(t, ctx.Err())
		require.True(t, stop())
		cancel()
		require.ErrorIs(t, ctx.Err(), context.Canceled)
		select {
		case <-notified:
			require.FailNow(t, "stopped notification ran")
		default:
		}
	})

	t.Run("parent cancellation", func(t *testing.T) {
		parent, cancelParent := context.WithCancel(context.Background())
		defer cancelParent()
		notified := make(chan struct{})
		ctx, cancel, stop := schedule(parent, time.Now().Add(time.Hour), func() { close(notified) })
		defer cancel()
		cancelParent()
		await(t, notified)
		require.ErrorIs(t, ctx.Err(), context.Canceled)
		require.False(t, stop())
	})
}

// Block partition 1 for five seconds and admit the next probe three seconds
// into the stall. It spends two seconds queued and has three left to deliver.
func submitDelayedProbe(t *testing.T, mirror bool) (*Monitor, *manualClock, capturedProbe) {
	t.Helper()
	causes := gatherFailureCauses(t)
	client := newProbeClient()
	client.mode[1] = blockSubmission
	m := newMonitorWithClients(client, "source", client, "id", 3, time.Hour, time.Minute, mirror, 7)
	clock := useManualClock(m)
	before := readProduceCounts(t)
	ctx, _ := startTestPublisher(t, m)
	m.publishProbe(ctx, 1)
	blocked := client.takeProbes(t, 1)[1]
	client.mode[1] = holdCallback
	clock.advance(t, 3*time.Second)
	admitted := clock.read()
	m.publishProbe(ctx, 1)
	requireReservations(t, m, 2, 1)
	clock.advance(t, 2*time.Second)
	await(t, blocked.returned)
	probe := client.takeProbes(t, 1)[1]
	await(t, probe.returned)
	requireReservations(t, m, 1, 0)
	requireProduceDeltas(t, m, before, [3]int{}, [3]int{0, 1})
	causes.check(t, m, failureSnapshot{1: {expirations: 1}})
	deadline, ok := probe.ctx.Deadline()
	require.True(t, ok)
	require.Equal(t, admitted.Add(5*time.Second), deadline)
	require.Equal(t, 3*time.Second, deadline.Sub(clock.read()))
	require.Equal(t, strconv.FormatInt(clock.read().UnixNano(), 10), string(probe.record.Value))
	return m, clock, probe
}

func testDelayedExpiry(t *testing.T, mirror, callbackFirst bool) {
	m, clock, probe := submitDelayedProbe(t, mirror)
	before := readProduceCounts(t)
	causes := gatherFailureCauses(t)
	want := failureSnapshot{1: {expirations: 1}}
	resume := clock.advancePaused(t, 3*time.Second)
	defer resume()
	failure := [3]int{0, 1}
	if callbackFirst {
		requireProduceDeltas(t, m, before, [3]int{}, [3]int{})
		causes.check(t, m, nil)
	} else {
		resume()
		requireProduceDeltas(t, m, before, [3]int{}, failure)
		causes.check(t, m, want)
		requireReservations(t, m, 1, 0)
	}
	probe.complete(&probe.record, nil)
	requireProduceDeltas(t, m, before, [3]int{}, failure)
	causes.check(t, m, want)
	requireReservations(t, m, 0, 0)
	resume()
	requireProduceDeltas(t, m, before, [3]int{}, failure)
	causes.check(t, m, want)
}

func testWithheldDeadline(t *testing.T, mirror bool, lateErr error) {
	causes := gatherFailureCauses(t)
	client := newProbeClient()
	client.mode[1] = holdCallback
	m := newMonitorWithClients(client, "source", client, "id", 3, time.Hour, time.Minute, mirror, 5)
	clock := useManualClock(m)
	before := readProduceCounts(t)
	ctx, stop := startTestPublisher(t, m)
	m.publishProbe(ctx, 1)
	old := client.takeProbes(t, 1)[1]
	await(t, old.returned)
	clock.advance(t, 5*time.Second-time.Nanosecond)
	requireProduceDeltas(t, m, before, [3]int{}, [3]int{})
	require.Equal(t, 1, clock.registrations())
	clock.advance(t, time.Nanosecond)
	require.ErrorIs(t, old.ctx.Err(), context.DeadlineExceeded)
	requireProduceDeltas(t, m, before, [3]int{}, [3]int{0, 1})
	causes.check(t, m, failureSnapshot{1: {expirations: 1}})
	requireReservations(t, m, 1, 0)

	for round := 1; round <= 3; round++ {
		m.publishProbeBatch(ctx)
		healthy := client.takeProbes(t, 2)
		require.Contains(t, healthy, 0)
		require.Contains(t, healthy, 2)
		requireReservations(t, m, 1, 0)
		require.Zero(t, clock.registrations())
		requireProduceDeltas(t, m, before, [3]int{round, 0, round}, [3]int{0, 1 + round})
		causes.check(t, m, failureSnapshot{1: {rejections: round, expirations: 1}})
	}

	old.complete(&kgo.Record{}, lateErr)
	want := failureSnapshot{1: {rejections: 3, expirations: 1}}
	causes.check(t, m, want)
	requireReservations(t, m, 0, 0)
	m.publishProbe(ctx, 1)
	fresh := client.takeProbes(t, 1)[1]
	old.complete(&old.record, nil)
	causes.check(t, m, want)
	old.complete(&old.record, kgo.ErrMaxBuffered)
	causes.check(t, m, want)
	require.NoError(t, fresh.ctx.Err())
	requireReservations(t, m, 1, 0)
	requireProduceDeltas(t, m, before, [3]int{3, 0, 3}, [3]int{0, 4})
	clock.advance(t, 7*time.Millisecond)
	fresh.complete(&fresh.record, nil)
	requireReservations(t, m, 0, 0)
	requireProduceDeltas(t, m, before, [3]int{3, 1, 3}, [3]int{0, 4})
	wantAck := []int64{7}
	if mirror {
		wantAck = []int64{0, 0, 0, 0, 0, 0, 7}
	}
	require.Equal(t, wantAck, m.producerAckStats[m.measurementPartition(1)].Values())
	stop()
	client.requireClosed(t, [3]int{3, 2, 3})
	causes.check(t, m, want)
}

func testQueuedDeadline(t *testing.T, mirror, pauseNotifications bool) {
	causes := gatherFailureCauses(t)
	client := newProbeClient()
	client.mode[1] = blockSubmission
	m := newMonitorWithClients(client, "source", client, "id", 3, time.Hour, time.Minute, mirror, 10)
	clock := useManualClock(m)
	before := readProduceCounts(t)
	ctx, stop := startTestPublisher(t, m)
	m.publishProbe(ctx, 1)
	blocked := client.takeProbes(t, 1)[1]
	client.mode[1] = holdCallback
	m.publishProbeBatch(ctx)
	healthy := client.takeProbes(t, 2)
	require.Contains(t, healthy, 0)
	require.Contains(t, healthy, 2)
	requireReservations(t, m, 2, 1)
	requireProduceDeltas(t, m, before, [3]int{1, 0, 1}, [3]int{})

	// Hold the first call inside Produce at its cancellation callback.
	// The worker cannot dequeue the next probe until we release it.
	client.callbackMu.Lock()
	release := sync.OnceFunc(client.callbackMu.Unlock)
	defer release()
	resume := clock.advancePaused(t, 5*time.Second)
	defer resume()
	if !pauseNotifications {
		resume()
	}
	require.ErrorIs(t, blocked.ctx.Err(), context.DeadlineExceeded)
	require.NoError(t, ctx.Err())
	requireReservations(t, m, 2, 1)
	// A fresh probe behind the expired one is a dequeue barrier.
	m.publishProbe(ctx, 1)
	failures := [3]int{0, 2}
	want := failureSnapshot{1: {expirations: 2}}
	if pauseNotifications {
		requireProduceDeltas(t, m, before, [3]int{1, 0, 1}, [3]int{})
		causes.check(t, m, nil)
	} else {
		requireProduceDeltas(t, m, before, [3]int{1, 0, 1}, failures)
		causes.check(t, m, want)
	}
	release()
	await(t, blocked.returned)
	live := client.takeProbes(t, 1)[1]
	requireReservations(t, m, 1, 0)
	requireProduceDeltas(t, m, before, [3]int{1, 0, 1}, failures)
	causes.check(t, m, want)
	resume()
	live.complete(&live.record, nil)
	requireReservations(t, m, 0, 0)
	requireProduceDeltas(t, m, before, [3]int{1, 1, 1}, failures)
	stop()
	client.requireClosed(t, [3]int{1, 2, 1})
	causes.check(t, m, want)
}

func TestProbeDeadlineCancellation(t *testing.T) {
	t.Run("parent cancelled before sampler stops", func(t *testing.T) {
		causes := gatherFailureCauses(t)
		client := newProbeClient()
		client.holdCallbacks()
		m := NewMonitorWithClients(client, "source", client, "id", 3, time.Hour, time.Minute, false)
		clock := useManualClock(m)
		before := readProduceCounts(t)
		ctx, cancel := context.WithCancel(context.Background())
		stop := m.startPublishing(ctx)
		defer runPromptly(t, stop)
		defer cancel()
		m.publishProbe(ctx, 1)
		m.publishProbe(ctx, 2)
		due := client.takeProbes(t, 2)
		clock.advance(t, time.Second)
		m.publishProbe(ctx, 0)
		live := client.takeProbes(t, 1)[0]
		resume := clock.advancePaused(t, 4*time.Second)
		defer resume()

		cancel()
		live.complete(&live.record, kgo.ErrMaxBuffered)
		causes.check(t, m, nil)
		due[1].complete(&kgo.Record{}, nil)
		causes.check(t, m, failureSnapshot{1: {expirations: 1}})
		requireProduceDeltas(t, m, before, [3]int{}, [3]int{0, 1})
		resume()
		want := failureSnapshot{1: {expirations: 1}, 2: {expirations: 1}}
		causes.check(t, m, want)
		requireProduceDeltas(t, m, before, [3]int{}, [3]int{0, 1, 1})
		due[2].complete(&kgo.Record{}, kgo.ErrMaxBuffered)
		causes.check(t, m, want)
		require.Zero(t, clock.registrations())
		requireProduceDeltas(t, m, before, [3]int{}, [3]int{0, 1, 1})
	})

	for _, mirror := range []bool{false, true} {
		for _, polling := range []bool{false, true} {
			t.Run(fmt.Sprintf("mirror=%t/polling=%t", mirror, polling), func(t *testing.T) {
				testDeadlineShutdown(t, mirror, polling)
			})
		}
	}
}

func testDeadlineShutdown(t *testing.T, mirror, polling bool) {
	causes := gatherFailureCauses(t)
	h := newMonitorHarness(t, mirror)
	clock := useManualClock(h.monitor)
	done := h.start(t)
	require.Equal(t, 3*time.Second, await(t, h.warming))
	initial := h.producer.takeProbes(t, 3)
	if polling {
		h.timer.Reset(0)
		await(t, h.consumer.polling)
	}

	// Keep a timely success, two due attempts, and younger outstanding,
	// blocked and queued work together when shutdown starts.
	clock.advance(t, time.Second)
	initial[0].complete(&kgo.Record{}, nil)
	h.producer.mode[1] = blockSubmission
	h.monitor.publishProbe(h.ctx, 0)
	h.monitor.publishProbe(h.ctx, 1)
	young := h.producer.takeProbes(t, 2)
	h.monitor.publishProbe(h.ctx, 1)
	require.Equal(t, 5, clock.registrations())
	resume := clock.advancePaused(t, 4*time.Second)
	defer resume()
	held := initial[2].ctx.(*manualDeadline)
	await(t, held.entered)
	requireProduceDeltas(t, h.monitor, h.before, [3]int{1}, [3]int{})

	callbacksDone := make(chan struct{})
	go func() {
		defer close(callbacksDone)
		<-h.ctx.Done()
		initial[1].complete(&kgo.Record{}, nil)
		young[0].complete(&kgo.Record{}, kgo.ErrMaxBuffered)
	}()
	h.cancel()
	await(t, callbacksDone)
	await(t, young[1].returned)
	require.ErrorIs(t, young[1].ctx.Err(), context.Canceled)
	// Only shutdown can decide partition 2 while its hook is paused.
	// It must count the expiry and wait for the running hook before close.
	await(t, held.stopped)
	want := failureSnapshot{1: {expirations: 1}, 2: {expirations: 1}}
	// Wait for stop to finish the decision under the monitor lock.
	h.monitor.mu.Lock()
	stopping := h.monitor.stopping
	h.monitor.mu.Unlock()
	require.True(t, stopping)
	causes.check(t, h.monitor, want)
	select {
	case <-done:
		require.FailNow(t, "monitor returned with a running deadline hook")
	default:
	}
	resume()
	await(t, done)

	require.Empty(t, h.monitor.publishers)
	require.Zero(t, clock.registrations())
	h.producer.requireClosed(t, [3]int{2, 2, 1})
	if mirror {
		h.consumer.requireClosed(t, [3]int{})
	}
	requireProduceDeltas(t, h.monitor, h.before, [3]int{1}, [3]int{0, 1, 1})
	require.Equal(t, []int64{1000}, h.monitor.producerAckStats[0].Values())
	for _, probes := range []map[int]capturedProbe{initial, young} {
		for _, probe := range probes {
			probe.complete(&probe.record, nil)
			probe.complete(&probe.record, kgo.ErrMaxBuffered)
		}
	}
	clock.advance(t, 10*time.Second)
	requireProduceDeltas(t, h.monitor, h.before, [3]int{1}, [3]int{0, 1, 1})
	causes.check(t, h.monitor, want)
}
