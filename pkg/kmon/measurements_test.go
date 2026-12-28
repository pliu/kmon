package kmon

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
)

type measurementCounts struct {
	produce produceCounts
	consume [3]int
	failure [3]int
}

func readMeasurementCounts(t *testing.T) measurementCounts {
	t.Helper()
	counts := measurementCounts{produce: readProduceCounts(t)}
	for p := range 3 {
		label := strconv.Itoa(p)
		counts.consume[p] = readCounter(t, ConsumeMessageCount.WithLabelValues(label))
		counts.failure[p] = readCounter(t, ConsumeMessageFailureCount.WithLabelValues(label))
	}
	return counts
}

func (before measurementCounts) check(t *testing.T, m *Monitor, produced, failed, consumed [3]int) {
	t.Helper()
	after := readMeasurementCounts(t)
	before.produce.check(t, m, after.produce, produced, failed)
	if m.isMirror {
		consumed = [3]int{consumed[0] + consumed[1] + consumed[2]}
	}
	before.checkConsumeDeltas(t, after, consumed, [3]int{})
	for p, count := range consumed {
		if m.isMirror && p != 0 {
			require.NotContains(t, m.p2bStats, p)
			require.NotContains(t, m.b2cStats, p)
			require.NotContains(t, m.e2eStats, p)
			continue
		}
		require.Equal(t, count, m.p2bStats[p].Len())
		require.Equal(t, count, m.b2cStats[p].Len())
		require.Equal(t, count, m.e2eStats[p].Len())
	}
}

func (before measurementCounts) checkConsumeDeltas(t *testing.T, after measurementCounts, consumed, failures [3]int) {
	t.Helper()
	for p, count := range consumed {
		require.Equal(t, count, after.consume[p]-before.consume[p], "consumes on label %d", p)
		require.Equal(t, failures[p], after.failure[p]-before.failure[p], "consume failures on label %d", p)
	}
}

func wireTime(t *testing.T, probe capturedProbe) time.Time {
	t.Helper()
	timestamp, err := strconv.ParseInt(string(probe.record.Value), 10, 64)
	require.NoError(t, err)
	return time.Unix(0, timestamp)
}

func TestProbeMeasurements(t *testing.T) {
	for _, mirror := range []bool{false, true} {
		t.Run(fmt.Sprintf("mirror=%t", mirror), func(t *testing.T) {
			t.Run("warmup", func(t *testing.T) { testWarmupMeasurements(t, mirror) })
			t.Run("healthy batches", func(t *testing.T) { testHealthyMeasurements(t, mirror) })
			t.Run("direct records", func(t *testing.T) {
				client := newProbeClient()
				m := NewMonitorWithClients(client, "topic", client, "id", 3, time.Second, time.Minute, mirror)
				require.Equal(t, mirror, m.isMirror)
				before := readMeasurementCounts(t)
				record := &kgo.Record{Key: []byte("id"), Partition: 1, Timestamp: time.Unix(0, 0)}
				now := record.Timestamp.Add(3 * time.Millisecond)
				for _, value := range []string{"", "invalid", "1.2", "-9223372036854775809", "9223372036854775808"} {
					record.Value = []byte(value)
					m.handleConsumedRecord(record, now)
				}
				record.Value = []byte("-2000000")
				record.Key = []byte("other")
				m.handleConsumedRecord(record, now)
				before.check(t, m, [3]int{}, [3]int{}, [3]int{})
				record.Key = []byte("id")
				m.handleConsumedRecord(record, now)
				before.check(t, m, [3]int{}, [3]int{}, [3]int{0, 1})
				require.Equal(t, []int64{5}, m.e2eStats[m.measurementPartition(1)].Values())
			})
			for _, outcome := range []string{"success", "error", "expiry", "late fetch"} {
				t.Run(outcome, func(t *testing.T) { testFetchOrder(t, mirror, outcome) })
			}
		})
	}
	t.Run("mirror stall and recovery", testMirrorRecovery)
	t.Run("concurrent delivery", testConcurrentDelivery)
	t.Run("shared success counters", testSharedSuccessCounters)
}

// Each monitor keeps its own handles, but the series belong to the process.
func testSharedSuccessCounters(t *testing.T) {
	const partition = 2
	_, want := gatherMeasurements(t)
	requireCounters := func() {
		t.Helper()
		_, got := gatherMeasurements(t)
		require.Equal(t, want, got)
	}
	// Earlier tests may have created the series already, so check the handles too.
	requireHandles := func(m *Monitor, produced, consumed bool) {
		t.Helper()
		m.mu.Lock()
		state := m.measurements[partition]
		m.mu.Unlock()
		require.Equal(t, produced, state.produced != nil, "produced counter handle")
		require.Equal(t, consumed, state.consumed != nil, "consumed counter handle")
	}
	probe := func(m *Monitor, client *probeClient, ctx context.Context, first bool) {
		t.Helper()
		m.publishProbe(ctx, partition)
		sent := await(t, client.probes)
		// No series may appear before the first success.
		requireHandles(m, !first, !first)
		requireCounters()
		sent.complete(&sent.record, nil)
		want[counterSeries{producedMetric, "2"}]++
		requireHandles(m, true, !first)
		requireCounters()
		m.handleConsumedRecord(&sent.record, time.Now())
		want[counterSeries{consumedMetric, "2"}]++
		requireHandles(m, true, true)
		requireCounters()
	}
	start := func(id string) (*Monitor, *probeClient, context.Context, func()) {
		client := newProbeClient()
		client.holdCallbacks()
		m := NewMonitorWithClients(client, "topic", client, id, partition+1, time.Hour, time.Minute, false)
		ctx, stop := startTestPublisher(t, m)
		return m, client, ctx, stop
	}

	old, oldClient, oldCtx, stopOld := start("old")
	require.Equal(t, "149", old.partitionLabel(149))
	require.Equal(t, "-1", old.partitionLabel(-1))
	requireCounters()
	probe(old, oldClient, oldCtx, true)
	next, nextClient, nextCtx, stopNext := start("next")
	probe(next, nextClient, nextCtx, true)
	probe(old, oldClient, oldCtx, false)
	stopOld()
	probe(next, nextClient, nextCtx, false)
	stopNext()
	requireCounters()
}

func testWarmupMeasurements(t *testing.T, mirror bool) {
	h := newMonitorHarness(t, mirror)
	m := h.monitor
	clock := useManualClock(m)
	before := readMeasurementCounts(t)
	h.start(t)
	require.Equal(t, 3*time.Second, await(t, h.warming))
	initial := h.producer.takeProbes(t, 3)
	var buffered []*kgo.Record
	for p, probe := range initial {
		record := probe.record
		record.Timestamp = wireTime(t, probe).Add(time.Millisecond)
		if mirror {
			record.Partition = 2
		}
		buffered = append(buffered, &record)
		if p != 1 {
			probe.complete(&probe.record, nil)
		}
	}
	// Kafka has fetched the initial probes before the consumer starts polling.
	h.consumer.sendFetches(t, kgo.Fetches{testFetch(kgo.FetchPartition{Records: buffered})})
	clock.advance(t, 3*time.Second)
	h.timer.Reset(0)
	await(t, h.consumer.polling)
	await(t, h.consumer.polling)
	initial[1].complete(&kgo.Record{}, nil)
	before.check(t, m, [3]int{1, 1, 1}, [3]int{}, [3]int{})
	if mirror {
		requireFreshness(t, 0)
	} else {
		requireFreshness(t, 0, 0, 0)
	}

	// A delayed mirror copy of a warmup probe must stay excluded. A real
	// three-second delay on the next probe must still be measured.
	m.publishProbe(h.ctx, 1)
	next := h.producer.takeProbes(t, 1)[1]
	next.complete(&next.record, nil)
	record := next.record
	record.Timestamp = wireTime(t, next).Add(2 * time.Millisecond)
	clock.advance(t, 3*time.Second)
	h.consumer.deliver(t, "topic", append(buffered, &record))
	before.check(t, m, [3]int{1, 2, 1}, [3]int{}, [3]int{0, 1})
	p := m.measurementPartition(1)
	require.Equal(t, []int64{2998}, m.b2cStats[p].Values())
	require.Equal(t, []int64{3000}, m.e2eStats[p].Values())
	if mirror {
		requireFreshness(t, 1_700_000_006)
	} else {
		requireFreshness(t, 0, 1_700_000_006, 0)
	}
}

func testHealthyMeasurements(t *testing.T, mirror bool) {
	causes := gatherFailureCauses(t)
	client := newProbeClient()
	m := NewMonitorWithClients(client, "topic", client, "id", 3, time.Second, 5*time.Minute, mirror)
	require.Equal(t, mirror, m.isMirror)
	clock := useManualClock(m)
	before := readMeasurementCounts(t)
	total := [3]int{3, 3, 3}
	// Register first so startTestConsumer's cleanup joins all work before these checks.
	t.Cleanup(func() {
		client.requireClosed(t, total)
		require.Empty(t, m.publishers)
		require.Nil(t, m.measurements)
		require.Zero(t, clock.registrations())
	})
	client.holdCallbacks()
	ctx := client.startTestConsumer(t, m)
	for round := 1; round <= 3; round++ {
		sent := clock.read()
		m.publishProbeBatch(ctx)
		probes := client.takeProbes(t, 3)
		clock.advance(t, 2500*time.Microsecond)
		records := make([]*kgo.Record, 3)
		var timestamps []time.Time
		for p := range 3 {
			require.Contains(t, probes, p)
			probe := probes[p]
			require.Equal(t, "topic", probe.record.Topic)
			require.Equal(t, "id", string(probe.record.Key))
			require.Equal(t, int32(p), probe.record.Partition)
			encoded := wireTime(t, probe)
			require.Equal(t, strconv.FormatInt(encoded.UnixNano(), 10), string(probe.record.Value))
			if mirror {
				timestamps = append(timestamps, encoded)
			} else {
				require.Equal(t, sent, encoded)
			}
			probe.complete(&probe.record, nil)
			record := probe.record
			record.Timestamp = encoded.Add(time.Millisecond)
			if mirror {
				record.Partition = (record.Partition + 1) % 3
			}
			records[p] = &record
		}
		if mirror {
			require.ElementsMatch(t, []time.Time{sent, sent.Add(time.Nanosecond), sent.Add(2 * time.Nanosecond)}, timestamps)
		}
		clock.advance(t, 5*time.Millisecond)
		client.deliver(t, "topic", records)
		all := [3]int{round, round, round}
		before.check(t, m, all, [3]int{}, all)
		for p := range m.measurements {
			n := m.producerAckStats[p].Len()
			require.Equal(t, slices.Repeat([]int64{2}, n), m.producerAckStats[p].Values())
			require.Equal(t, slices.Repeat([]int64{1}, n), m.p2bStats[p].Values())
			require.Equal(t, slices.Repeat([]int64{6}, n), m.b2cStats[p].Values())
			require.Equal(t, slices.Repeat([]int64{7}, n), m.e2eStats[p].Values())
		}
	}

	// Bad records must also leave existing measurements intact on every partition.
	var ignored []*kgo.Record
	now := clock.read()
	for p := range 3 {
		value := strconv.AppendInt(nil, now.Add(-time.Millisecond).UnixNano()+int64(p), 10)
		ignored = append(ignored,
			&kgo.Record{Partition: int32(p), Key: []byte("other"), Value: value, Timestamp: now},
			&kgo.Record{Partition: int32(p), Key: []byte("id"), Value: []byte("invalid"), Timestamp: now},
		)
	}
	client.deliver(t, "topic", ignored)
	before.check(t, m, total, [3]int{}, total)
	require.Equal(t, causes, gatherFailureCauses(t), "healthy probes must not create cause series")
}

func testFetchOrder(t *testing.T, mirror bool, outcome string) {
	causes := gatherFailureCauses(t)
	client := newProbeClient()
	client.mode[1] = holdCallback
	m := NewMonitorWithClients(client, "topic", client, "id", 3, time.Second, time.Minute, mirror)
	clock := useManualClock(m)
	before := readMeasurementCounts(t)
	ctx, _ := startTestPublisher(t, m)
	m.publishProbe(ctx, 1)
	probe := client.takeProbes(t, 1)[1]
	record := probe.record
	if mirror {
		record.Partition = 2
	}
	p := m.measurementPartition(1)
	one := [3]int{0, 1}
	record.Timestamp = clock.read().Add(2 * time.Millisecond)
	clock.advance(t, 7*time.Millisecond)
	if outcome == "late fetch" {
		probe.complete(&probe.record, nil)
		before.check(t, m, one, [3]int{}, [3]int{})
		clock.advance(t, 6*time.Second)
		m.handleConsumedRecord(&record, clock.read())
		before.check(t, m, one, [3]int{}, one)
		causes.check(t, m, nil)
		require.Equal(t, []int64{6007}, m.e2eStats[p].Values())
		require.Equal(t, []int64{6005}, m.b2cStats[p].Values())
		return
	}

	m.handleConsumedRecord(&record, clock.read())
	clock.advance(t, 4*time.Millisecond)
	record.Timestamp = clock.read()
	m.handleConsumedRecord(&record, clock.read())
	before.check(t, m, [3]int{}, [3]int{}, [3]int{})
	causes.check(t, m, nil)
	want := failureSnapshot{1: {callbackErrors: 1}}
	checkFailure := func() {
		t.Helper()
		before.check(t, m, [3]int{}, one, [3]int{})
		causes.check(t, m, want)
	}
	switch outcome {
	case "success":
		probe.complete(&probe.record, nil)
		before.check(t, m, one, [3]int{}, one)
		causes.check(t, m, nil)
		probe.complete(&probe.record, kgo.ErrMaxBuffered)
		before.check(t, m, one, [3]int{}, one)
		causes.check(t, m, nil)
		require.Equal(t, []int64{11}, m.producerAckStats[p].Values())
		require.Equal(t, []int64{2}, m.p2bStats[p].Values())
		require.Equal(t, []int64{5}, m.b2cStats[p].Values())
		require.Equal(t, []int64{7}, m.e2eStats[p].Values())
		return
	case "error":
		probe.complete(&kgo.Record{}, kgo.ErrMaxBuffered)
	case "expiry":
		want = failureSnapshot{1: {expirations: 1}}
		resume := clock.advancePaused(t, 5*time.Second-11*time.Millisecond)
		defer resume()
		// The fetch itself must settle expiry even with the timer paused.
		m.handleConsumedRecord(&record, clock.read())
		checkFailure()
		requireReservations(t, m, 1, 0)
		resume()
		m.handleConsumedRecord(&record, clock.read())
		checkFailure()
		probe.complete(&probe.record, nil)
	}
	requireReservations(t, m, 0, 0)
	checkFailure()
	probe.complete(&probe.record, nil)
	checkFailure()
	probe.complete(&probe.record, kgo.ErrMaxBuffered)
	checkFailure()
	m.handleConsumedRecord(&record, clock.read())
	checkFailure()
}

func testMirrorRecovery(t *testing.T) {
	causes := gatherFailureCauses(t)
	client := newProbeClient()
	client.holdCallbacks()
	m := newMonitorWithClients(client, "topic", client, "id", 3, time.Second, time.Minute, true, 5)
	clock := useManualClock(m)
	clock.now = time.Unix(0, -1) // Exercise the first timestamp and increments across the Unix epoch.
	before := readMeasurementCounts(t)
	ctx, _ := startTestPublisher(t, m)

	// Submit in a known order at the same instant, then turn the wall clock back.
	start := clock.read()
	var probes []capturedProbe
	for _, p := range []int{0, 1, 2} {
		m.publishProbe(ctx, p)
		probe := client.takeProbes(t, 1)[p]
		require.Equal(t, start.Add(time.Duration(p)), wireTime(t, probe))
		probes = append(probes, probe)
	}
	clock.advance(t, 4*time.Millisecond)
	for _, p := range []int{2, 1, 0} {
		record := probes[p].record
		record.Partition = int32((p + 1) % 3)
		record.Timestamp = start.Add(time.Millisecond)
		m.handleConsumedRecord(&record, clock.read())
		if p != 1 {
			probes[p].complete(&record, nil)
		}
	}
	requireReservations(t, m, 1, 0)
	before.check(t, m, [3]int{1, 0, 1}, [3]int{}, [3]int{1, 0, 1})

	clock.advance(t, -14*time.Millisecond)
	m.publishProbeBatch(ctx)
	healthy := client.takeProbes(t, 2)
	require.Contains(t, healthy, 0)
	require.Contains(t, healthy, 2)
	require.ElementsMatch(t, []time.Time{start.Add(3), start.Add(4)}, []time.Time{wireTime(t, healthy[0]), wireTime(t, healthy[2])})
	clock.advance(t, 16*time.Millisecond)
	for _, probe := range healthy {
		probe.complete(&probe.record, nil)
		record := probe.record
		record.Partition = 1
		record.Timestamp = start.Add(3 * time.Millisecond)
		m.handleConsumedRecord(&record, clock.read())
	}
	requireReservations(t, m, 1, 0)
	before.check(t, m, [3]int{2, 0, 2}, [3]int{0, 1}, [3]int{2, 0, 2})
	causes.check(t, m, failureSnapshot{1: {rejections: 1}})
	require.Equal(t, []int64{4, 4, 16, 16}, m.producerAckStats[0].Values())
	require.Equal(t, []int64{0, 1, 2, 2}, m.p2bStats[0].Values())
	require.Equal(t, []int64{3, 3, 3, 3}, m.b2cStats[0].Values())
	require.Equal(t, []int64{3, 4, 5, 5}, m.e2eStats[0].Values())

	clock.advance(t, 5*time.Second)
	expired := failureSnapshot{1: {rejections: 1, expirations: 1}}
	causes.check(t, m, expired)
	old := probes[1].record
	old.Partition = 0
	m.handleConsumedRecord(&old, clock.read())
	probes[1].complete(&old, nil)
	causes.check(t, m, expired)
	requireReservations(t, m, 0, 0)
	m.publishProbe(ctx, 1)
	fresh := client.takeProbes(t, 1)[1]
	clock.advance(t, 9*time.Millisecond)
	fresh.complete(&fresh.record, nil)
	record := fresh.record
	record.Partition = 2
	record.Timestamp = clock.read()
	m.handleConsumedRecord(&record, clock.read())
	m.handleConsumedRecord(&old, clock.read())
	before.check(t, m, [3]int{2, 1, 2}, [3]int{0, 2}, [3]int{2, 1, 2})
	causes.check(t, m, expired)
	require.Equal(t, []int64{3, 4, 5, 5, 9}, m.e2eStats[0].Values())

	m.publishProbe(ctx, 1)
	failed := client.takeProbes(t, 1)[1]
	failed.complete(&kgo.Record{Partition: 2}, kgo.ErrMaxBuffered)
	requireReservations(t, m, 0, 0)
	before.check(t, m, [3]int{2, 1, 2}, [3]int{0, 3}, [3]int{2, 1, 2})
	causes.check(t, m, failureSnapshot{1: {rejections: 1, expirations: 1, callbackErrors: 1}})
}

func testConcurrentDelivery(t *testing.T) {
	h := newMonitorHarness(t, false)
	m := h.monitor
	clock := useManualClock(m)
	before := readMeasurementCounts(t)
	done := h.start(t)
	h.finishWarmup(t)
	probes := h.producer.takeProbes(t, 3)
	clock.advance(t, 3*time.Millisecond)
	// A fetch racing a timely callback must be observed exactly once in either order.
	for p, err := range []error{nil, kgo.ErrMaxBuffered} {
		probe := probes[p]
		fetched := make(chan struct{})
		go func() {
			m.handleConsumedRecord(&probe.record, clock.read())
			close(fetched)
		}()
		probe.complete(&probe.record, err)
		await(t, fetched)
	}
	before.check(t, m, [3]int{2, 1, 1}, [3]int{0, 1}, [3]int{1})

	probe := probes[2]
	m.handleConsumedRecord(&probe.record, clock.read())
	resume := clock.advancePaused(t, 5*time.Second)
	defer resume()
	start := make(chan struct{})
	finished := make(chan struct{}, 3)
	for _, fn := range []func(){
		func() { m.handleConsumedRecord(&probe.record, clock.read()) },
		func() { probe.complete(&probe.record, nil) },
		h.cancel,
	} {
		go func() {
			<-start
			fn()
			finished <- struct{}{}
		}()
	}
	close(start)
	resume()
	for range 3 {
		await(t, finished)
	}
	await(t, done)
	require.Nil(t, m.measurements)
	require.Zero(t, clock.registrations())
	before.check(t, m, [3]int{2, 1, 1}, [3]int{0, 1, 1}, [3]int{1})
	probe.complete(&probe.record, nil)
	m.handleConsumedRecord(&probe.record, clock.read())
	before.check(t, m, [3]int{2, 1, 1}, [3]int{0, 1, 1}, [3]int{1})
}

func TestFailedProbeHistory(t *testing.T) {
	for _, mirror := range []bool{false, true} {
		t.Run(fmt.Sprintf("mirror=%t", mirror), func(t *testing.T) {
			t.Run("bounds", func(t *testing.T) {
				client := newProbeClient()
				m := NewMonitorWithClients(client, "topic", client, "id", 3, time.Second, time.Minute, mirror)
				count, limit := 3, 8192
				if mirror {
					count, limit = 1, 3*8192
				}
				require.Len(t, m.measurements, count)
				for i := range m.measurements {
					history := &m.measurements[i].failed
					require.Equal(t, limit, history.limit)
					for timestamp := range limit + 1 {
						history.add(int64(timestamp))
					}
					require.Len(t, history.members, limit)
					require.Len(t, history.times, limit)
					require.True(t, history.hasCutoff)
					require.Zero(t, history.cutoff)
					require.True(t, history.excludes(0))
					require.True(t, history.excludes(-1))
				}
			})
			t.Run("only successes", func(t *testing.T) {
				client := newProbeClient()
				m := NewMonitorWithClients(client, "topic", client, "id", 3, time.Second, time.Minute, mirror)
				useManualClock(m)
				ctx, _ := startTestPublisher(t, m)
				for range 10 {
					m.publishProbeBatch(ctx)
					client.takeProbes(t, 3)
				}
				for _, state := range m.measurements {
					require.Empty(t, state.active)
					require.Nil(t, state.failed.times)
					require.Nil(t, state.failed.members)
					require.False(t, state.failed.hasCutoff)
				}
			})
			t.Run("out of order", func(t *testing.T) { testHistoryEviction(t, mirror) })
		})
	}

	t.Run("local rejection and queued expiry", func(t *testing.T) {
		client := newProbeClient()
		client.mode[1] = blockSubmission
		m := newMonitorWithClients(client, "topic", client, "id", 3, time.Second, time.Minute, false, 7)
		clock := useManualClock(m)
		before := readMeasurementCounts(t)
		ctx, _ := startTestPublisher(t, m)
		m.publishProbe(ctx, 1)
		blocked := client.takeProbes(t, 1)[1]
		m.publishProbe(ctx, 1)
		m.publishProbe(ctx, 1)
		requireReservations(t, m, 2, 1)
		history := &m.measurements[1].failed
		require.Nil(t, history.members)
		require.Nil(t, history.times)
		client.mode[1] = inlineSuccess
		clock.advance(t, 5*time.Second)
		await(t, blocked.returned)
		m.publishProbe(ctx, 1)
		client.takeProbes(t, 1) // The expired queued item has been removed.
		requireReservations(t, m, 0, 0)
		require.Len(t, history.members, 1)
		require.Equal(t, timestampHeap{wireTime(t, blocked).UnixNano()}, history.times)
		require.False(t, history.hasCutoff)
		before.check(t, m, [3]int{0, 1}, [3]int{0, 3}, [3]int{})
	})
}

func testHistoryEviction(t *testing.T, mirror bool) {
	causes := gatherFailureCauses(t)
	client := newProbeClient()
	client.mode[1] = holdCallback
	m := NewMonitorWithClients(client, "topic", client, "id", 3, time.Second, time.Minute, mirror)
	clock := useManualClock(m)
	before := readMeasurementCounts(t)
	p := m.measurementPartition(1)
	history := &m.measurements[p].failed
	history.limit = 2
	ctx, stop := startTestPublisher(t, m)

	var probes [6]capturedProbe
	start := clock.read()
	for i := range probes {
		m.publishProbe(ctx, 1)
		probes[i] = client.takeProbes(t, 1)[1]
		require.Equal(t, start.Add(time.Duration(i)), wireTime(t, probes[i]))
	}
	// A prompt success can fall behind the conservative cutoff before delivery.
	probes[2].complete(&probes[2].record, nil)
	for _, i := range []int{5, 3, 1, 4, 0} {
		probes[i].complete(&kgo.Record{}, kgo.ErrMaxBuffered)
		require.LessOrEqual(t, len(history.members), 2)
		require.Len(t, history.times, len(history.members))
		if i == 1 {
			require.Equal(t, start.UnixNano()+1, history.cutoff)
		}
	}
	require.True(t, history.hasCutoff)
	require.Equal(t, start.UnixNano()+3, history.cutoff)
	require.ElementsMatch(t, []int64{start.UnixNano() + 4, start.UnixNano() + 5}, history.times)
	for _, probe := range probes {
		m.handleConsumedRecord(&probe.record, clock.read())
	}
	before.check(t, m, [3]int{0, 1}, [3]int{0, 5}, [3]int{})

	// Only mirror destinations share the failed source's lookup and cutoff.
	var consumed [3]int
	for _, i := range []int{3, 5} {
		record := probes[i].record
		record.Partition = 2
		m.handleConsumedRecord(&record, clock.read())
	}
	if !mirror {
		consumed[2] = 2
	}
	before.check(t, m, [3]int{0, 1}, [3]int{0, 5}, consumed)
	m.publishProbe(ctx, 1)
	fresh := client.takeProbes(t, 1)[1]
	fresh.complete(&fresh.record, nil)
	m.handleConsumedRecord(&fresh.record, clock.read())
	consumed[1]++
	for _, probe := range probes {
		m.handleConsumedRecord(&probe.record, clock.read())
	}
	before.check(t, m, [3]int{0, 2}, [3]int{0, 5}, consumed)
	require.Equal(t, start.UnixNano()+3, history.cutoff)
	want := failureSnapshot{1: {callbackErrors: 5}}
	causes.check(t, m, want)
	stop()
	require.Nil(t, m.measurements)
	causes.check(t, m, want)

	other := newProbeClient()
	next := NewMonitorWithClients(other, "topic", other, "new-id", 3, time.Second, time.Minute, mirror)
	causes.check(t, next, want)
	before = readMeasurementCounts(t)
	record := probes[0].record
	next.handleConsumedRecord(&record, clock.read())
	before.check(t, next, [3]int{}, [3]int{}, [3]int{})
	record.Key = []byte("new-id")
	next.handleConsumedRecord(&record, clock.read())
	before.check(t, next, [3]int{}, [3]int{}, [3]int{0, 1})
}
