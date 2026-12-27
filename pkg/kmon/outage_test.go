package kmon

import (
	"bytes"
	"context"
	"slices"
	"testing"
	"time"

	"github.com/pliu/kmon/pkg/stats"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
)

const outageInterval = 10 * time.Millisecond

type outageRun struct {
	ctx        context.Context
	monitor    *Monitor
	client     *outageClient
	clock      *manualClock
	held       []capturedProbe
	peak       [3]int
	rejections int
}

func startOutage(t *testing.T, capacity, limit int) *outageRun {
	t.Helper()
	const window = 5 * time.Minute
	client := newOutageClient(capacity)
	m := newMonitorWithClients(client, "source", client, "outage-id", 3, outageInterval, window, false, capacity)
	require.Equal(t, limit, m.partitionLimit)
	require.Equal(t, 5*time.Second, probeDeliveryBudget)
	manual := useManualClock(m)
	for _, family := range []map[int]*stats.Stats{m.producerAckStats, m.p2bStats, m.b2cStats, m.e2eStats} {
		for p := range family {
			family[p] = stats.NewStatsWithClock(window, manual)
		}
	}

	client.holdCallbacks()
	ctx := client.startTestConsumer(t, m)
	return &outageRun{ctx: ctx, monitor: m, client: client, clock: manual}
}

func (r *outageRun) reservations() [3]int {
	r.monitor.mu.Lock()
	defer r.monitor.mu.Unlock()
	var current [3]int
	for p, pub := range r.monitor.publishers {
		current[p] = len(pub.pending)
		r.peak[p] = max(r.peak[p], current[p])
	}
	return current
}

func (r *outageRun) round(t *testing.T, stalled bool) {
	t.Helper()
	sent := r.clock.read()
	limit := r.monitor.partitionLimit
	wantMiddle, rejected := 1, 0
	if stalled {
		wantMiddle = min(len(r.held)+1, limit)
		if len(r.held) == limit {
			rejected = 1
		}
	}
	// No deadlines or callbacks run during admission. Any failure here
	// is a local rejection, and pending includes queued and blocked work.
	failures := ProduceMessageFailureCount.WithLabelValues("1")
	before := readCounter(t, failures)
	runPromptly(t, func() { r.monitor.publishProbeBatch(r.ctx) })
	delta := readCounter(t, failures) - before
	require.Equal(t, rejected, delta, "local rejection at %v", sent)
	r.rejections += delta
	require.Equal(t, [3]int{1, wantMiddle, 1}, r.reservations())

	probes := r.client.takeProbes(t, 3-rejected)
	healthy := make([]capturedProbe, 0, 3)
	for p := range 3 {
		if p == 1 && rejected == 1 {
			continue
		}
		probe, ok := probes[p]
		require.True(t, ok, "missing submission for partition %d at %v", p, sent)
		await(t, probe.returned)
		require.Equal(t, "source", probe.record.Topic)
		require.Equal(t, "outage-id", string(probe.record.Key))
		require.Equal(t, sent, wireTime(t, probe))
		if p == 1 && stalled {
			deadline, ok := probe.ctx.Deadline()
			require.True(t, ok)
			require.Equal(t, sent.Add(5*time.Second), deadline)
			r.held = append(r.held, probe)
		} else {
			healthy = append(healthy, probe)
		}
	}

	r.clock.advance(t, 2*time.Millisecond)
	for _, probe := range healthy {
		probe.complete(&probe.record, nil)
	}
	r.clock.advance(t, time.Millisecond)
	r.fetch(t, healthy)
	r.clock.advance(t, outageInterval-3*time.Millisecond)
}

func (r *outageRun) fetch(t *testing.T, probes []capturedProbe) {
	t.Helper()
	records := make([]*kgo.Record, len(probes))
	for i, probe := range probes {
		record := probe.record
		record.Key = bytes.Clone(record.Key)
		record.Value = bytes.Clone(record.Value)
		record.Timestamp = wireTime(t, probe).Add(time.Millisecond)
		records[i] = &record
	}
	r.client.deliver(t, "source", records)
}

type outageSnapshot struct {
	counts       measurementCounts
	causes       failureSnapshot
	acknowledged [3]int
	samples      [3][4]int
}

func (r *outageRun) snapshot(t *testing.T) outageSnapshot {
	t.Helper()
	s := outageSnapshot{counts: readMeasurementCounts(t), causes: gatherFailureCauses(t)}
	m := r.monitor
	for p, counts := range r.client.snapshot().partition {
		s.acknowledged[p] = counts.acknowledged
		for i, family := range []struct {
			name  string
			stats *stats.Stats
			ms    int64
		}{
			{"ack", m.producerAckStats[p], 2},
			{"producer to broker", m.p2bStats[p], 1},
			{"broker to consumer", m.b2cStats[p], 2},
			{"end to end", m.e2eStats[p], 3},
		} {
			values := family.stats.Values()
			s.samples[p][i] = len(values)
			if bad := slices.IndexFunc(values, func(ms int64) bool { return ms != family.ms }); bad >= 0 {
				require.FailNowf(t, "unexpected latency", "partition %d, %s: got %d ms, want %d ms", p, family.name, values[bad], family.ms)
			}
		}
	}
	return s
}

func (r *outageRun) checkProgress(t *testing.T, before outageSnapshot, successes [3]int, failures causeCounts) outageSnapshot {
	t.Helper()
	after := r.snapshot(t)
	before.causes.checkDeltas(t, after.causes, false, failureSnapshot{1: failures})
	before.counts.produce.checkDeltas(t, after.counts.produce, successes, [3]int{0, failures.total()})
	before.counts.checkConsumeDeltas(t, after.counts, successes, [3]int{})
	for p, n := range successes {
		require.Equal(t, n, after.acknowledged[p]-before.acknowledged[p], "callbacks on %d", p)
		for i, count := range after.samples[p] {
			require.Equal(t, n, count-before.samples[p][i], "samples on %d, family %d", p, i)
		}
	}
	return after
}

func (r *outageRun) checkStall(t *testing.T, rounds int) {
	t.Helper()
	limit := r.monitor.partitionLimit
	require.Len(t, r.held, limit)
	require.Equal(t, [3]int{0, limit, 0}, r.reservations())
	require.Equal(t, [3]int{1, limit, 1}, r.peak)
	buffer := r.client.snapshot()
	require.Zero(t, buffer.waits)
	require.Less(t, buffer.total.peak, r.client.capacity)
	require.Equal(t, bufferCounts{
		accepted: 2*rounds + limit, outstanding: limit, peak: limit + 2,
		callbacks: 2 * rounds, acknowledged: 2 * rounds,
	}, buffer.total)
	for p, b := range buffer.partition {
		if p == 1 {
			require.Equal(t, bufferCounts{accepted: limit, outstanding: limit, peak: limit}, b)
		} else {
			require.Equal(t, bufferCounts{accepted: rounds, peak: 1, callbacks: rounds, acknowledged: rounds}, b)
		}
	}
}

func (r *outageRun) recover(t *testing.T, before outageSnapshot, rounds int) {
	t.Helper()
	for _, probe := range r.held {
		require.ErrorIs(t, probe.ctx.Err(), context.DeadlineExceeded)
	}
	r.fetch(t, r.held)
	require.Equal(t, before, r.snapshot(t))
	for i, probe := range r.held {
		var err error
		if i%2 == 1 {
			err = kgo.ErrMaxBuffered
		}
		probe.complete(&probe.record, err)
		require.Equal(t, before, r.snapshot(t))
		left := len(r.held) - i - 1
		require.Equal(t, [3]int{0, left, 0}, r.reservations())
		buffer := r.client.snapshot()
		require.Equal(t, left, buffer.partition[1].outstanding)
		require.Equal(t, left, buffer.total.outstanding)
		if i == 0 {
			probe.complete(&probe.record, kgo.ErrMaxBuffered)
			require.Equal(t, before, r.snapshot(t))
			require.Equal(t, [3]int{0, left, 0}, r.reservations())
			require.Equal(t, left, r.client.snapshot().total.outstanding)
		}
	}
	require.Equal(t, len(r.held)+1, r.client.snapshot().partition[1].callbacks)
	require.Equal(t, before, r.snapshot(t))
	r.fetch(t, r.held)
	require.Equal(t, before, r.snapshot(t))

	for range rounds {
		r.round(t, false)
	}
	after := r.checkProgress(t, before, [3]int{rounds, rounds, rounds}, causeCounts{})
	r.fetch(t, r.held[:1])
	require.Equal(t, after, r.snapshot(t))
	require.Equal(t, [3]int{}, r.reservations())
	buffer := r.client.snapshot()
	require.Zero(t, buffer.total.outstanding)
	require.Zero(t, buffer.waits)
	require.Less(t, buffer.total.peak, r.client.capacity)
}

func TestProbeOutage(t *testing.T) {
	require.Equal(t, 10_000, defaultProbeCapacity(3))
	r := startOutage(t, defaultProbeCapacity(3), 64)
	start := r.snapshot(t)
	previous := start
	admitted := r.clock.read() // The first round's probe on partition 1 is never released.
	for block := 1; block <= 12; block++ {
		t.Logf("checking rounds %d–%d", (block-1)*1000+1, block*1000)
		for range 1000 {
			r.round(t, true)
		}
		failures := causeCounts{rejections: 1000}
		if block == 1 {
			failures = causeCounts{rejections: 936, expirations: 64}
		}
		previous = r.checkProgress(t, previous, [3]int{1000, 0, 1000}, failures)
		r.checkStall(t, block*1000)
		refreshProbeAges(r.ctx, r.monitor)
		requireProbeAges(t, 0, r.clock.read().Sub(admitted).Seconds(), 0)
	}
	failures := previous.counts.produce.failure[1] - start.counts.produce.failure[1]
	require.Equal(t, 11_936, r.rejections)
	start.causes.checkDeltas(t, previous.causes, false, failureSnapshot{1: {rejections: 11_936, expirations: 64}})
	require.Equal(t, 12_000, failures)
	r.recover(t, previous, 100)
	refreshProbeAges(r.ctx, r.monitor)
	requireProbeAges(t, 0, 0, 0)
}

func TestFiveSlotOutage(t *testing.T) {
	r := startOutage(t, 5, 1)
	start := r.snapshot(t)
	for range 26 {
		r.round(t, true)
	}
	beforeExpiry := r.checkProgress(t, start, [3]int{26, 0, 26}, causeCounts{rejections: 25})
	require.Equal(t, 25, r.rejections)
	r.checkStall(t, 26)
	require.NoError(t, r.held[0].ctx.Err())
	r.clock.advance(t, 5*time.Second-26*outageInterval)
	expired := r.checkProgress(t, beforeExpiry, [3]int{}, causeCounts{expirations: 1})
	start.causes.checkDeltas(t, expired.causes, false, failureSnapshot{1: {rejections: 25, expirations: 1}})
	require.Equal(t, 26, expired.counts.produce.failure[1]-start.counts.produce.failure[1])
	r.checkStall(t, 26)
	r.recover(t, expired, 1)
}
