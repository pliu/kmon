package kmon

import (
	"context"
	"maps"
	"strconv"
	"testing"
	"time"

	"github.com/pliu/kmon/internal/stats"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestQuantileRefresh(t *testing.T) {
	t.Run("one stalled partition", testPartitionExpiry)
	for _, metric := range []string{ackMetric, p2bMetric, b2cMetric, e2eMetric} {
		t.Run(metric, func(t *testing.T) { testFamilyExpiry(t, metric) })
	}
	t.Run("acknowledgements continue", func(t *testing.T) { testConsumeExpiry(t, false) })
	t.Run("mirror", func(t *testing.T) { testConsumeExpiry(t, true) })
}

type refreshRun struct {
	m      *Monitor
	client *probeClient
	ctx    context.Context
	clock  *manualClock
	counts messageCounters
}

func startRefreshRun(t *testing.T, mirror bool) *refreshRun {
	t.Helper()
	client := newProbeClient()
	client.holdCallbacks()
	m := NewMonitorWithClients(client, "source", client, "refresh-id", 3, time.Hour, 5*time.Second, mirror)
	m.pollDelay = func(ctx context.Context, _ time.Duration) error { return ctx.Err() }
	clock := useQuantileClock(m)
	_, counts := gatherMeasurements(t)
	// Registered first so the consumer and publisher have stopped before gathering.
	t.Cleanup(func() { requireMeasurements(t, latencyGauges{}, counts) })
	ctx := client.startTestConsumer(t, m)
	r := &refreshRun{m, client, ctx, clock, counts}

	// Establish positive failure counters without adding any samples.
	var failures []kgo.FetchPartition
	for p := range 3 {
		probe := r.send(t, p)
		probe.complete(&probe.record, kgo.ErrMaxBuffered)
		failures = append(failures, kgo.FetchPartition{Partition: int32(p), Err: kerr.RequestTimedOut})
		label := strconv.Itoa(p)
		if mirror {
			label = "0"
		}
		counts[counterSeries{produceFailureMetric, label}]++
		counts[counterSeries{consumeFailureMetric, label}]++
	}
	failures = append(failures, kgo.FetchPartition{Partition: -1, Err: kerr.RequestTimedOut})
	errorLabel := "-1"
	if mirror {
		errorLabel = "0"
	}
	counts[counterSeries{consumeFailureMetric, errorLabel}]++
	client.sendFetches(t, kgo.Fetches{namedFetch("source", failures...)})
	await(t, client.polling)
	requireMeasurements(t, latencyGauges{}, counts)
	return r
}

func (r *refreshRun) advanceTo(t *testing.T, at time.Time) {
	t.Helper()
	by := at.Sub(r.clock.Now())
	require.GreaterOrEqual(t, by, time.Duration(0))
	r.clock.advance(t, by)
}

func (r *refreshRun) send(t *testing.T, target int) capturedProbe {
	t.Helper()
	r.m.publishProbe(r.ctx, target)
	probe := await(t, r.client.probes)
	await(t, probe.returned)
	require.Equal(t, int32(target), probe.record.Partition)
	require.Equal(t, "refresh-id", string(probe.record.Key))
	return probe
}

func (r *refreshRun) deliver(t *testing.T, probe capturedProbe, brokerDelay time.Duration) {
	t.Helper()
	record := probe.record
	record.Timestamp = wireTime(t, probe).Add(brokerDelay)
	if r.m.isMirror {
		record.Partition = 9
	}
	r.client.deliver(t, "source", []*kgo.Record{&record})
}

func (r *refreshRun) refresh(t *testing.T, want latencyGauges) {
	t.Helper()
	r.m.refreshQuantiles(r.ctx)
	requireMeasurements(t, want, r.counts)
}

// For samples 1, 2, ... inserted at successive ticks, the last six are
// live, including the sample exactly five seconds old.
var increasingRanks = []struct{ p50, p99 float64 }{
	{1, 1}, {1, 1}, {2, 2}, {2, 3}, {3, 4}, {3, 5}, {4, 6}, {5, 7}, {6, 8},
}

func testPartitionExpiry(t *testing.T) {
	r := startRefreshRun(t, false)
	zero := r.clock.Now().Add(2 * time.Second)
	r.refresh(t, latencyGauges{})
	r.advanceTo(t, zero.Add(-time.Second))
	r.refresh(t, latencyGauges{})

	var late capturedProbe
	previous := latencyGauges{}
	for second, rank := range increasingRanks {
		tick := zero.Add(time.Duration(second) * time.Second)
		// Schedule sends before the tick so all four insertions occur at the tick.
		var middle capturedProbe
		brokerDelay := 10 * time.Millisecond
		if second == 8 {
			brokerDelay = 20 * time.Millisecond
		}
		if second == 0 || second == 8 {
			r.advanceTo(t, tick.Add(-4*brokerDelay))
			middle = r.send(t, 1)
		}
		n := time.Duration(second+1) * time.Millisecond
		r.advanceTo(t, tick.Add(-3*n))
		peer := r.send(t, 2)
		r.advanceTo(t, tick)
		switch second {
		case 0, 8:
			middle.complete(&middle.record, nil)
			r.deliver(t, middle, brokerDelay)
			r.counts[counterSeries{producedMetric, "1"}]++
			r.counts[counterSeries{consumedMetric, "1"}]++
		case 1:
			late = r.send(t, 1)
		case 6:
			require.ErrorIs(t, late.ctx.Err(), context.DeadlineExceeded)
			r.counts[counterSeries{produceFailureMetric, "1"}]++
		}

		peer.complete(&peer.record, nil)
		r.deliver(t, peer, n)
		immediate := r.send(t, 0)
		immediate.complete(&immediate.record, nil)
		r.deliver(t, immediate, 0)
		for _, label := range []string{"0", "2"} {
			r.counts[counterSeries{producedMetric, label}]++
			r.counts[counterSeries{consumedMetric, label}]++
		}

		want := latencyGauges{}
		for _, name := range []string{ackMetric, p2bMetric, b2cMetric, e2eMetric} {
			want.pair(name, "0", 0, 0)
		}
		want.pair(ackMetric, "2", 3*rank.p50, 3*rank.p99)
		want.pair(p2bMetric, "2", rank.p50, rank.p99)
		want.pair(b2cMetric, "2", 2*rank.p50, 2*rank.p99)
		want.pair(e2eMetric, "2", 3*rank.p50, 3*rank.p99)
		if second <= 5 || second == 8 {
			scale := 1.0
			if second == 8 {
				scale = 2
			}
			want.pair(ackMetric, "1", 40*scale, 40*scale)
			want.pair(p2bMetric, "1", 10*scale, 10*scale)
			want.pair(b2cMetric, "1", 30*scale, 30*scale)
			want.pair(e2eMetric, "1", 40*scale, 40*scale)
		}

		requireMeasurements(t, previous, r.counts)
		r.refresh(t, want)
		previous = want
		if second == 6 {
			late.complete(&late.record, nil)
			r.deliver(t, late, time.Millisecond)
			requireMeasurements(t, want, r.counts)
		}
	}
	require.Equal(t, "refresh-id", r.m.instanceUUID)
}

func testFamilyExpiry(t *testing.T, expiring string) {
	m := NewMonitorWithClients(nil, "source", nil, "family", 1, time.Hour, 5*time.Second, false)
	clock := useQuantileClock(m)
	t.Cleanup(m.retireQuantiles)
	_, counts := gatherMeasurements(t)
	windows := map[string]*stats.Stats{
		ackMetric: m.producerAckStats[0], p2bMetric: m.p2bStats[0],
		b2cMetric: m.b2cStats[0], e2eMetric: m.e2eStats[0],
	}
	for _, sample := range []int64{1, 2, 3, 4, 9} {
		windows[expiring].Add(sample)
	}

	others := map[string]int64{ackMetric: 11, p2bMetric: -2, b2cMetric: 7, e2eMetric: 5}
	delete(others, expiring)
	remaining := latencyGauges{}
	for name, sample := range others {
		remaining.pair(name, "0", float64(sample), float64(sample))
	}
	all := maps.Clone(remaining)
	all.pair(expiring, "0", 3, 4)
	ctx := context.Background()
	for second := 0; second <= 6; second++ {
		if second > 0 {
			clock.advance(t, time.Second)
		}
		for name, sample := range others {
			windows[name].Add(sample)
		}
		m.refreshQuantiles(ctx)
		if second < 6 {
			requireMeasurements(t, all, counts)
		} else {
			requireMeasurements(t, remaining, counts)
		}
	}
	quantilesMu.Lock()
	owners := len(quantileOwners)
	quantilesMu.Unlock()
	require.Equal(t, 3, owners)

	clock.advance(t, time.Second)
	windows[expiring].Add(13)
	all.pair(expiring, "0", 13, 13)
	m.refreshQuantiles(ctx)
	requireMeasurements(t, all, counts)
}

func testConsumeExpiry(t *testing.T, mirror bool) {
	r := startRefreshRun(t, mirror)
	label := "1"
	if mirror {
		label = "0"
	}
	zero := r.clock.Now().Add(time.Second)
	for second, rank := range increasingRanks {
		if mirror && second == 8 {
			break
		}
		tick := zero.Add(time.Duration(second) * time.Second)
		r.advanceTo(t, tick.Add(-time.Duration(second+1)*time.Millisecond))
		target := 1
		if mirror {
			target += second % 2
		}
		probe := r.send(t, target)
		r.advanceTo(t, tick)
		probe.complete(&probe.record, nil)
		r.counts[counterSeries{producedMetric, label}]++
		if second == 0 || second == 8 {
			r.deliver(t, probe, -2*time.Millisecond)
			r.counts[counterSeries{consumedMetric, label}]++
		}

		want := latencyGauges{}
		want.pair(ackMetric, label, rank.p50, rank.p99)
		if second <= 5 || second == 8 {
			e2e := 1.0
			if second == 8 {
				e2e = 9
			}
			want.pair(p2bMetric, label, -2, -2)
			want.pair(b2cMetric, label, e2e+2, e2e+2)
			want.pair(e2eMetric, label, e2e, e2e)
		}
		r.refresh(t, want)
	}
	if !mirror {
		return
	}

	// Stop acknowledgements too. Samples 4 through 8 remain at second 8.
	for _, rank := range [][2]float64{{6, 7}, {6, 7}, {7, 7}, {7, 7}, {8, 8}} {
		r.clock.advance(t, time.Second)
		want := latencyGauges{}
		want.pair(ackMetric, "0", rank[0], rank[1])
		r.refresh(t, want)
	}
	r.clock.advance(t, time.Second)
	r.refresh(t, latencyGauges{})

	r.clock.advance(t, time.Second-20*time.Millisecond)
	probe := r.send(t, 2)
	r.clock.advance(t, 20*time.Millisecond)
	probe.complete(&probe.record, nil)
	r.deliver(t, probe, 3*time.Millisecond)
	r.counts[counterSeries{producedMetric, "0"}]++
	r.counts[counterSeries{consumedMetric, "0"}]++
	requireMeasurements(t, latencyGauges{}, r.counts)
	want := latencyGauges{}
	want.pair(ackMetric, "0", 20, 20)
	want.pair(p2bMetric, "0", 3, 3)
	want.pair(b2cMetric, "0", 17, 17)
	want.pair(e2eMetric, "0", 20, 20)
	r.refresh(t, want)
}
