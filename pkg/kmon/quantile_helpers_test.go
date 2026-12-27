package kmon

import (
	"math"
	"testing"
	"time"

	"github.com/pliu/kmon/pkg/stats"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

const (
	ackMetric = "kmon_producer_ack_quantile"
	p2bMetric = "kmon_p2b_message_latency_quantile"
	b2cMetric = "kmon_b2c_message_latency_quantile"
	e2eMetric = "kmon_e2e_message_latency_quantile"

	producedMetric       = "kmon_produce_message_count"
	consumedMetric       = "kmon_consume_message_count"
	produceFailureMetric = "kmon_produce_message_failure_count"
	consumeFailureMetric = "kmon_consume_message_failure_count"
)

type latencySeries struct{ name, partition, quantile string }
type counterSeries struct{ name, partition string }
type latencyGauges map[latencySeries]float64
type messageCounters map[counterSeries]float64

func (g latencyGauges) pair(name, partition string, p50, p99 float64) {
	g[latencySeries{name, partition, "p50"}] = p50
	g[latencySeries{name, partition, "p99"}] = p99
}

// Gather both sets without creating any children, including zero-valued counters.
func gatherMeasurements(t *testing.T) (latencyGauges, messageCounters) {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	gauges, counters := latencyGauges{}, messageCounters{}
	for _, family := range families {
		name := family.GetName()
		var gauge bool
		switch name {
		case ackMetric, p2bMetric, b2cMetric, e2eMetric:
			gauge = true
		case producedMetric, consumedMetric, produceFailureMetric, consumeFailureMetric:
		default:
			continue
		}
		for _, metric := range family.Metric {
			labels := make(map[string]string)
			for _, label := range metric.Label {
				require.NotContains(t, labels, label.GetName())
				labels[label.GetName()] = label.GetValue()
			}
			require.Contains(t, labels, "partition")
			var value float64
			if gauge {
				require.Len(t, labels, 2)
				require.Contains(t, labels, "quantile")
				require.NotNil(t, metric.Gauge)
				require.NotNil(t, metric.Gauge.Value)
				key := latencySeries{name, labels["partition"], labels["quantile"]}
				require.NotContains(t, gauges, key)
				value = metric.Gauge.GetValue()
				gauges[key] = value
			} else {
				require.Len(t, labels, 1)
				require.NotNil(t, metric.Counter)
				require.NotNil(t, metric.Counter.Value)
				key := counterSeries{name, labels["partition"]}
				require.NotContains(t, counters, key)
				value = metric.Counter.GetValue()
				counters[key] = value
			}
			require.False(t, math.IsNaN(value) || math.IsInf(value, 0), "%s %v", name, labels)
		}
	}
	return gauges, counters
}

func requireMeasurements(t *testing.T, want latencyGauges, counts messageCounters) {
	t.Helper()
	gauges, counters := gatherMeasurements(t)
	require.Equal(t, want, gauges)
	require.Equal(t, counts, counters)
}

func requireRetired(t *testing.T, m *Monitor) {
	t.Helper()
	gaugesMu.Lock()
	defer gaugesMu.Unlock()
	require.True(t, m.gaugesRetired)
	for pair, owner := range quantileOwners {
		require.NotSame(t, m, owner, "retained owner for %v", pair)
	}
}

func useQuantileClock(m *Monitor) *manualClock {
	clock := useManualClock(m)
	for _, family := range []map[int]*stats.Stats{m.producerAckStats, m.p2bStats, m.b2cStats, m.e2eStats} {
		for p := range family {
			family[p] = stats.NewStatsWithClock(5*time.Second, clock)
		}
	}
	return clock
}

type controlledTicker struct {
	started chan time.Duration
	ticks   chan time.Time
	stopped chan struct{}
}

func controlTicker(source *func(time.Duration) (<-chan time.Time, func())) *controlledTicker {
	ticker := &controlledTicker{
		started: make(chan time.Duration, 1),
		ticks:   make(chan time.Time),
		stopped: make(chan struct{}),
	}
	*source = func(interval time.Duration) (<-chan time.Time, func()) {
		ticker.started <- interval
		return ticker.ticks, func() { close(ticker.stopped) }
	}
	return ticker
}

func controlQuantileTicker(m *Monitor) *controlledTicker {
	return controlTicker(&m.clock.quantileTicker)
}

func controlAgeTicker(m *Monitor) *controlledTicker {
	return controlTicker(&m.clock.ageTicker)
}

func (ticker *controlledTicker) tick(t *testing.T, now time.Time) {
	t.Helper()
	select {
	case ticker.ticks <- now:
	case <-time.After(2 * time.Second):
		require.FailNow(t, "loop did not accept tick")
	}
}
