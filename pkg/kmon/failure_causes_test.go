package kmon

import (
	"maps"
	"strconv"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
)

type causeCounts struct {
	rejections, expirations, callbackErrors int
}

func (c causeCounts) total() int {
	return c.rejections + c.expirations + c.callbackErrors
}

type failureSnapshot map[int]causeCounts

// Gather only at settled barriers. The total and the breakdown are separate
// collectors, and using WithLabelValues here would create unseen causes.
func gatherFailureCauses(t *testing.T) failureSnapshot {
	t.Helper()
	const causeMetric = "kmon_produce_message_failures_by_cause_total"
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	causes := failureSnapshot{}
	totals := make(map[int]int)
	for _, family := range families {
		name := family.GetName()
		if name != causeMetric && name != produceFailureMetric {
			continue
		}
		require.Equal(t, dto.MetricType_COUNTER, family.GetType())
		for _, metric := range family.Metric {
			labels := make(map[string]string)
			for _, label := range metric.Label {
				require.NotContains(t, labels, label.GetName())
				labels[label.GetName()] = label.GetValue()
			}
			p, err := strconv.Atoi(labels["partition"])
			require.NoError(t, err)
			require.Equal(t, strconv.Itoa(p), labels["partition"])
			require.NotNil(t, metric.Counter)
			require.NotNil(t, metric.Counter.Value)
			n := int(metric.Counter.GetValue())
			require.Equal(t, float64(n), metric.Counter.GetValue())
			if name == produceFailureMetric {
				require.Len(t, labels, 1)
				totals[p] = n
				continue
			}
			require.Len(t, labels, 2)
			require.Positive(t, n, "unseen cause exported for %v", labels)
			c := causes[p]
			switch labels["cause"] {
			case "local_rejection":
				c.rejections = n
			case "expiration":
				c.expirations = n
			case "callback_error":
				c.callbackErrors = n
			default:
				require.FailNowf(t, "unexpected failure labels", "%v", labels)
			}
			causes[p] = c
		}
	}
	for p, n := range totals {
		require.Equal(t, n, causes[p].total(), "failures on label %d", p)
	}
	for p := range causes {
		require.Contains(t, totals, p)
	}
	return causes
}

func (before failureSnapshot) checkDeltas(t *testing.T, after failureSnapshot, mirror bool, deltas failureSnapshot) {
	t.Helper()
	want := maps.Clone(before)
	for p, delta := range deltas {
		if delta == (causeCounts{}) {
			continue
		}
		if mirror {
			p = 0
		}
		c := want[p]
		c.rejections += delta.rejections
		c.expirations += delta.expirations
		c.callbackErrors += delta.callbackErrors
		want[p] = c
	}
	require.Equal(t, want, after)
}

func (before failureSnapshot) check(t *testing.T, m *Monitor, deltas failureSnapshot) {
	t.Helper()
	before.checkDeltas(t, gatherFailureCauses(t), m.isMirror, deltas)
}
