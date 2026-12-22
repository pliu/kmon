package kmon

import (
	"strconv"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Gather without creating missing children. The expected timestamps are in
// partition order, with a single entry for a mirrored monitor.
func requireFreshness(t *testing.T, timestamps ...float64) {
	t.Helper()
	const active = "kmon_partition_active"
	const latest = "kmon_last_successful_consume_timestamp_seconds"
	want := map[string]map[string]float64{active: {}, latest: {}}
	for p, ts := range timestamps {
		want[active][strconv.Itoa(p)] = 1
		want[latest][strconv.Itoa(p)] = ts
	}
	got := map[string]map[string]float64{active: {}, latest: {}}
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	for _, family := range families {
		values, ok := got[family.GetName()]
		if !ok {
			continue
		}
		for _, metric := range family.Metric {
			require.Len(t, metric.Label, 1)
			require.Equal(t, "partition", metric.Label[0].GetName())
			require.NotNil(t, metric.Gauge)
			require.NotNil(t, metric.Gauge.Value)
			values[metric.Label[0].GetValue()] = metric.Gauge.GetValue()
		}
	}
	require.Equal(t, want, got)
}

func TestConsumeFreshness(t *testing.T) {
	client := newProbeClient()
	client.holdCallbacks()
	m := NewMonitorWithClients(client, "topic", client, "id", 2, time.Hour, 5*time.Second, false)
	clock := useQuantileClock(m)
	requireFreshness(t)
	ctx, stop := startTestPublisher(t, m)
	requireFreshness(t, 0, 0)

	fetchBeforeAck := func() capturedProbe {
		t.Helper()
		m.publishProbe(ctx, 1)
		probe := await(t, client.probes)
		clock.advance(t, 250*time.Millisecond)
		probe.record.Timestamp = clock.Now()
		m.handleConsumedRecord(&probe.record, clock.Now())
		return probe
	}
	failed := fetchBeforeAck()
	failed.complete(&failed.record, kgo.ErrMaxBuffered)
	m.handleConsumedRecord(&failed.record, clock.Now())
	first, second := fetchBeforeAck(), fetchBeforeAck()
	requireFreshness(t, 0, 0)
	clock.advance(t, time.Second)
	second.complete(&second.record, nil)
	requireFreshness(t, 0, 1_700_000_000.75)
	first.complete(&first.record, nil)
	m.refreshQuantiles(ctx)
	requireFreshness(t, 0, 1_700_000_000.75)

	clock.advance(t, 6*time.Second)
	m.refreshQuantiles(ctx)
	require.Zero(t, m.e2eStats[1].Len())
	requireFreshness(t, 0, 1_700_000_000.75)
	recovered := fetchBeforeAck()
	recovered.complete(&recovered.record, nil)
	requireFreshness(t, 0, 1_700_000_008)
	stop()
	requireFreshness(t)
}

func TestFreshnessOwnership(t *testing.T) {
	old := NewMonitorWithClients(nil, "topic", nil, "old", 2, time.Hour, time.Minute, false)
	_, stopOld := startTestPublisher(t, old)
	record := &kgo.Record{Key: []byte("old"), Value: []byte("1000")}
	old.handleConsumedRecord(record, time.Unix(42, 0))
	requireFreshness(t, 42, 0)

	next := NewMonitorWithClients(nil, "topic", nil, "new", 1, time.Hour, time.Minute, false)
	_, stopNext := startTestPublisher(t, next)
	old.handleConsumedRecord(record, time.Unix(43, 0))
	requireFreshness(t, 0, 0)
	stopOld()
	requireFreshness(t, 0)
	stopNext()
	requireFreshness(t)
}
