package kmon

import (
	"fmt"
	"testing"
	"time"

	"github.com/pliu/go-utils/stats"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Benchmarks exercise the stats patterns kmon uses on its hot paths:
// three Stats.Add calls per consumed record (p2b/b2c/e2e) and periodic
// Percentile([50, 99]) reads for Prometheus quantiles.

const (
	benchPartitions = 3
	benchWindow     = 5 * time.Minute
)

func newBenchMonitor() *Monitor {
	return NewMonitorWithClients(
		&MockKgoClient{},
		"bench-topic",
		&MockKgoClient{},
		"bench-uuid",
		benchPartitions,
		time.Millisecond,
		benchWindow,
		false,
	)
}

// BenchmarkHandleConsumedRecord measures the per-record consume path that
// parses the probe timestamp and records three latency samples.
func BenchmarkHandleConsumedRecord(b *testing.B) {
	m := newBenchMonitor()
	now := time.Now()
	records := make([]*kgo.Record, benchPartitions)
	for p := range benchPartitions {
		records[p] = &kgo.Record{
			Key:       []byte(m.instanceUUID),
			Value:     fmt.Appendf(nil, "%d", now.Add(-time.Millisecond).UnixNano()),
			Partition: int32(p),
			Timestamp: now,
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		m.handleConsumedRecord(records[i%benchPartitions], now)
	}
}

// BenchmarkStatsAddAsUsedByKmon isolates the three sliding-window Adds that
// handleConsumedRecord performs for each of p2b, b2c, and e2e.
func BenchmarkStatsAddAsUsedByKmon(b *testing.B) {
	p2b := stats.NewStats(benchWindow)
	b2c := stats.NewStats(benchWindow)
	e2e := stats.NewStats(benchWindow)

	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		v := int64(i % 1000)
		b2c.Add(v)
		e2e.Add(v + 1)
		p2b.Add(v + 2)
	}
}

// BenchmarkStatsPercentileAsUsedByKmon measures the quantile read used by
// updateQuantiles (p50 and p99) against a pre-filled window.
func BenchmarkStatsPercentileAsUsedByKmon(b *testing.B) {
	for _, n := range []int{100, 10_000, 100_000} {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			s := stats.NewStats(benchWindow)
			for i := range n {
				s.Add(int64(i % 1000))
			}
			ps := []float64{50, 99}

			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				s.Percentile(ps)
			}
		})
	}
}

// BenchmarkUpdateQuantiles measures publishing p50/p99 for all four latency
// series across every partition, matching updateQuantilesLoop.
func BenchmarkUpdateQuantiles(b *testing.B) {
	m := newBenchMonitor()
	// Seed each series so Percentile has data (same shape as a warm monitor).
	for p := range benchPartitions {
		for i := range 1000 {
			v := int64(i % 500)
			m.p2bStats[p].Add(v)
			m.b2cStats[p].Add(v + 1)
			m.e2eStats[p].Add(v + 2)
			m.producerAckStats[p].Add(v + 3)
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		for partition := range benchPartitions {
			label := m.partitionLabel(partition)
			m.updateQuantiles(m.e2eStats[partition], E2EMessageLatencyQuantile, label)
			m.updateQuantiles(m.p2bStats[partition], P2BMessageLatencyQuantile, label)
			m.updateQuantiles(m.b2cStats[partition], B2CMessageLatencyQuantile, label)
			m.updateQuantiles(m.producerAckStats[partition], ProducerAckLatencyQuantile, label)
		}
	}
}
