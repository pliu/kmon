package kmon

import (
	"context"
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

type quantilePair struct {
	gauge     *prometheus.GaugeVec
	partition string
}

// The vectors are shared across monitors. Serialize each pair's writes and
// ownership transfer with retirement so a late refresh cannot restore it.
var (
	quantilesMu    sync.Mutex
	quantileOwners = make(map[quantilePair]*Monitor)
)

func (m *Monitor) commitQuantiles(ctx context.Context, gauge *prometheus.GaugeVec, partition string, values []int64, available bool) {
	quantilesMu.Lock()
	defer quantilesMu.Unlock()
	if m.quantilesRetired || ctx.Err() != nil {
		return
	}
	pair := quantilePair{gauge, partition}
	if !available {
		m.deleteQuantilesLocked(pair)
		return
	}
	gauge.WithLabelValues(partition, "p50").Set(float64(values[0]))
	gauge.WithLabelValues(partition, "p99").Set(float64(values[1]))
	quantileOwners[pair] = m
}

// Caller holds quantilesMu.
func (m *Monitor) deleteQuantilesLocked(pair quantilePair) {
	if quantileOwners[pair] != m {
		return
	}
	pair.gauge.DeleteLabelValues(pair.partition, "p50")
	pair.gauge.DeleteLabelValues(pair.partition, "p99")
	delete(quantileOwners, pair)
}

func (m *Monitor) retireQuantiles() {
	quantilesMu.Lock()
	defer quantilesMu.Unlock()
	if m.quantilesRetired {
		return
	}
	m.quantilesRetired = true
	for pair := range quantileOwners {
		m.deleteQuantilesLocked(pair)
	}
}

var (
	E2EMessageLatencyQuantile = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "kmon_e2e_message_latency_quantile",
			Help: "Quantile of e2e message delivery latency in milliseconds",
		},
		[]string{"partition", "quantile"},
	)
	P2BMessageLatencyQuantile = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "kmon_p2b_message_latency_quantile",
			Help: "Quantile of producer-to-broker message delivery latency in milliseconds",
		},
		[]string{"partition", "quantile"},
	)
	B2CMessageLatencyQuantile = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "kmon_b2c_message_latency_quantile",
			Help: "Quantile of broker-to-consumer message delivery latency in milliseconds",
		},
		[]string{"partition", "quantile"},
	)
	ProducerAckLatencyQuantile = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "kmon_producer_ack_quantile",
			Help: "Quantile of producer ack latency in milliseconds",
		},
		[]string{"partition", "quantile"},
	)
	ProduceMessageCount = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "kmon_produce_message_count",
			Help: "Total number of produced messages",
		},
		[]string{"partition"},
	)
	ConsumeMessageCount = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "kmon_consume_message_count",
			Help: "Total number of consumed messages",
		},
		[]string{"partition"},
	)
	ProduceMessageFailureCount = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "kmon_produce_message_failure_count",
			Help: "Total number of produce message failures",
		},
		[]string{"partition"},
	)
	ConsumeMessageFailureCount = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "kmon_consume_message_failure_count",
			Help: "Total number of consume message failures",
		},
		[]string{"partition"},
	)
)
