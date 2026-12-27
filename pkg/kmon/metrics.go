package kmon

import (
	"context"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

type quantilePair struct {
	gauge     *prometheus.GaugeVec
	partition string
}

type brokerOwner struct {
	monitor *Monitor
	broker  string
}

// Serialize ownership transfers and retirement across monitors sharing labels.
var (
	gaugesMu        sync.Mutex
	presenceOwner   *Monitor
	brokerOwners    = make(map[string]brokerOwner)
	quantileOwners  = make(map[quantilePair]*Monitor)
	freshnessOwners = make(map[string]*Monitor)
)

// Only managed monitors claim presence, before the launch goroutine runs.
func (k *KMon) publishMonitor(ctx context.Context, m *Monitor) {
	gaugesMu.Lock()
	defer gaugesMu.Unlock()
	k.monitor.Store(m)
	if !m.gaugesRetired && ctx.Err() == nil {
		presenceOwner = m
		monitorPresent.Set(1)
	}
}

func (k *KMon) publishPlacement(m *Monitor, desired map[string]string) {
	gaugesMu.Lock()
	defer gaugesMu.Unlock()
	if k.rootCtx.Err() != nil || k.currentMonitor() != m || m.gaugesRetired {
		return
	}
	// Remove obsolete pairs first so a scrape cannot see two brokers for a partition.
	for partition, old := range brokerOwners {
		if desired[partition] != old.broker {
			partitionBrokerInfo.DeleteLabelValues(partition, old.broker)
			delete(brokerOwners, partition)
		}
	}
	for partition, broker := range desired {
		old, exists := brokerOwners[partition]
		if !exists {
			partitionBrokerInfo.WithLabelValues(partition, broker).Set(1)
		}
		if old.monitor != m {
			brokerOwners[partition] = brokerOwner{m, broker}
		}
	}
}

// Run before starting any workers, including those sending warmup probes.
func (m *Monitor) startFreshness(ctx context.Context) {
	gaugesMu.Lock()
	defer gaugesMu.Unlock()
	if m.gaugesRetired || ctx.Err() != nil {
		return
	}
	for p := range m.measurements {
		label := m.partitionLabel(p)
		// Each monitor caches its own gauge. Detach the previous child so
		// late observations can never update a replacement's timestamp.
		LastSuccessfulConsumeTimestampSeconds.DeleteLabelValues(label)
		m.measurements[p].consumeGauge = LastSuccessfulConsumeTimestampSeconds.WithLabelValues(label)
		PartitionActive.WithLabelValues(label).Set(1)
		oldestOutstandingProbeAge.WithLabelValues(label).Set(0)
		freshnessOwners[label] = m
	}
}

// Ages are computed beforehand because Monitor.mu must never be taken while
// holding gaugesMu. A replacement can therefore start before this commit, so
// skip every label it has claimed.
func (m *Monitor) commitProbeAges(ctx context.Context, ages []time.Duration) {
	labels := make([]string, len(ages))
	for p := range ages {
		labels[p] = m.partitionLabel(p)
	}
	gaugesMu.Lock()
	defer gaugesMu.Unlock()
	if m.gaugesRetired || ctx.Err() != nil {
		return
	}
	for p, label := range labels {
		if freshnessOwners[label] == m {
			oldestOutstandingProbeAge.WithLabelValues(label).Set(ages[p].Seconds())
		}
	}
}

func (m *Monitor) commitQuantiles(ctx context.Context, gauge *prometheus.GaugeVec, partition string, values []int64, available bool) {
	gaugesMu.Lock()
	defer gaugesMu.Unlock()
	if m.gaugesRetired || ctx.Err() != nil {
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

// Caller holds gaugesMu.
func (m *Monitor) deleteQuantilesLocked(pair quantilePair) {
	if quantileOwners[pair] != m {
		return
	}
	pair.gauge.DeleteLabelValues(pair.partition, "p50")
	pair.gauge.DeleteLabelValues(pair.partition, "p99")
	delete(quantileOwners, pair)
}

func (m *Monitor) retireGauges() {
	gaugesMu.Lock()
	defer gaugesMu.Unlock()
	if m.gaugesRetired {
		return
	}
	m.gaugesRetired = true
	if presenceOwner == m {
		presenceOwner = nil
		monitorPresent.Set(0)
	}
	for partition, owner := range brokerOwners {
		if owner.monitor == m {
			partitionBrokerInfo.DeleteLabelValues(partition, owner.broker)
			delete(brokerOwners, partition)
		}
	}
	for pair := range quantileOwners {
		m.deleteQuantilesLocked(pair)
	}
	for label, owner := range freshnessOwners {
		if owner == m {
			PartitionActive.DeleteLabelValues(label)
			LastSuccessfulConsumeTimestampSeconds.DeleteLabelValues(label)
			oldestOutstandingProbeAge.DeleteLabelValues(label)
			delete(freshnessOwners, label)
		}
	}
}

var (
	partitionBrokerInfo = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "kmon_partition_broker_info",
			Help: "1 for the last confirmed sole replica of an ordinary monitor partition",
		},
		[]string{"partition", "broker_id"},
	)
	monitorPresent = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "kmon_monitor_present",
		Help: "1 while a managed monitor is installed, including warmup and stalls",
	})
	reconciliationFailures = promauto.NewCounter(prometheus.CounterOpts{
		Name: "kmon_reconciliation_failures_total",
		Help: "Total number of failed topic reconciliation passes",
	})
	lastSuccessfulReconciliation = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "kmon_last_successful_reconciliation_timestamp_seconds",
		Help: "Unix time in seconds of the last successful topic reconciliation, or 0 before the first success",
	})
	samplePeriod = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "kmon_sample_period_seconds",
		Help: "Configured time in seconds between probe batches",
	})
	sampleBatches = promauto.NewCounter(prometheus.CounterOpts{
		Name: "kmon_sample_batches_total",
		Help: "Total number of scheduled probe batches that finished admission on every partition",
	})
	missedSampleBatches = promauto.NewCounter(prometheus.CounterOpts{
		Name: "kmon_missed_sample_batches_total",
		Help: "Total number of batch intervals the local sampler skipped without attempting any probe",
	})
	PartitionActive = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "kmon_partition_active",
			Help: "1 while the current monitor expects probes on this partition, including warmup",
		},
		[]string{"partition"},
	)
	LastSuccessfulConsumeTimestampSeconds = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "kmon_last_successful_consume_timestamp_seconds",
			Help: "Unix time in seconds of the latest eligible consume, or 0 before the first success",
		},
		[]string{"partition"},
	)
	oldestOutstandingProbeAge = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "kmon_oldest_outstanding_probe_age_seconds",
			Help: "Seconds since admission of the oldest probe still holding producer capacity, or 0 when there is none",
		},
		[]string{"partition"},
	)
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
	produceMessageFailuresByCause = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "kmon_produce_message_failures_by_cause_total",
			Help: "Total number of produce message failures by cause",
		},
		[]string{"partition", "cause"},
	)
	ConsumeMessageFailureCount = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "kmon_consume_message_failure_count",
			Help: "Total number of consume message failures",
		},
		[]string{"partition"},
	)
)
