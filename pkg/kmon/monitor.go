package kmon

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/phuslu/log"
	"github.com/pliu/kmon/internal/stats"
	"github.com/pliu/kmon/pkg/clients"
	"github.com/pliu/kmon/pkg/config"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
)

type Monitor struct {
	producerClient   clients.KgoClient
	producerTopic    string
	consumerClient   clients.KgoClient
	consumerFactory  func() (clients.KgoClient, error)
	consumerTopic    string
	instanceUUID     string
	partitions       int
	probePolicy      probePolicy
	p2bStats         map[int]*stats.Stats
	b2cStats         map[int]*stats.Stats
	e2eStats         map[int]*stats.Stats
	producerAckStats map[int]*stats.Stats
	sampleFrequency  time.Duration
	isMirror         bool
	clock            monitorClock

	incident        atomic.Pointer[staleIncident]
	incidentLogger  *log.Logger
	observeIncident func(staleIncident)
	wakeManager     func()
	pollDelay       func(context.Context, time.Duration) error

	mu           sync.Mutex
	parent       context.Context
	stopping     bool
	publishers   []partitionPublisher
	measurements []probeMeasurements
	work         sync.WaitGroup
}

type monitorClock struct {
	now         func() time.Time
	warmupTimer func(time.Duration) *time.Timer
	schedule    func(context.Context, time.Time, func()) (context.Context, context.CancelFunc, func() bool)
}

func scheduleDeadline(parent context.Context, deadline time.Time, notify func()) (context.Context, context.CancelFunc, func() bool) {
	ctx, cancel := context.WithDeadline(parent, deadline)
	return ctx, cancel, context.AfterFunc(ctx, notify)
}

func NewMonitorWithClients(producerClient clients.KgoClient, producerTopic string, consumerClient clients.KgoClient, instanceUUID string, partitions int, sampleFrequency time.Duration, statsWindow time.Duration, isMirror bool) *Monitor {
	return newMonitorWithClients(producerClient, producerTopic, consumerClient, instanceUUID, partitions, sampleFrequency, statsWindow, isMirror, defaultProbeCapacity(partitions))
}

func newMonitorWithClients(producerClient clients.KgoClient, producerTopic string, consumerClient clients.KgoClient, instanceUUID string, partitions int, sampleFrequency, statsWindow time.Duration, isMirror bool, capacity int) *Monitor {
	m := &Monitor{
		producerClient:  producerClient,
		producerTopic:   producerTopic,
		consumerClient:  consumerClient,
		incidentLogger:  &log.DefaultLogger,
		pollDelay:       waitForDelay,
		instanceUUID:    instanceUUID,
		partitions:      partitions,
		probePolicy:     newProbePolicy(partitions, capacity),
		sampleFrequency: sampleFrequency,
		isMirror:        isMirror,
		clock:           monitorClock{now: time.Now, warmupTimer: time.NewTimer, schedule: scheduleDeadline},
	}
	if !isMirror {
		m.consumerTopic = producerTopic
	}
	m.p2bStats = make(map[int]*stats.Stats)
	m.b2cStats = make(map[int]*stats.Stats)
	m.e2eStats = make(map[int]*stats.Stats)
	m.producerAckStats = make(map[int]*stats.Stats)
	count, historyLimit := partitions, failedProbesPerPartition
	if m.isMirror {
		count, historyLimit = 1, failedProbesPerPartition*partitions
	}
	m.measurements = make([]probeMeasurements, count)
	for p := range m.measurements {
		m.measurements[p].minTimestamp = math.MinInt64
		m.measurements[p].active = make(map[int64]*probeAttempt)
		m.measurements[p].failed.limit = historyLimit
		m.p2bStats[p] = stats.NewStats(statsWindow)
		m.b2cStats[p] = stats.NewStats(statsWindow)
		m.e2eStats[p] = stats.NewStats(statsWindow)
		m.producerAckStats[p] = stats.NewStats(statsWindow)
	}
	return m
}

// TODO: Cross-cluster measurements should ignore partitions on e2e and not measure b2c
func NewMonitorFromConfig(cfg *config.KMonConfig, partitions int) (*Monitor, error) {
	capacity := defaultProbeCapacity(partitions)
	isMirror := cfg.ConsumerKafkaConfig != nil
	var consumeTopics []string
	if !isMirror {
		consumeTopics = []string{cfg.ProducerMonitoringTopic}
	}
	producerClient, err := clients.GetProbeClient(cfg.ProducerKafkaConfig, capacity, probeDeliveryBudget, consumeTopics...)
	if err != nil {
		return nil, err
	}
	var consumerClient clients.KgoClient = producerClient
	var consumerFactory func() (clients.KgoClient, error)
	if isMirror {
		destination := cfg.ConsumerMonitoringTopic
		consumerConfig := config.KafkaConfig{SeedBrokers: slices.Clone(cfg.ConsumerKafkaConfig.SeedBrokers)}
		consumerFactory = func() (clients.KgoClient, error) {
			return clients.GetFranzGoClient(&consumerConfig, destination)
		}
		consumerClient, err = consumerFactory()
		if err != nil {
			producerClient.Close()
			return nil, err
		}
	}

	instanceUUID := uuid.NewString()
	sampleFrequency := time.Duration(cfg.GetSampleFrequencyMs()) * time.Millisecond
	statsWindow := time.Duration(cfg.GetStatsWindowSeconds()) * time.Second

	m := newMonitorWithClients(producerClient, cfg.ProducerMonitoringTopic, consumerClient, instanceUUID, partitions, sampleFrequency, statsWindow, isMirror, capacity)
	if isMirror {
		m.consumerTopic = cfg.ConsumerMonitoringTopic
		m.consumerFactory = consumerFactory
	}
	return m, nil
}

func (m *Monitor) Start(ctx context.Context) {
	log.Info().Msgf("Starting monitor instance %s", m.instanceUUID)
	stop := m.startPublishing(ctx)
	defer stop()
	if ctx.Err() != nil {
		return
	}

	m.publishProbeBatch(ctx)
	warmup := m.clock.warmupTimer(3 * time.Second)
	defer warmup.Stop()
	select {
	case <-ctx.Done():
		return
	case <-warmup.C:
	}
	if ctx.Err() != nil {
		return
	}

	m.work.Add(2)
	go func() {
		defer m.work.Done()
		m.consumeLoop(ctx)
	}()
	go func() {
		defer m.work.Done()
		m.updateQuantilesLoop(ctx)
	}()

	ticker := time.NewTicker(m.sampleFrequency)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			log.Info().Msgf("Stopping monitor instance %s", m.instanceUUID)
			return
		case <-ticker.C:
			m.publishProbeBatch(ctx)
		}
	}
}

func (m *Monitor) handleConsumedRecord(record *kgo.Record, consumeTime time.Time) {
	// Only process messages that were generated by this instance
	if string(record.Key) != m.instanceUUID {
		return
	}

	timestamp, err := strconv.ParseInt(string(record.Value), 10, 64)
	if err != nil {
		// TODO: Log, metric?
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stoppedLocked() {
		return
	}
	p := m.measurementPartition(int(record.Partition))
	if p < 0 || p >= len(m.measurements) {
		return
	}
	state := &m.measurements[p]
	attempt := state.active[timestamp]
	if attempt != nil && !m.checkProbeLocked(attempt, m.clock.now()) {
		return
	}
	if state.failed.excludes(timestamp) {
		return
	}
	obs := fetchObservation{broker: record.Timestamp, consume: consumeTime}
	if attempt != nil {
		if attempt.held == nil {
			attempt.held = &obs
		}
		return
	}
	m.recordObservation(p, timestamp, obs)
}

func (m *Monitor) partitionLabel(partition int) string {
	return fmt.Sprintf("%d", partition)
}

func (m *Monitor) updateQuantilesLoop(ctx context.Context) {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			loopOver := 1
			if !m.isMirror {
				loopOver = m.partitions
			}
			for partition := range loopOver {
				partitionLabel := m.partitionLabel(partition)
				m.updateQuantiles(m.e2eStats[partition], E2EMessageLatencyQuantile, partitionLabel)
				m.updateQuantiles(m.p2bStats[partition], P2BMessageLatencyQuantile, partitionLabel)
				m.updateQuantiles(m.b2cStats[partition], B2CMessageLatencyQuantile, partitionLabel)
				m.updateQuantiles(m.producerAckStats[partition], ProducerAckLatencyQuantile, partitionLabel)
			}
		}
	}
}

func (m *Monitor) updateQuantiles(stats *stats.Stats, gauge *prometheus.GaugeVec, partitionLabel string) {
	percentiles := []float64{50, 99}
	res, ok := stats.Percentile(percentiles)
	if !ok {
		return
	}
	for i, val := range percentiles {
		gauge.WithLabelValues(partitionLabel, fmt.Sprintf("p%d", int(val))).Set(float64(res[i]))
	}
}
