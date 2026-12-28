package kmon

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/phuslu/log"
	"github.com/pliu/kmon/pkg/clients"
	"github.com/pliu/kmon/pkg/config"
	"github.com/pliu/kmon/pkg/stats"
)

type Monitor struct {
	producerClient   clients.KgoClient // Producer for injected clients. Otherwise producerAccess may replace it.
	producerTopic    string
	producerAccess   *producerAccess // Nil for injected clients.
	consumerClient   clients.KgoClient
	consumerFactory  func() (clients.KgoClient, error)
	consumerTopic    string
	instanceUUID     string
	partitions       int
	partitionLimit   int
	p2bStats         map[int]*stats.Stats
	b2cStats         map[int]*stats.Stats
	e2eStats         map[int]*stats.Stats
	producerAckStats map[int]*stats.Stats
	sampleFrequency  time.Duration
	isMirror         bool
	clock            monitorClock
	gaugesRetired    bool // Protected by gaugesMu, permanent once set.

	incident        atomic.Pointer[staleIncident]
	incidentLogger  *log.Logger
	observeIncident func(staleIncident)
	wakeManager     func()
	pollDelay       func(context.Context, time.Duration) error

	mu           sync.Mutex
	parent       context.Context
	stopping     bool
	warmingUp    bool
	lastConsume  time.Time // Latest eligible local poll across all partitions, under mu.
	publishers   []partitionPublisher
	measurements []probeMeasurements
	work         sync.WaitGroup
}

type monitorClock struct {
	now            func() time.Time
	warmupTimer    func(time.Duration) *time.Timer
	quantileTicker func(time.Duration) (<-chan time.Time, func())
	ageTicker      func(time.Duration) (<-chan time.Time, func())
	sampleTicker   func(time.Duration) (<-chan time.Time, func())
	schedule       func(context.Context, time.Time, func()) (context.Context, context.CancelFunc, func() bool)
}

func startTicker(d time.Duration) (<-chan time.Time, func()) {
	ticker := time.NewTicker(d)
	return ticker.C, ticker.Stop
}

func scheduleDeadline(parent context.Context, deadline time.Time, notify func()) (context.Context, context.CancelFunc, func() bool) {
	ctx, cancel := context.WithDeadline(parent, deadline)
	return ctx, cancel, context.AfterFunc(ctx, notify)
}

func NewMonitorWithClients(producerClient clients.KgoClient, producerTopic string, consumerClient clients.KgoClient, instanceUUID string, partitions int, sampleFrequency time.Duration, statsWindow time.Duration, isMirror bool) *Monitor {
	return newMonitorWithClients(producerClient, producerTopic, consumerClient, instanceUUID, partitions, sampleFrequency, statsWindow, isMirror, defaultProbeCapacity(partitions))
}

func newMonitorWithClients(producerClient clients.KgoClient, producerTopic string, consumerClient clients.KgoClient, instanceUUID string, partitions int, sampleFrequency, statsWindow time.Duration, isMirror bool, capacity int) *Monitor {
	if sampleFrequency <= 0 {
		panic("sample frequency must be positive")
	}
	if statsWindow <= 0 {
		panic("statistics window must be positive")
	}
	m := &Monitor{
		producerClient:  producerClient,
		producerTopic:   producerTopic,
		consumerClient:  consumerClient,
		incidentLogger:  &log.DefaultLogger,
		pollDelay:       waitForDelay,
		instanceUUID:    instanceUUID,
		partitions:      partitions,
		partitionLimit:  probePartitionLimit(partitions, capacity),
		sampleFrequency: sampleFrequency,
		isMirror:        isMirror,
		clock: monitorClock{
			now:            time.Now,
			warmupTimer:    time.NewTimer,
			quantileTicker: startTicker,
			ageTicker:      startTicker,
			sampleTicker:   startTicker,
			schedule:       scheduleDeadline,
		},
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
	sampleFrequency, statsWindow, err := validateMonitorConfig(cfg)
	if err != nil {
		return nil, err
	}
	if err := validateProducerConfig(cfg.ProducerKafkaConfig, cfg.ProducerMonitoringTopic); err != nil {
		return nil, err
	}
	producerConfig, err := loadProducer(cfg)
	if err != nil {
		return nil, err
	}
	consumerConfig, err := loadConsumer(cfg)
	if err != nil {
		return nil, err
	}
	capacity := defaultProbeCapacity(partitions)
	isMirror := consumerConfig != nil
	var consumeTopics []string
	if !isMirror {
		consumeTopics = []string{cfg.ProducerMonitoringTopic}
	}
	producerClient, err := clients.GetProbeClient(producerConfig, capacity, probeDeliveryBudget, consumeTopics...)
	if err != nil {
		return nil, errors.New("producerKafkaConfig: invalid Kafka probe client options")
	}
	var consumerClient clients.KgoClient = producerClient
	var consumerFactory func() (clients.KgoClient, error)
	if isMirror {
		destination := cfg.ConsumerMonitoringTopic
		consumerFactory = func() (clients.KgoClient, error) {
			client, err := clients.GetFranzGoClient(consumerConfig, destination)
			if err != nil {
				return nil, errors.New("consumerKafkaConfig: invalid Kafka consumer client options")
			}
			return client, nil
		}
		consumerClient, err = consumerFactory()
		if err != nil {
			producerClient.Close()
			return nil, err
		}
	}

	instanceUUID := uuid.NewString()

	m := newMonitorWithClients(producerClient, cfg.ProducerMonitoringTopic, consumerClient, instanceUUID, partitions, sampleFrequency, statsWindow, isMirror, capacity)
	replacement := producerConfig.Clone()
	m.producerAccess = &producerAccess{
		client: producerClient,
		newClient: func() (idempotentClient, error) {
			// A new client asks its first seed. Start with another one each
			// time, in case that broker is slow to learn of a permission.
			seeds := replacement.SeedBrokers
			replacement.SeedBrokers = append(seeds[1:], seeds[0])
			return clients.GetProbeClient(replacement, capacity, probeDeliveryBudget)
		},
		now:          m.clock.now,
		logger:       &log.DefaultLogger,
		topic:        m.producerTopic,
		instanceUUID: instanceUUID,
	}
	if isMirror {
		m.consumerTopic = cfg.ConsumerMonitoringTopic
		m.consumerFactory = consumerFactory
	} else {
		m.producerAccess.consuming = producerClient
	}
	return m, nil
}

func (m *Monitor) Start(ctx context.Context) {
	log.Info().Msgf("Starting monitor instance %s", m.instanceUUID)
	m.warmingUp = true
	stop := m.startPublishing(ctx)
	defer stop()
	if ctx.Err() != nil {
		return
	}

	// Report stalls from the first batch on, without waiting for warmup.
	m.work.Add(1)
	go func() {
		defer m.work.Done()
		m.probeAgeLoop(ctx)
	}()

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

	m.mu.Lock()
	m.warmingUp = false
	m.mu.Unlock()
	m.work.Add(2)
	go func() {
		defer m.work.Done()
		m.consumeLoop(ctx)
	}()
	go func() {
		defer m.work.Done()
		m.updateQuantilesLoop(ctx)
	}()

	ticks, stopTicks := m.clock.sampleTicker(m.sampleFrequency)
	defer stopTicks()
	schedule := sampleSchedule{period: m.sampleFrequency}
	for {
		select {
		case <-ctx.Done():
			log.Info().Msgf("Stopping monitor instance %s", m.instanceUUID)
			return
		case tick := <-ticks:
			if ctx.Err() != nil {
				continue
			}
			if missed := schedule.observe(tick); missed > 0 {
				missedSampleBatches.Add(float64(missed))
			}
			m.publishProbeBatch(ctx)
			if ctx.Err() == nil {
				sampleBatches.Inc()
			}
		}
	}
}

// Call before Start or after the publisher and consumer have joined.
func (m *Monitor) closeClients() {
	producer := m.producerClient
	if m.producerAccess != nil {
		producer = m.producerAccess.client
	}
	if producer != nil {
		producer.Close()
	}
	if m.consumerClient != nil && m.consumerClient != producer {
		m.consumerClient.Close()
	}
}
