package kmon

import (
	"context"
	"math"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/phuslu/log"
	"github.com/pliu/kmon/pkg/config"
)

type KMon struct {
	monitor             atomic.Pointer[Monitor]
	monitorWG           sync.WaitGroup // Wait only after Start returns and callbacks have stopped.
	topicManager        *TopicManager
	cfg                 *config.KMonConfig
	rootCtx             context.Context
	monitorCancelFunc   context.CancelFunc
	newMonitor          func(*config.KMonConfig, int) (*Monitor, error)
	beforeMonitorLaunch func(*Monitor) // Optional observer set before Start.
}

func NewKMonFromConfig(cfg *config.KMonConfig, ctx context.Context) (*KMon, error) {
	// Keep the manager and all monitor generations on the same validated settings.
	snapshot := *cfg
	snapshot.ProducerKafkaConfig = cloneKafkaConfig(cfg.ProducerKafkaConfig)
	snapshot.ConsumerKafkaConfig = cloneKafkaConfig(cfg.ConsumerKafkaConfig)

	// Reject local monitor errors before the manager can replace a topic.
	sampleFrequency, _, err := validateMonitorConfig(&snapshot)
	if err != nil {
		return nil, err
	}
	if _, err := validateManagerConfig(&snapshot); err != nil {
		return nil, err
	}
	// Read secrets only once both sides are valid. Later monitors and
	// renewed consumers reuse them, even after a rotation.
	if snapshot.ProducerKafkaConfig, err = loadProducer(&snapshot); err != nil {
		return nil, err
	}
	if snapshot.ConsumerKafkaConfig, err = loadConsumer(&snapshot); err != nil {
		return nil, err
	}
	topicManager, err := NewTopicManagerFromConfig(&snapshot)
	if err != nil {
		return nil, err
	}

	warnExposedPassword("producerKafkaConfig", snapshot.ProducerKafkaConfig)
	if snapshot.ConsumerKafkaConfig != nil {
		warnExposedPassword("consumerKafkaConfig", snapshot.ConsumerKafkaConfig)
	}
	samplePeriod.Set(sampleFrequency.Seconds())
	return &KMon{
		topicManager: topicManager,
		newMonitor:   NewMonitorFromConfig,
		cfg:          &snapshot,
		rootCtx:      ctx,
	}, nil
}

// Warn once per service rather than per client, so replacing a monitor or
// renewing a consumer stays silent. Name only the Kafka object.
func warnExposedPassword(object string, cfg *config.KafkaConfig) {
	if cfg.Security().ExposesPassword() {
		log.Warn().Msgf("%s uses PLAIN without TLS and sends its password unencrypted", object)
	}
}

func (k *KMon) registerManagerCallbacks() {
	k.topicManager.changeDetectedCallback = k.changeDetectedCallback
	k.topicManager.doneReconcilingCallback = k.doneReconcilingCallback
	k.topicManager.placementConfirmed = k.placementConfirmed
	k.topicManager.activeIncident = k.activeIncident
}

func (k *KMon) Start() {
	k.registerManagerCallbacks()
	k.topicManager.Start(k.rootCtx)
	// Callbacks have stopped, but the last monitor may still be starting.
	if m := k.currentMonitor(); m != nil {
		m.retireGauges()
	}
}

func (k *KMon) currentMonitor() *Monitor {
	return k.monitor.Load()
}

func (k *KMon) placementConfirmed(topic topicSnapshot) {
	m := k.currentMonitor()
	if m == nil || m.isMirror || m.partitions != topic.partitions || len(topic.layout) != m.partitions {
		return
	}
	// A sole replica identifies the target even when it has no leader.
	desired := make(map[string]string, m.partitions)
	for i, p := range topic.layout {
		if len(p.replicas) == 1 {
			desired[m.partitionLabel(i)] = strconv.Itoa(int(p.replicas[0]))
		}
	}
	k.publishPlacement(m, desired)
}

// Ready reports whether any partition of the current monitor has recent eligible consumption.
func (k *KMon) Ready() bool {
	m := k.currentMonitor()
	if m == nil || k.rootCtx.Err() != nil {
		return false
	}
	m.mu.Lock()
	last, stopping := m.lastConsume, m.stopping
	m.mu.Unlock()
	if stopping || last.IsZero() {
		return false
	}

	age := m.clock.now().Sub(last)
	gaugesMu.Lock()
	retired := m.gaugesRetired
	gaugesMu.Unlock()
	return !retired && k.currentMonitor() == m && k.rootCtx.Err() == nil &&
		age >= 0 && age <= m.readinessWindow()
}

func (m *Monitor) readinessWindow() time.Duration {
	const limit = time.Duration(math.MaxInt64)
	var allowance time.Duration
	if m.isMirror {
		allowance = 30 * time.Second
	}
	if m.sampleFrequency > (limit-allowance)/3 {
		return limit
	}
	return max(30*time.Second, 3*m.sampleFrequency) + allowance
}

func (k *KMon) activeIncident() *staleIncident {
	m := k.currentMonitor()
	if m == nil || m.isMirror {
		return nil
	}
	incident := m.incident.Load()
	if incident == nil || k.currentMonitor() != m {
		return nil
	}
	return incident
}

func (k *KMon) changeDetectedCallback() {
	if outgoing := k.currentMonitor(); outgoing != nil {
		outgoing.retireGauges()
	}
	k.monitor.Store(nil)
	if k.monitorCancelFunc != nil {
		k.monitorCancelFunc()
		k.monitorCancelFunc = nil
	}
}

func (k *KMon) doneReconcilingCallback(numPartitions int) {
	monitor, err := k.newMonitor(k.cfg, numPartitions)
	if err != nil {
		log.Fatal().Err(err).Msg("failed to create monitor instance")
	}
	monitor.wakeManager = k.topicManager.signalIncident
	monitorCtx, monitorCancel := context.WithCancel(k.rootCtx)
	k.monitorCancelFunc = monitorCancel
	k.monitorWG.Add(1)
	if k.beforeMonitorLaunch != nil {
		k.beforeMonitorLaunch(monitor)
	}
	k.publishMonitor(monitorCtx, monitor)
	go func() {
		defer k.monitorWG.Done()
		monitor.Start(monitorCtx)
	}()
}
