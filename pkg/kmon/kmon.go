package kmon

import (
	"context"
	"sync"
	"sync/atomic"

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
	topicManager, err := NewTopicManagerFromConfig(cfg)
	if err != nil {
		return nil, err
	}

	return &KMon{
		topicManager: topicManager,
		cfg:          cfg,
		rootCtx:      ctx,
	}, nil
}

func (k *KMon) Start() {
	k.topicManager.changeDetectedCallback = k.changeDetectedCallback
	k.topicManager.doneReconcilingCallback = k.doneReconcilingCallback
	k.topicManager.activeIncident = k.activeIncident

	k.topicManager.Start(k.rootCtx)
}

func (k *KMon) currentMonitor() *Monitor {
	return k.monitor.Load()
}

func (k *KMon) activeIncident() incidentPair {
	m := k.currentMonitor()
	if m == nil || m.isMirror {
		return incidentPair{}
	}
	incident := m.incident.Load()
	if incident == nil || k.currentMonitor() != m {
		return incidentPair{}
	}
	return incidentPair{m, incident}
}

func (k *KMon) changeDetectedCallback() {
	k.monitor.Store(nil)
	if k.monitorCancelFunc != nil {
		k.monitorCancelFunc()
		k.monitorCancelFunc = nil
	}
}

func (k *KMon) doneReconcilingCallback(numPartitions int) {
	newMonitor := k.newMonitor
	if newMonitor == nil {
		newMonitor = NewMonitorFromConfig
	}
	monitor, err := newMonitor(k.cfg, numPartitions)
	if err != nil {
		log.Fatal().Err(err).Msg("failed to create monitor instance")
	}
	if !monitor.isMirror && k.topicManager != nil {
		monitor.wakeManager = k.topicManager.signalIncident
	}
	monitorCtx, monitorCancel := context.WithCancel(k.rootCtx)
	k.monitorCancelFunc = monitorCancel
	k.monitorWG.Add(1)
	if k.beforeMonitorLaunch != nil {
		k.beforeMonitorLaunch(monitor)
	}
	k.monitor.Store(monitor)
	go func() {
		defer k.monitorWG.Done()
		monitor.Start(monitorCtx)
	}()
}
