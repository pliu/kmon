package kmon

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/phuslu/log"
	"github.com/pliu/kmon/pkg/config"
)

type KMon struct {
	monitor           atomic.Pointer[Monitor]
	monitorWG         sync.WaitGroup // Wait only after Start returns and callbacks have stopped.
	topicManager      *TopicManager
	cfg               *config.KMonConfig
	rootCtx           context.Context
	monitorCancelFunc context.CancelFunc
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

	k.topicManager.Start(k.rootCtx)
}

func (k *KMon) currentMonitor() *Monitor {
	return k.monitor.Load()
}

func (k *KMon) changeDetectedCallback() {
	k.monitor.Store(nil)
	if k.monitorCancelFunc != nil {
		k.monitorCancelFunc()
		k.monitorCancelFunc = nil
	}
}

func (k *KMon) doneReconcilingCallback(numPartitions int) {
	monitor, err := NewMonitorFromConfig(k.cfg, numPartitions)
	if err != nil {
		log.Fatal().Err(err).Msg("failed to create monitor instance")
	}
	monitorCtx, monitorCancel := context.WithCancel(k.rootCtx)
	k.monitorCancelFunc = monitorCancel
	k.monitorWG.Add(1)
	k.monitor.Store(monitor)
	go func() {
		defer k.monitorWG.Done()
		monitor.Start(monitorCtx)
	}()
}
