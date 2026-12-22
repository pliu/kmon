//go:build integration

package kmon

import (
	"fmt"
	"testing"
	"time"

	"github.com/pliu/kmon/pkg/config"
	"github.com/stretchr/testify/require"
)

func TestMonitorIntegration(t *testing.T) {
	t.Parallel()
	checkStandaloneMonitor(t, newIntegrationFixture(t, "normal").topics[0], false)
}

func TestMonitorIntegrationMirrored(t *testing.T) {
	t.Parallel()
	checkStandaloneMonitor(t, newIntegrationFixture(t, "mirror").topics[0], true)
}

func checkStandaloneMonitor(t *testing.T, topic *fixtureTopic, mirror bool) {
	t.Helper()
	const partitions = 3
	require.NoError(t, topic.createInitial(partitions, 3))

	cfg := topic.config()
	cfg.SampleFrequencyMs = 50
	cfg.StatsWindowSeconds = 10
	indices := partitions
	if mirror {
		cfg.ConsumerMonitoringTopic = topic.name
		cfg.ConsumerKafkaConfig = &config.KafkaConfig{SeedBrokers: topic.f.seeds}
		indices = 1
	}
	startup := topic.phase("monitor startup", 15*time.Second)
	defer startup.cancel()
	m, err := NewMonitorFromConfig(cfg, partitions)
	require.NoError(t, err)
	started := false
	topic.f.onClose("unstarted monitor clients", func() error {
		if !started {
			m.closeClients()
		}
		return nil
	})
	if mirror {
		require.NotSame(t, m.producerClient, m.consumerClient)
	} else {
		require.Same(t, m.producerClient, m.consumerClient)
	}
	topic.f.start("Monitor", func() { m.Start(topic.f.work) }, nil)
	started = true

	want := fmt.Sprintf("mirror=%t, %d partitions, all four families populated at indices 0..%d", mirror, partitions, indices-1)
	require.NoError(t, startup.poll(want, func() (bool, error) {
		obs, err := observeMonitor(m, partitions, mirror)
		startup.observed = obs.String()
		return obs.samplesReady, err
	}))
	t.Logf("%s ready after %s: %s", topic.name, time.Since(startup.started), startup.observed)
	for partition := range indices {
		avg, ok := m.e2eStats[partition].Average()
		require.True(t, ok)
		percentiles, ok := m.e2eStats[partition].Percentile([]float64{50, 99})
		require.True(t, ok)
		require.Len(t, percentiles, 2)
		t.Logf("%s e2e[%d] count=%d mean=%.2fms median=%dms p99=%dms",
			topic.name, partition, m.e2eStats[partition].Len(), avg, percentiles[0], percentiles[1])
	}
}
