//go:build integration

package kmon

import (
	"testing"
	"time"

	"github.com/pliu/kmon/pkg/config"
	"github.com/stretchr/testify/require"
)

func TestMonitorIntegration(t *testing.T) {
	t.Parallel()
	checkStandaloneMonitor(t, newIntegrationFixture(t, "normal"), false)
}

func TestMonitorIntegrationMirrored(t *testing.T) {
	t.Parallel()
	checkStandaloneMonitor(t, newIntegrationFixture(t, "mirror"), true)
}

func checkStandaloneMonitor(t *testing.T, f *integrationFixture, mirror bool) {
	t.Helper()
	const partitions = 3
	require.NoError(t, f.createInitial(partitions, 3))

	cfg := f.config()
	cfg.SampleFrequencyMs = 50
	cfg.StatsWindowSeconds = 10
	indices := partitions
	if mirror {
		cfg.ConsumerMonitoringTopic = f.topic
		cfg.ConsumerKafkaConfig = &config.KafkaConfig{SeedBrokers: f.seeds}
		indices = 1
	}
	m, err := NewMonitorFromConfig(cfg, partitions)
	require.NoError(t, err)
	f.start("Monitor", func() { m.Start(f.work) }, nil)

	f.sampleDelay(t, 14*time.Second)
	require.Equal(t, mirror, m.isMirror)
	require.Len(t, m.e2eStats, indices)
	require.Len(t, m.b2cStats, indices)
	require.Len(t, m.p2bStats, indices)
	require.Len(t, m.producerAckStats, indices)
	for partition := range indices {
		require.Greater(t, m.e2eStats[partition].Len(), 0)
		require.Greater(t, m.b2cStats[partition].Len(), 0)
		require.Greater(t, m.p2bStats[partition].Len(), 0)
		require.Greater(t, m.producerAckStats[partition].Len(), 0)

		avg, ok := m.e2eStats[partition].Average()
		require.True(t, ok)
		percentiles, ok := m.e2eStats[partition].Percentile([]float64{50, 99})
		require.True(t, ok)
		require.Len(t, percentiles, 2)
		t.Logf("Data points [%d]: %d", partition, m.e2eStats[partition].Len())
		t.Logf("Average latency [%d]: %.2fms", partition, avg)
		t.Logf("Median latency [%d]: %dms", partition, percentiles[0])
		t.Logf("p99 latency [%d]: %dms", partition, percentiles[1])
	}
}
