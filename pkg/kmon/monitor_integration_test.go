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
			m.producerClient.Close()
			if m.consumerClient != m.producerClient {
				m.consumerClient.Close()
			}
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

func TestIntegrationMonitorObservation(t *testing.T) {
	t.Run("growth requires a single complete vector", testGrowthVectors)
	newMonitor := func(id string, mirror bool) *Monitor {
		client := &MockKgoClient{}
		return NewMonitorWithClients(client, "topic", client, id, 3, time.Second, time.Minute, mirror)
	}

	t.Run("nil is pending", func(t *testing.T) {
		obs, err := observeMonitor(nil, 3, false)
		require.NoError(t, err)
		require.False(t, obs.samplesReady)
		require.Contains(t, obs.String(), "monitor=nil")
	})

	for _, tc := range []struct {
		name   string
		mirror bool
		change func(*Monitor)
		want   string
	}{
		{"empty UUID", false, func(m *Monitor) { m.instanceUUID = "" }, "nonempty UUID"},
		{"wrong mode", false, func(m *Monitor) { m.isMirror = true }, "mirror=false"},
		{"wrong physical count", true, func(m *Monitor) { m.partitions = 1 }, "3 physical partitions"},
		{"missing family", false, func(m *Monitor) { m.b2cStats = nil }, "missing b2cStats[0]"},
		{"nil statistic", false, func(m *Monitor) { m.producerAckStats[2] = nil }, "nil producerAckStats[2]"},
		{"wrong key", false, func(m *Monitor) {
			m.p2bStats[3] = m.p2bStats[1]
			delete(m.p2bStats, 1)
		}, "missing p2bStats[1]"},
		{"extra mirror key", true, func(m *Monitor) { m.e2eStats[1] = m.e2eStats[0] }, "unexpected keys in e2eStats: [0 1]"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newMonitor("invalid", tc.mirror)
			tc.change(m)
			obs, err := observeMonitor(m, 3, tc.mirror)
			require.ErrorContains(t, err, tc.want)
			require.False(t, obs.samplesReady)
			require.Empty(t, obs.counts)
		})
	}

	for _, mirror := range []bool{false, true} {
		t.Run(fmt.Sprintf("mirror=%t", mirror), func(t *testing.T) {
			m := newMonitor("first", mirror)
			keys := []int{0, 1, 2}
			if mirror {
				keys = []int{0}
			}
			for _, i := range keys {
				m.producerAckStats[i].Add(0)
			}
			warmup, err := observeMonitor(m, 3, mirror)
			require.NoError(t, err)
			require.False(t, warmup.samplesReady)

			last := keys[len(keys)-1]
			for _, i := range keys {
				m.p2bStats[i].Add(0)
				m.e2eStats[i].Add(0)
				if i != last {
					m.b2cStats[i].Add(0)
				}
			}
			partial, err := observeMonitor(m, 3, mirror)
			require.NoError(t, err)
			require.False(t, partial.samplesReady)
			require.Contains(t, partial.counts["b2cStats"], last)
			require.Zero(t, partial.counts["b2cStats"][last])

			m.b2cStats[last].Add(0)
			full, err := observeMonitor(m, 3, mirror)
			require.NoError(t, err)
			require.True(t, full.samplesReady)
			require.Equal(t, "first", full.uuid)
			require.Equal(t, mirror, full.mirror)
			require.Equal(t, 3, full.partitions)

			fresh, err := observeMonitor(newMonitor("second", mirror), 3, mirror)
			require.NoError(t, err)
			require.False(t, fresh.samplesReady)
			require.Equal(t, "second", fresh.uuid)
			for _, name := range []string{"producerAckStats", "p2bStats", "b2cStats", "e2eStats"} {
				require.Equal(t, keys, full.keys[name])
				require.Len(t, fresh.counts[name], len(keys))
				for _, i := range keys {
					require.Equal(t, 1, full.counts[name][i])
					require.Zero(t, fresh.counts[name][i])
				}
			}
		})
	}
}

func addZeroSamples(m *Monitor) {
	for i := range m.producerAckStats {
		m.producerAckStats[i].Add(0)
		m.p2bStats[i].Add(0)
		m.b2cStats[i].Add(0)
		m.e2eStats[i].Add(0)
	}
}

func testGrowthVectors(t *testing.T) {
	_, _, _, start := stubService(t, false)
	m := start.monitor
	snapshot := func(at time.Time) serviceObservation {
		obs := start
		obs.at = at
		var err error
		obs.stats, err = observeMonitor(m, 3, false)
		require.NoError(t, err)
		return obs
	}
	addZeroSamples(m)
	var growth sampleGrowth
	require.False(t, growth.advanced(snapshot(start.at)))
	addZeroSamples(m)
	later := start.at.Add(time.Second)
	// Different polls each miss a different entry. Their union would pass.
	for family, counts := range growth.first.stats.counts {
		for i, n := range counts {
			require.Equal(t, 1, n)
			partial := snapshot(later)
			partial.stats.counts[family][i] = 1
			require.False(t, growth.advanced(partial), "%s[%d] flat", family, i)
		}
	}
	for _, change := range []func(*serviceObservation){
		func(o *serviceObservation) { o.monitor = &Monitor{} },
		func(o *serviceObservation) { o.stats.uuid = "C" },
		func(o *serviceObservation) { o.id[0]++ },
		func(o *serviceObservation) { o.destinationID[0]++ },
		func(o *serviceObservation) { o.at = start.at },
	} {
		other := snapshot(later)
		change(&other)
		require.False(t, growth.advanced(other))
	}
	require.True(t, growth.advanced(snapshot(later)))
}
