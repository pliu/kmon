package kmon

import (
	"context"
	"runtime"
	"testing"

	"github.com/pliu/kmon/internal/stats"
	"github.com/pliu/kmon/pkg/config"
	"github.com/stretchr/testify/require"
)

func TestKMonLifecycle(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Exercise real Start and teardown without sending probes.
	k := &KMon{
		rootCtx: ctx,
		cfg: &config.KMonConfig{
			ProducerKafkaConfig:     &config.KafkaConfig{SeedBrokers: []string{"127.0.0.1:19092"}},
			ProducerMonitoringTopic: "lifecycle",
		},
	}

	require.Nil(t, k.currentMonitor())
	observed := make(chan *Monitor, 1) // Each transition is received before the next.
	watch, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	var launched []*Monitor
	t.Cleanup(func() {
		stop()
		await(t, done)
		runPromptly(t, k.monitorWG.Wait)
		for _, m := range launched {
			require.True(t, m.stopping)
			require.Nil(t, m.measurements)
		}
	})
	go func() {
		defer close(done)
		var last *Monitor
		for watch.Err() == nil {
			if m := k.currentMonitor(); m != last {
				last = m
				observed <- m
			}
			runtime.Gosched()
		}
	}()

	for _, partitions := range []int{3, 4, 3} {
		k.doneReconcilingCallback(partitions)
		m := await(t, observed)
		require.NotNil(t, m)
		require.NotEmpty(t, m.instanceUUID)
		require.Equal(t, partitions, m.partitions)
		for _, family := range []map[int]*stats.Stats{m.e2eStats, m.b2cStats, m.p2bStats, m.producerAckStats} {
			require.Len(t, family, partitions)
			for p := range partitions {
				require.NotNil(t, family[p])
				require.Zero(t, family[p].Len())
			}
		}
		for _, previous := range launched {
			require.NotSame(t, previous, m)
			require.NotEqual(t, previous.instanceUUID, m.instanceUUID)
			require.NotSame(t, previous.e2eStats[0], m.e2eStats[0])
		}
		require.Same(t, m, k.currentMonitor())
		launched = append(launched, m)

		k.changeDetectedCallback()
		require.Nil(t, await(t, observed))
	}
}
