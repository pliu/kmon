//go:build integration

package kmon

import (
	"context"
	"testing"
	"time"

	"github.com/pliu/kmon/pkg/config"
	"github.com/stretchr/testify/require"
)

func TestKMonIntegration(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	topic := "kmon-integration"
	data := []byte(`{
		"producerKafkaConfig": {
			"seedBrokers": [
				"localhost:10000"
			]
		},
		"producerMonitoringTopic": "` + topic + `",
		"sampleFrequencyMs": 200,
		"topicReconciliationFrequencyMin": 1
	}`)
	cfg, err := config.GetKMonConfigFromBytes(&data)
	require.NoError(t, err)

	kmon, err := NewKMonFromConfig(cfg, ctx)
	require.NoError(t, err)
	kmon.topicManager.reconciliationInterval = 20 * time.Second

	_, _ = kmon.topicManager.admClient.DeleteTopics(ctx, topic)
	require.NoError(t, kmon.topicManager.waitUntilTopicNoLongerExists(ctx))

	done := make(chan struct{})
	go func() {
		kmon.Start()
		kmon.monitorWG.Wait()
		close(done)
	}()
	defer func() {
		cancel()
		await(t, done)
	}()

	require.NoError(t, kmon.topicManager.waitUntilTopicExists(ctx))
	time.Sleep(1 * time.Second)

	first := kmon.currentMonitor()
	require.NotNil(t, first)
	numPartitions, err := kmon.topicManager.getTopicNumPartitions(ctx)
	require.NoError(t, err)
	require.Equal(t, 3, numPartitions)

	time.Sleep(15 * time.Second)

	for partition := range numPartitions {
		require.Greater(t, first.e2eStats[partition].Len(), 0)
		require.Greater(t, first.b2cStats[partition].Len(), 0)
		require.Greater(t, first.p2bStats[partition].Len(), 0)
		require.Greater(t, first.producerAckStats[partition].Len(), 0)
	}
	require.Same(t, first, kmon.currentMonitor())

	_, _ = kmon.topicManager.admClient.DeleteTopics(ctx, topic)
	require.NoError(t, kmon.topicManager.waitUntilTopicNoLongerExists(ctx))
	require.NoError(t, kmon.topicManager.waitUntilTopicExists(ctx))
	time.Sleep(1 * time.Second)
	second := kmon.currentMonitor()
	require.NotNil(t, second)
	require.NotEqual(t, first.instanceUUID, second.instanceUUID)
	numPartitions, err = kmon.topicManager.getTopicNumPartitions(ctx)
	require.NoError(t, err)
	require.Equal(t, 3, numPartitions)
	require.Same(t, second, kmon.currentMonitor())

	minInsyncReplicas := "1"
	topicConfigs := map[string]*string{
		"min.insync.replicas": &minInsyncReplicas,
	}

	_, _ = kmon.topicManager.admClient.DeleteTopics(ctx, topic)
	require.NoError(t, kmon.topicManager.waitUntilTopicNoLongerExists(ctx))
	_, _ = kmon.topicManager.admClient.CreateTopics(ctx, 4, 1, topicConfigs, topic)
	defer kmon.topicManager.admClient.DeleteTopics(ctx, topic)
	require.NoError(t, kmon.topicManager.waitUntilTopicExists(ctx))
	numPartitions, err = kmon.topicManager.getTopicNumPartitions(ctx)
	require.NoError(t, err)
	require.Equal(t, 4, numPartitions)

	time.Sleep(25 * time.Second)

	third := kmon.currentMonitor()
	require.NotNil(t, third)
	require.NotEqual(t, second.instanceUUID, third.instanceUUID)
	numPartitions, err = kmon.topicManager.getTopicNumPartitions(ctx)
	require.NoError(t, err)
	require.Equal(t, 3, numPartitions)
	for partition := range numPartitions {
		require.Greater(t, third.e2eStats[partition].Len(), 0)
		require.Greater(t, third.b2cStats[partition].Len(), 0)
		require.Greater(t, third.p2bStats[partition].Len(), 0)
		require.Greater(t, third.producerAckStats[partition].Len(), 0)
	}
	require.Same(t, third, kmon.currentMonitor())
}
