package kmon

import (
	"testing"
	"time"

	"github.com/pliu/kmon/internal/fetchready"
	"github.com/pliu/kmon/pkg/clients"
	"github.com/pliu/kmon/pkg/config"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestProbePolicy(t *testing.T) {
	for _, tc := range []struct {
		name       string
		partitions int
		capacity   int
		limit      int
	}{
		{"empty", 0, 10_000, 0},
		{"three", 3, 10_000, 64},
		{"two hundred", 200, 10_000, 49},
		{"large", 10_000, 10_001, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &MockKgoClient{}
			m := NewMonitorWithClients(client, "source", client, "test", tc.partitions, time.Second, time.Minute, true)
			requireProbePolicy(t, m.probePolicy, tc.partitions, tc.capacity, tc.limit)
		})
	}

	t.Run("five slots", func(t *testing.T) {
		client := &MockKgoClient{}
		m := newMonitorWithClients(client, "source", client, "test", 3, time.Second, time.Minute, false, 5)
		requireProbePolicy(t, m.probePolicy, 3, 5, 1)
	})

	t.Run("no spare slot", func(t *testing.T) {
		client := &MockKgoClient{}
		require.Panics(t, func() {
			newMonitorWithClients(client, "source", client, "test", 3, time.Second, time.Minute, false, 3)
		})
	})

	t.Run("five slots for 200 mirror partitions", func(t *testing.T) {
		client := &MockKgoClient{}
		require.Panics(t, func() {
			newMonitorWithClients(client, "source", client, "test", 200, time.Second, time.Minute, true, 5)
		})
	})
}

func requireProbePolicy(t *testing.T, policy probePolicy, partitions, capacity, limit int) {
	t.Helper()
	require.Equal(t, capacity, policy.capacity)
	require.Equal(t, limit, policy.partitionLimit)
	if partitions > 0 {
		require.Positive(t, policy.partitionLimit)
		require.LessOrEqual(t, partitions*policy.partitionLimit+1, policy.capacity)
	}
}

func TestProbeClients(t *testing.T) {
	source := &config.KafkaConfig{SeedBrokers: []string{"127.0.0.1:19092"}}
	destination := &config.KafkaConfig{SeedBrokers: []string{"127.0.0.1:29092"}}
	cfg := config.KMonConfig{
		ProducerKafkaConfig:     source,
		ProducerMonitoringTopic: "source",
		ConsumerMonitoringTopic: "destination",
	}

	t.Run("custom probe options", func(t *testing.T) {
		client, err := clients.GetProbeClient(source, 5, 7*time.Second, "one", "two")
		require.NoError(t, err)
		t.Cleanup(client.Close)
		requireClientOptions(t, client, source, 5, 7*time.Second, 7*time.Second, "one", "two")
	})

	t.Run("general client", func(t *testing.T) {
		client, err := clients.GetFranzGoClient(source)
		require.NoError(t, err)
		t.Cleanup(client.Close)
		requireClientOptions(t, client, source, 10_000, 0, 10*time.Second)
	})

	t.Run("normal", func(t *testing.T) {
		m, err := NewMonitorFromConfig(&cfg, 3)
		require.NoError(t, err)
		t.Cleanup(m.producerClient.Close)
		require.Same(t, m.producerClient, m.consumerClient)
		require.Nil(t, m.consumerFactory)
		requireProbePolicy(t, m.probePolicy, 3, 10_000, 64)
		requireClientOptions(t, m.producerClient.(*kgo.Client), source, 10_000, 5*time.Second, 5*time.Second, "source")
	})

	t.Run("mirror", func(t *testing.T) {
		mirror := cfg
		mirror.ConsumerKafkaConfig = destination
		m, err := NewMonitorFromConfig(&mirror, 10_000)
		require.NoError(t, err)
		t.Cleanup(m.producerClient.Close)
		require.NotSame(t, m.producerClient, m.consumerClient)
		t.Cleanup(m.consumerClient.Close)
		requireProbePolicy(t, m.probePolicy, 10_000, 10_001, 1)
		requireClientOptions(t, m.producerClient.(*kgo.Client), source, 10_001, 5*time.Second, 5*time.Second)
		requireClientOptions(t, m.consumerClient.(*kgo.Client), destination, 10_000, 0, 10*time.Second, "destination")

		require.NotNil(t, m.consumerFactory)
		mirror.ConsumerMonitoringTopic = "changed"
		mirror.ConsumerKafkaConfig = source
		next, err := m.consumerFactory()
		require.NoError(t, err)
		t.Cleanup(next.Close)
		require.NotSame(t, m.consumerClient, next)
		require.NotSame(t, m.producerClient, next)
		requireClientOptions(t, next.(*kgo.Client), destination, 10_000, 0, 10*time.Second, "destination")
		require.Equal(t, false, next.(*kgo.Client).OptValue(kgo.AllowAutoTopicCreation))
	})

	t.Run("invalid seeds", func(t *testing.T) {
		invalid := cfg
		invalid.ProducerKafkaConfig = &config.KafkaConfig{}
		m, err := NewMonitorFromConfig(&invalid, 3)
		require.Error(t, err)
		require.Nil(t, m)

		invalid = cfg
		invalid.ConsumerKafkaConfig = &config.KafkaConfig{}
		m, err = NewMonitorFromConfig(&invalid, 3)
		require.Error(t, err)
		require.Nil(t, m)
	})
}

func requireClientOptions(t *testing.T, client *kgo.Client, cfg *config.KafkaConfig, capacity int, delivery, request time.Duration, topics ...string) {
	t.Helper()
	require.Equal(t, cfg.SeedBrokers, client.OptValue(kgo.SeedBrokers))
	require.Equal(t, kgo.NewOffset().AtEnd(), client.OptValue(kgo.ConsumeResetOffset))
	require.Equal(t, len(topics) > 0, client.OptValue(kgo.KeepRetryableFetchErrors))
	require.Equal(t, len(topics) > 0, client.OptValue(kgo.DisableFetchSessions))
	require.Equal(t, len(topics) > 0, fetchready.FromClient(client) != nil)
	partitioner := client.OptValue(kgo.RecordPartitioner).(kgo.Partitioner).ForTopic("source")
	require.Equal(t, 2, partitioner.Partition(&kgo.Record{Partition: 2}, 3))
	subscriptions := client.OptValue(kgo.ConsumeTopics)
	require.Len(t, subscriptions, len(topics))
	for _, topic := range topics {
		require.Contains(t, subscriptions, topic)
	}
	require.Equal(t, int64(capacity), client.OptValue(kgo.MaxBufferedRecords))
	require.Equal(t, delivery, client.OptValue(kgo.RecordDeliveryTimeout))
	require.Equal(t, request, client.OptValue(kgo.ProduceRequestTimeout))
}
