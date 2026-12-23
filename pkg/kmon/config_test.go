package kmon

import (
	"context"
	"math"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/pliu/kmon/pkg/config"
	"github.com/stretchr/testify/require"
)

func TestMissingProducerConfig(t *testing.T) {
	data := []byte("{}")
	cfg, err := config.GetKMonConfigFromBytes(&data)
	require.NoError(t, err)
	requireRejectedProducer(t, cfg, "producerKafkaConfig")
}

func requireRejectedProducer(t *testing.T, cfg *config.KMonConfig, field string) {
	t.Helper()
	tm, err := NewTopicManagerFromConfig(cfg)
	if tm != nil {
		t.Cleanup(tm.admin.Close)
	}
	require.ErrorContains(t, err, field)
	require.Nil(t, tm)
	requireRejectedConfig(t, cfg, field)
}

func requireRejectedConfig(t *testing.T, cfg *config.KMonConfig, field string) {
	t.Helper()
	k, err := NewKMonFromConfig(cfg, context.Background())
	if k != nil {
		t.Cleanup(k.topicManager.admin.Close)
	}
	require.ErrorContains(t, err, field)
	require.Nil(t, k)
	m, err := NewMonitorFromConfig(cfg, 1)
	if m != nil {
		t.Cleanup(m.closeClients)
	}
	require.ErrorContains(t, err, field)
	require.Nil(t, m)
}

func TestProducerTopic(t *testing.T) {
	for _, mode := range []struct {
		name   string
		fields string
	}{
		{"ordinary", `"consumerMonitoringTopic":"unused/name"`},
		{"mirror", `"consumerKafkaConfig":{"seedBrokers":["127.0.0.1:29092"]},"consumerMonitoringTopic":"mirror.probe-1"`},
	} {
		for _, tc := range []struct {
			name, topic string
			omit, valid bool
		}{
			{name: "missing", omit: true},
			{name: "empty", topic: ""},
			{name: "dot", topic: "."},
			{name: "double dot", topic: ".."},
			{name: "whitespace", topic: " probe "},
			{name: "slash", topic: "bad/name"},
			{name: "non-ASCII", topic: "café"},
			{name: "too long", topic: strings.Repeat("a", 250)},
			{name: "single character", topic: "Z", valid: true},
			{name: "punctuation", topic: "._-9", valid: true},
			{name: "maximum length", topic: strings.Repeat("a", 249), valid: true},
		} {
			t.Run(mode.name+"/"+tc.name, func(t *testing.T) {
				fields := mode.fields
				if !tc.omit {
					fields += `,"producerMonitoringTopic":` + strconv.Quote(tc.topic)
				}
				data := []byte(`{"producerKafkaConfig":{"seedBrokers":["127.0.0.1:19092"]},` + fields + `}`)
				cfg, err := config.GetKMonConfigFromBytes(&data)
				require.NoError(t, err)
				if !tc.valid {
					requireRejectedProducer(t, cfg, "producerMonitoringTopic")
					return
				}

				k, err := NewKMonFromConfig(cfg, context.Background())
				require.NoError(t, err)
				t.Cleanup(k.topicManager.admin.Close)
				require.Equal(t, tc.topic, k.topicManager.topicName)
				tm, err := NewTopicManagerFromConfig(cfg)
				require.NoError(t, err)
				t.Cleanup(tm.admin.Close)
				require.Equal(t, tc.topic, tm.topicName)
				m, err := NewMonitorFromConfig(cfg, 1)
				require.NoError(t, err)
				t.Cleanup(m.closeClients)
				require.Equal(t, tc.topic, m.producerTopic)
				require.Equal(t, mode.name == "mirror", m.isMirror)
			})
		}
	}
}

func TestTickerIntervals(t *testing.T) {
	cfg := config.KMonConfig{
		ProducerKafkaConfig:     &config.KafkaConfig{SeedBrokers: []string{"127.0.0.1:19092"}},
		ProducerMonitoringTopic: "probe",
	}
	t.Run("invalid explicit duration rejected before Start", func(t *testing.T) {
		client := &MockKgoClient{}
		require.PanicsWithValue(t, "sample frequency must be positive", func() {
			NewMonitorWithClients(client, "probe", client, "id", 1, 0, time.Minute, false)
		})
		require.PanicsWithValue(t, "statistics window must be positive", func() {
			NewMonitorWithClients(client, "probe", client, "id", 1, time.Second, -time.Second, false)
		})
	})
	for _, tc := range []struct{ name, fields string }{
		{"omitted", ""},
		{"zero", `,"sampleFrequencyMs":0,"statsWindowSeconds":0,"topicReconciliationFrequencyMin":0`},
	} {
		t.Run("defaults/"+tc.name, func(t *testing.T) {
			data := []byte(`{"producerKafkaConfig":{"seedBrokers":["127.0.0.1:19092"]},"producerMonitoringTopic":"probe"` + tc.fields + `}`)
			cfg, err := config.GetKMonConfigFromBytes(&data)
			require.NoError(t, err)
			_, window, err := validateMonitorConfig(cfg)
			require.NoError(t, err)
			require.Equal(t, time.Minute, window)
			k, err := NewKMonFromConfig(cfg, context.Background())
			require.NoError(t, err)
			t.Cleanup(k.topicManager.admin.Close)
			require.Equal(t, time.Hour, k.topicManager.reconciliationInterval)
			m, err := NewMonitorFromConfig(cfg, 1)
			require.NoError(t, err)
			t.Cleanup(m.closeClients)
			require.Equal(t, 100*time.Millisecond, m.sampleFrequency)
		})
	}
	for _, tc := range []struct {
		field string
		unit  time.Duration
	}{
		{"sampleFrequencyMs", time.Millisecond},
		{"statsWindowSeconds", time.Second},
		{"topicReconciliationFrequencyMin", time.Minute},
	} {
		t.Run(tc.field, func(t *testing.T) {
			values := []int{-1}
			if strconv.IntSize == 64 {
				limit := math.MaxInt64 / tc.unit
				// Include overflow that wraps back to a positive duration.
				values = append(values, int(limit)+1, 2*int(limit)+2)
			}
			for _, value := range values {
				invalid := cfg
				if tc.unit != time.Minute {
					if tc.unit == time.Second {
						invalid.StatsWindowSeconds = value
					} else {
						invalid.SampleFrequencyMs = value
					}
					m, err := NewMonitorFromConfig(&invalid, 1)
					require.ErrorContains(t, err, tc.field)
					require.Nil(t, m)
				} else {
					invalid.TopicReconciliationFrequencyMin = value
					tm, err := NewTopicManagerFromConfig(&invalid)
					require.ErrorContains(t, err, tc.field)
					require.Nil(t, tm)
				}
				k, err := NewKMonFromConfig(&invalid, context.Background())
				require.ErrorContains(t, err, tc.field)
				require.Nil(t, k)
			}
		})
	}
}

func TestProducerSeeds(t *testing.T) {
	for _, seeds := range [][]string{
		nil, {""}, {":9092"}, {"[]:9092"}, {"user@broker:9092"}, {"broker1,broker2:9092"},
		{"broker:0"}, {"broker:65536"}, {"broker:invalid"},
	} {
		t.Run(strings.Join(seeds, ","), func(t *testing.T) {
			cfg := &config.KMonConfig{
				ProducerKafkaConfig:     &config.KafkaConfig{SeedBrokers: seeds},
				ProducerMonitoringTopic: "source",
			}
			requireRejectedProducer(t, cfg, "producerKafkaConfig.seedBrokers")
			cfg.ProducerMonitoringTopic = ""
			requireRejectedProducer(t, cfg, "producerKafkaConfig.seedBrokers")
		})
	}
}

func TestMirrorConfig(t *testing.T) {
	valid := config.KMonConfig{
		ProducerKafkaConfig:     &config.KafkaConfig{SeedBrokers: []string{"127.0.0.1:19092"}},
		ConsumerKafkaConfig:     &config.KafkaConfig{SeedBrokers: []string{"127.0.0.1:29092"}},
		ProducerMonitoringTopic: "source",
		ConsumerMonitoringTopic: "mirror.probe-1",
	}
	t.Run("valid without connectivity", func(t *testing.T) {
		require.NoError(t, validateKafkaSeeds([]string{
			"broker", "broker:9092", "kafka-1.example.org.", "kafka_1", "127.0.0.1", "::1", "[::1]", "[::1]:9092", "[2001:db8::1]:9092", "[fe80::1%en0]:9092",
		}))
		k, err := NewKMonFromConfig(&valid, context.Background())
		require.NoError(t, err)
		t.Cleanup(k.topicManager.admin.Close)
	})
	t.Run("invalid consumer", func(t *testing.T) {
		for _, seeds := range [][]string{
			nil, {""}, {"[]"}, {"broker:invalid"}, {"broker:65536"},
			{"[::gg]:9092"}, {"broker", "[2001::db8::1]:9092"}, {"[::gg]"},
			{"kafka@localhost:9092"}, {"kafka1,kafka2:9092"}, {"kafka1,kafka2"}, {"host..name"},
		} {
			cfg := valid
			cfg.ConsumerKafkaConfig = &config.KafkaConfig{SeedBrokers: seeds}
			requireRejectedConfig(t, &cfg, "consumerKafkaConfig")
		}
	})
	t.Run("invalid destination", func(t *testing.T) {
		for _, name := range []string{"", " ", ".", "..", "bad/name", strings.Repeat("t", 250)} {
			cfg := valid
			cfg.ConsumerMonitoringTopic = name
			requireRejectedConfig(t, &cfg, "consumerMonitoringTopic")
		}
	})
}

func TestServiceConfigSnapshot(t *testing.T) {
	cfg := &config.KMonConfig{
		ProducerKafkaConfig:     &config.KafkaConfig{SeedBrokers: []string{"producer:9092"}},
		ConsumerKafkaConfig:     &config.KafkaConfig{SeedBrokers: []string{"consumer:9092"}},
		ProducerMonitoringTopic: "source",
		ConsumerMonitoringTopic: "destination",
		SampleFrequencyMs:       25,
	}
	before := cfg.String()
	k, err := NewKMonFromConfig(cfg, context.Background())
	require.NoError(t, err)
	t.Cleanup(k.topicManager.admin.Close)
	cfg.ProducerMonitoringTopic = "changed"
	cfg.ConsumerMonitoringTopic = ""
	cfg.ProducerKafkaConfig.SeedBrokers[0] = ""
	cfg.ConsumerKafkaConfig.SeedBrokers[0] = ""
	cfg.ConsumerKafkaConfig = nil
	cfg.SampleFrequencyMs = -1
	require.Equal(t, before, k.cfg.String())
	require.Equal(t, k.topicManager.topicName, k.cfg.ProducerMonitoringTopic)
	m, err := NewMonitorFromConfig(k.cfg, 3)
	require.NoError(t, err)
	t.Cleanup(m.closeClients)
	require.Equal(t, "source", m.producerTopic)
	require.Equal(t, "destination", m.consumerTopic)
	require.Equal(t, 25*time.Millisecond, m.sampleFrequency)
}
