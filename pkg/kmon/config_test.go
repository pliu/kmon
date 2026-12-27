package kmon

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/phuslu/log"
	"github.com/pliu/kmon/pkg/clients"
	"github.com/pliu/kmon/pkg/config"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl"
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
	authority := newAuthority(t, "snapshot CA")
	certificate, key := authority.issue(t, "kmon")
	dir := t.TempDir()
	// Name each secret after its side, so mixing them up shows.
	secured := func(side string) *config.KafkaConfig {
		file := func(name string, data []byte) *config.Source {
			path := filepath.Join(dir, side+"-"+name)
			require.NoError(t, os.WriteFile(path, data, 0o600))
			return &config.Source{File: path}
		}
		return &config.KafkaConfig{
			SeedBrokers: []string{side + ":9092"},
			TLS: &config.TLSConfig{
				CA: file("ca", authority.pem), ServerName: side + ".example.com",
				Certificate: file("certificate", certificate), PrivateKey: file("key", key),
			},
			SASL: &config.SASLConfig{Mechanism: "SCRAM-SHA-512", Username: side, Password: file("password", []byte(side+"-password"))},
		}
	}
	cfg := &config.KMonConfig{
		ProducerKafkaConfig:     secured("producer"),
		ConsumerKafkaConfig:     secured("consumer"),
		ProducerMonitoringTopic: "source",
		ConsumerMonitoringTopic: "destination",
		SampleFrequencyMs:       25,
	}
	before, err := json.Marshal(cfg)
	require.NoError(t, err)
	k, err := NewKMonFromConfig(cfg, context.Background())
	require.NoError(t, err)
	t.Cleanup(k.topicManager.admin.Close)
	cfg.ProducerMonitoringTopic = "changed"
	cfg.ConsumerMonitoringTopic = ""
	for _, kafka := range []*config.KafkaConfig{cfg.ProducerKafkaConfig, cfg.ConsumerKafkaConfig} {
		kafka.SeedBrokers[0] = ""
		for _, source := range []*config.Source{kafka.TLS.CA, kafka.TLS.Certificate, kafka.TLS.PrivateKey, kafka.SASL.Password} {
			require.NoError(t, os.Remove(source.File))
			*source = config.Source{Env: "changed"}
		}
		*kafka.TLS = config.TLSConfig{ServerName: "changed"}
		*kafka.SASL = config.SASLConfig{Mechanism: "PLAIN", Username: "changed"}
		kafka.TLS, kafka.SASL = nil, nil
	}
	cfg.ConsumerKafkaConfig = nil
	cfg.SampleFrequencyMs = -1
	after, err := json.Marshal(k.cfg) // String would hide the sources.
	require.NoError(t, err)
	require.Equal(t, string(before), string(after))
	require.Equal(t, k.topicManager.topicName, k.cfg.ProducerMonitoringTopic)
	m, err := NewMonitorFromConfig(k.cfg, 3)
	require.NoError(t, err)
	t.Cleanup(m.closeClients)
	require.Equal(t, "source", m.producerTopic)
	require.Equal(t, "destination", m.consumerTopic)
	require.Equal(t, 25*time.Millisecond, m.sampleFrequency)

	renewed, err := m.consumerFactory()
	require.NoError(t, err)
	t.Cleanup(renewed.Close)
	for _, tc := range []struct {
		side   string
		client clients.KgoClient
		cfg    *config.KafkaConfig
	}{
		{"producer", k.topicManager.admin.(kafkaTopicAdmin).Requestor.(*kgo.Client), k.cfg.ProducerKafkaConfig},
		{"producer", m.producerClient, k.cfg.ProducerKafkaConfig},
		{"consumer", m.consumerClient, k.cfg.ConsumerKafkaConfig},
		{"consumer", renewed, k.cfg.ConsumerKafkaConfig},
	} {
		client := tc.client.(*kgo.Client)
		settings := client.OptValue(kgo.DialTLSConfig).(*tls.Config)
		require.Equal(t, tc.side+".example.com", settings.ServerName)
		require.NotNil(t, settings.RootCAs)
		require.Len(t, settings.Certificates, 1)
		mechanisms := client.OptValue(kgo.SASL).([]sasl.Mechanism)
		require.Len(t, mechanisms, 1)
		require.Equal(t, "SCRAM-SHA-512", mechanisms[0].Name())
		_, username, password, ok := tc.cfg.Security().SASL()
		require.True(t, ok)
		require.Equal(t, tc.side, username)
		require.Equal(t, tc.side+"-password", password)
	}
}

func TestExposedPasswordWarning(t *testing.T) {
	t.Setenv("KMON_TEST_SENTINEL", "sentinel")
	kafka := func(mechanism string, encrypted bool) *config.KafkaConfig {
		cfg := &config.KafkaConfig{SeedBrokers: []string{"127.0.0.1:19092"}}
		if mechanism != "" {
			cfg.SASL = &config.SASLConfig{Mechanism: mechanism, Username: "sentinel", Password: &config.Source{Env: "KMON_TEST_SENTINEL"}}
		}
		if encrypted {
			cfg.TLS = &config.TLSConfig{}
		}
		return cfg
	}
	exposed, encrypted, scram, plaintext := kafka("PLAIN", false), kafka("PLAIN", true), kafka("SCRAM-SHA-512", false), kafka("", false)
	loaded, err := exposed.LoadSecurity()
	require.NoError(t, err)
	for _, tc := range []struct {
		name               string
		producer, consumer *config.KafkaConfig
		want               []string
	}{
		{name: "PLAIN without TLS", producer: exposed, want: []string{"producerKafkaConfig"}},
		{name: "already loaded", producer: loaded, want: []string{"producerKafkaConfig"}},
		{name: "producer only", producer: exposed, consumer: encrypted, want: []string{"producerKafkaConfig"}},
		{name: "consumer only", producer: encrypted, consumer: exposed, want: []string{"consumerKafkaConfig"}},
		{name: "both sides", producer: exposed, consumer: exposed, want: []string{"producerKafkaConfig", "consumerKafkaConfig"}},
		{name: "PLAIN with TLS", producer: encrypted, consumer: encrypted},
		{name: "SCRAM without TLS", producer: scram, consumer: scram},
		{name: "plaintext", producer: plaintext, consumer: plaintext},
		{name: "ordinary plaintext", producer: plaintext},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var output bytes.Buffer
			original := log.DefaultLogger
			t.Cleanup(func() { log.DefaultLogger = original })
			log.DefaultLogger = log.Logger{Writer: log.IOWriter{Writer: &output}}

			k, err := NewKMonFromConfig(&config.KMonConfig{
				ProducerKafkaConfig: tc.producer, ProducerMonitoringTopic: "source",
				ConsumerKafkaConfig: tc.consumer, ConsumerMonitoringTopic: "destination",
			}, context.Background())
			require.NoError(t, err)
			t.Cleanup(k.topicManager.admin.Close)
			var warned []string
			for _, line := range strings.Split(strings.TrimSpace(output.String()), "\n") {
				if line == "" {
					continue
				}
				var entry struct{ Level, Message string }
				require.NoError(t, json.Unmarshal([]byte(line), &entry))
				require.Equal(t, "warn", entry.Level)
				object, ok := strings.CutSuffix(entry.Message, " uses PLAIN without TLS and sends its password unencrypted")
				require.True(t, ok, entry.Message)
				warned = append(warned, object)
			}
			require.Equal(t, tc.want, warned)

			// Neither a replacement monitor nor a renewed consumer repeats it.
			output.Reset()
			for range 2 {
				m, err := k.newMonitor(k.cfg, 1)
				require.NoError(t, err)
				t.Cleanup(m.closeClients)
				if m.isMirror {
					renewed, err := m.consumerFactory()
					require.NoError(t, err)
					t.Cleanup(renewed.Close)
				}
			}
			require.Empty(t, output.String())
		})
	}
}

// Every constructor checks both sides before it reads a source, and reads the
// producer's sources before the consumer's.
func TestSecurityFailures(t *testing.T) {
	gone := filepath.Join(t.TempDir(), "sentinel")
	malformed := func(cfg *config.KafkaConfig) { cfg.TLS = &config.TLSConfig{ServerName: "sentinel:9093"} }
	unreadable := func(cfg *config.KafkaConfig) {
		cfg.SASL = &config.SASLConfig{Mechanism: "PLAIN", Username: "sentinel", Password: &config.Source{File: gone}}
	}
	plain := func(*config.KafkaConfig) {}
	t.Setenv("KMON_TEST_SENTINEL", "sentinel")
	// Load one setting, then add the other.
	addedTLS := func(cfg *config.KafkaConfig) {
		cfg.SASL = &config.SASLConfig{Mechanism: "PLAIN", Username: "sentinel", Password: &config.Source{Env: "KMON_TEST_SENTINEL"}}
		loaded, err := cfg.LoadSecurity()
		require.NoError(t, err)
		*cfg = *loaded
		cfg.TLS = &config.TLSConfig{}
	}
	addedSASL := func(cfg *config.KafkaConfig) {
		cfg.TLS = &config.TLSConfig{}
		loaded, err := cfg.LoadSecurity()
		require.NoError(t, err)
		*cfg = *loaded
		cfg.SASL = &config.SASLConfig{Mechanism: "PLAIN", Username: "sentinel", Password: &config.Source{Env: "KMON_TEST_SENTINEL"}}
	}
	const (
		badShape  = "KafkaConfig.tls.serverName is invalid"
		badSource = "KafkaConfig.sasl.password is missing"
		lateTLS   = "KafkaConfig.tls is invalid"
		lateSASL  = "KafkaConfig.sasl is invalid"
	)
	for _, tc := range []struct {
		name               string
		producer, consumer func(*config.KafkaConfig)
		change             func(*config.KMonConfig)
		want               string
		managerWant        string // Empty when the manager alone accepts the config.
	}{
		{name: "producer shape", producer: malformed, consumer: plain, want: "producer" + badShape, managerWant: "producer" + badShape},
		{name: "consumer shape", producer: plain, consumer: malformed, want: "consumer" + badShape},
		{name: "consumer shape first", producer: malformed, consumer: malformed, want: "consumer" + badShape, managerWant: "producer" + badShape},
		{name: "producer source", producer: unreadable, consumer: plain, want: "producer" + badSource, managerWant: "producer" + badSource},
		{name: "consumer source", producer: plain, consumer: unreadable, want: "consumer" + badSource},
		{name: "producer source first", producer: unreadable, consumer: unreadable, want: "producer" + badSource, managerWant: "producer" + badSource},
		{name: "consumer shape before any source", producer: unreadable, consumer: malformed, want: "consumer" + badShape, managerWant: "producer" + badSource},
		{name: "producer shape before any source", producer: malformed, consumer: unreadable, want: "producer" + badShape, managerWant: "producer" + badShape},
		{name: "producer TLS added after loading", producer: addedTLS, consumer: plain, want: "producer" + lateTLS, managerWant: "producer" + lateTLS},
		{name: "producer SASL added after loading", producer: addedSASL, consumer: plain, want: "producer" + lateSASL, managerWant: "producer" + lateSASL},
		{name: "consumer TLS added after loading", producer: plain, consumer: addedTLS, want: "consumer" + lateTLS},
		{name: "consumer SASL added after loading", producer: plain, consumer: addedSASL, want: "consumer" + lateSASL},
		{
			name: "topics before security", producer: malformed, consumer: malformed,
			change: func(cfg *config.KMonConfig) { cfg.ProducerMonitoringTopic, cfg.ConsumerMonitoringTopic = "", "" },
			want:   "consumerMonitoringTopic must", managerWant: "producerMonitoringTopic must",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &config.KMonConfig{
				ProducerKafkaConfig: &config.KafkaConfig{SeedBrokers: []string{"127.0.0.1:19092"}}, ProducerMonitoringTopic: "source",
				ConsumerKafkaConfig: &config.KafkaConfig{SeedBrokers: []string{"127.0.0.1:29092"}}, ConsumerMonitoringTopic: "destination",
			}
			tc.producer(cfg.ProducerKafkaConfig)
			tc.consumer(cfg.ConsumerKafkaConfig)
			if tc.change != nil {
				tc.change(cfg)
			}
			requireRejectedConfig(t, cfg, tc.want)
			_, err := NewKMonFromConfig(cfg, context.Background())
			require.NotContains(t, err.Error(), "sentinel")

			tm, err := NewTopicManagerFromConfig(cfg)
			if tc.managerWant == "" {
				require.NoError(t, err)
				t.Cleanup(tm.admin.Close)
				return
			}
			require.ErrorContains(t, err, tc.managerWant)
			require.NotContains(t, err.Error(), "sentinel")
			require.Nil(t, tm)

			// The interval is the manager's first check and needs no source.
			cfg.ConsumerKafkaConfig = nil
			cfg.TopicReconciliationFrequencyMin = -1
			_, err = NewKMonFromConfig(cfg, context.Background())
			require.ErrorContains(t, err, "topicReconciliationFrequencyMin")
		})
	}
}
