package config

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestJSONConfig(t *testing.T) {
	example, err := os.ReadFile("../../test_config.json")
	require.NoError(t, err)
	local := &KafkaConfig{SeedBrokers: []string{"localhost:10000"}}
	for _, tc := range []struct {
		name, input string
		want        KMonConfig
	}{
		{"empty object", " \t{}\r\n", KMonConfig{}},
		{"zero timings", `{"sampleFrequencyMs":0,"statsWindowSeconds":0,"topicReconciliationFrequencyMin":0}`, KMonConfig{}},
		{"test_config.json", string(example), KMonConfig{
			ProducerKafkaConfig:     local,
			ProducerMonitoringTopic: "real-run",
		}},
		{"probe.json", `
{
  "producerKafkaConfig": { "seedBrokers": ["localhost:10000"] },
  "producerMonitoringTopic": "kmon-probe",
  "sampleFrequencyMs": 100
}
`, KMonConfig{
			ProducerKafkaConfig:     local,
			ProducerMonitoringTopic: "kmon-probe",
			SampleFrequencyMs:       100,
		}},
		{"mirror", `{
			"producerKafkaConfig":{"seedBrokers":["localhost:10000"]},
			"producerMonitoringTopic":"source",
			"consumerKafkaConfig":{"seedBrokers":["one","two"]},
			"consumerMonitoringTopic":"destination",
			"sampleFrequencyMs":25,
			"statsWindowSeconds":15,
			"topicReconciliationFrequencyMin":5
		}`, KMonConfig{
			ProducerKafkaConfig:             local,
			ProducerMonitoringTopic:         "source",
			ConsumerKafkaConfig:             &KafkaConfig{SeedBrokers: []string{"one", "two"}},
			ConsumerMonitoringTopic:         "destination",
			SampleFrequencyMs:               25,
			StatsWindowSeconds:              15,
			TopicReconciliationFrequencyMin: 5,
		}},
		{"case and duplicates", `{
			"PRODUCERKAFKACONFIG":{"SeedBrokers":["localhost:10000"]},
			"producerMonitoringTopic":"first","producerMonitoringTopic":"last",
			"sampleFrequencyMs":10,"SAMPLEFREQUENCYMS":25
		}`, KMonConfig{
			ProducerKafkaConfig:     local,
			ProducerMonitoringTopic: "last",
			SampleFrequencyMs:       25,
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := []byte(tc.input)
			cfg, err := GetKMonConfigFromBytes(&data)
			require.NoError(t, err)
			require.Equal(t, &tc.want, cfg)
		})
	}

	const overflow = "987654321098765432109876543210"
	for _, tc := range []struct {
		name, input, detail string
	}{
		{"empty", "", ""},
		{"whitespace", " \n\t ", ""},
		{"null", "null", ""},
		{"array", `["private"]`, ""},
		{"string", `"private"`, ""},
		{"number", overflow, ""},
		{"boolean", "true", ""},
		{"YAML", "producerMonitoringTopic: private", "invalid syntax at byte 1"},
		{"malformed", `{"producerMonitoringTopic":private}`, "invalid syntax at byte 28"},
		{"truncated", `{"producerMonitoringTopic":"private"`, "incomplete JSON"},
		{"second object", `{}{"producerMonitoringTopic":"private"}`, "unexpected trailing input"},
		{"extra null", `{} null`, "unexpected trailing input"},
		{"extra scalar", `{} "private"`, "unexpected trailing input"},
		{"garbage", `{} private`, "unexpected trailing input"},
		{"overflow", `{"sampleFrequencyMs":` + overflow + `}`, "sampleFrequencyMs expected integer"},
		{"null frequency", `{"sampleFrequencyMs":null}`, "sampleFrequencyMs expected integer"},
		{"null window", `{"statsWindowSeconds":null}`, "statsWindowSeconds expected integer"},
		{"null reconciliation", `{"topicReconciliationFrequencyMin":null}`, "topicReconciliationFrequencyMin expected integer"},
		{"null before duplicate", `{"SAMPLEFREQUENCYMS":null,"sampleFrequencyMs":100}`, "sampleFrequencyMs expected integer"},
		{"null after duplicate", `{"statsWindowSeconds":5,"statsWindowSeconds":null}`, "statsWindowSeconds expected integer"},
		{"wrong interval", `{"statsWindowSeconds":"private"}`, "statsWindowSeconds expected integer"},
		{"wrong topic", `{"producerMonitoringTopic":` + overflow + `}`, "producerMonitoringTopic expected string"},
		{"wrong Kafka config", `{"consumerKafkaConfig":"private"}`, "consumerKafkaConfig expected object"},
		{"wrong seeds", `{"producerKafkaConfig":{"seedBrokers":"private"}}`, "producerKafkaConfig.seedBrokers expected array of strings"},
		{"wrong element", `{"consumerKafkaConfig":{"seedBrokers":["private",42]}}`, "consumerKafkaConfig.seedBrokers expected string"},
		{"typo", `{"sampleFrequencyMillis":"private"}`, `unknown field "sampleFrequencyMillis"`},
		{"TLS", `{"tls":"private"}`, `unknown field "tls"`},
		{"SASL", `{"sasl":{"password":"private"}}`, `unknown field "sasl"`},
		{"producer", `{"producerKafkaConfig":{"sasl":"private"}}`, "producerKafkaConfig.sasl expected object"},
		{"consumer", `{"consumerKafkaConfig":{"tls":"private"}}`, "consumerKafkaConfig.tls expected object"},
		{"quoted name", `{"bad\"\nkey":"private"}`, `unknown field "bad\"\nkey"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := []byte(tc.input)
			cfg, err := GetKMonConfigFromBytes(&data)
			require.Nil(t, cfg)
			want := "one JSON configuration object is required"
			if tc.detail != "" {
				want += ": " + tc.detail
			}
			require.EqualError(t, err, want)
			for _, value := range []string{"private", overflow, "'p'", "\n"} {
				require.NotContains(t, err.Error(), value)
			}
		})
	}
}
