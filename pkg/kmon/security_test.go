package kmon

import (
	"context"
	"testing"

	"github.com/pliu/kmon/pkg/clients"
	"github.com/pliu/kmon/pkg/config"
	"github.com/stretchr/testify/require"
)

// Valid settings must fail closed until the clients apply them.
func TestSecurityRefused(t *testing.T) {
	password := &config.Source{Env: "sentinel_name"}
	for _, tc := range []struct {
		name, valid, malformed string
		apply                  func(cfg *config.KafkaConfig, valid bool)
	}{
		{"TLS", "tls is not supported yet", "tls.serverName is invalid", func(cfg *config.KafkaConfig, valid bool) {
			cfg.TLS = &config.TLSConfig{}
			if !valid {
				cfg.TLS.ServerName = "sentinel:9093"
			}
		}},
		{"SASL", "sasl is not supported yet", "sasl.username is missing", func(cfg *config.KafkaConfig, valid bool) {
			cfg.SASL = &config.SASLConfig{Mechanism: "PLAIN", Password: password}
			if valid {
				cfg.SASL.Username = "sentinel"
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, valid := range []bool{true, false} {
				detail := tc.malformed
				if valid {
					detail = tc.valid
				}
				secured := &config.KafkaConfig{SeedBrokers: []string{"127.0.0.1:19092"}}
				tc.apply(secured, valid)
				plain := &config.KafkaConfig{SeedBrokers: []string{"127.0.0.1:29092"}}

				producer := &config.KMonConfig{ProducerKafkaConfig: secured, ProducerMonitoringTopic: "source"}
				requireRejectedProducer(t, producer, "producerKafkaConfig."+detail)
				mirror := &config.KMonConfig{
					ProducerKafkaConfig: secured, ProducerMonitoringTopic: "source",
					ConsumerKafkaConfig: plain, ConsumerMonitoringTopic: "destination",
				}
				requireRejectedProducer(t, mirror, "producerKafkaConfig."+detail)

				mirror.ProducerKafkaConfig, mirror.ConsumerKafkaConfig = plain, secured
				requireRejectedProducer(t, mirror, "consumerKafkaConfig."+detail)
				_, err := NewKMonFromConfig(mirror, context.Background())
				require.NotContains(t, err.Error(), "sentinel")

				// Security is the last check on each side.
				producer.ProducerMonitoringTopic = ""
				requireRejectedProducer(t, producer, "producerMonitoringTopic")
				mirror.ConsumerMonitoringTopic = ""
				requireRejectedConfig(t, mirror, "consumerMonitoringTopic")
			}

			secured := &config.KafkaConfig{SeedBrokers: []string{"127.0.0.1:19092"}}
			tc.apply(secured, true)
			client, err := clients.GetFranzGoClient(secured)
			require.ErrorContains(t, err, "not supported yet")
			require.Nil(t, client)
			client, err = clients.GetProbeClient(secured, 5, probeDeliveryBudget)
			require.ErrorContains(t, err, "not supported yet")
			require.Nil(t, client)
		})
	}
}
