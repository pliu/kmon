package clients

import (
	"context"
	"crypto/tls"
	"encoding/base64"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/pliu/kmon/pkg/config"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl"
)

const passwordVariable = "KMON_TEST_PASSWORD"

func securedConfig() *config.KafkaConfig {
	return &config.KafkaConfig{
		SeedBrokers: []string{"127.0.0.1:19092"},
		TLS:         &config.TLSConfig{ServerName: "broker"},
		SASL:        &config.SASLConfig{Mechanism: "SCRAM-SHA-256", Username: "user", Password: &config.Source{Env: passwordVariable}},
	}
}

func TestClientSecurity(t *testing.T) {
	factories := map[string]func(*config.KafkaConfig) (*kgo.Client, error){
		"general": func(cfg *config.KafkaConfig) (*kgo.Client, error) { return GetFranzGoClient(cfg) },
		"probe":   func(cfg *config.KafkaConfig) (*kgo.Client, error) { return GetProbeClient(cfg, 5, time.Second) },
	}
	for name, create := range factories {
		t.Run(name, func(t *testing.T) {
			t.Run("loads an unloaded config", func(t *testing.T) {
				t.Setenv(passwordVariable, "password")
				for _, mechanism := range []string{"PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"} {
					cfg := securedConfig()
					cfg.SASL.Mechanism = mechanism
					client, err := create(cfg)
					require.NoError(t, err)
					t.Cleanup(client.Close)
					require.Equal(t, "broker", client.OptValue(kgo.DialTLSConfig).(*tls.Config).ServerName)
					mechanisms := client.OptValue(kgo.SASL).([]sasl.Mechanism)
					require.Len(t, mechanisms, 1)
					require.Equal(t, mechanism, mechanisms[0].Name())
				}
			})

			t.Run("fails closed", func(t *testing.T) {
				t.Setenv(passwordVariable, "") // Restores the original value.
				require.NoError(t, os.Unsetenv(passwordVariable))
				client, err := create(securedConfig())
				require.EqualError(t, err, "sasl.password is missing")
				require.Nil(t, client)

				// Loading twice does not pick up settings changed in between.
				t.Setenv(passwordVariable, "password")
				for want, remove := range map[string]func(*config.KafkaConfig){
					"tls is invalid":  func(cfg *config.KafkaConfig) { cfg.TLS = nil },
					"sasl is invalid": func(cfg *config.KafkaConfig) { cfg.SASL = nil },
				} {
					cfg := securedConfig()
					remove(cfg)
					loaded, err := cfg.LoadSecurity()
					require.NoError(t, err)
					loaded.TLS, loaded.SASL = securedConfig().TLS, securedConfig().SASL
					client, err := create(loaded)
					require.ErrorContains(t, err, want)
					require.Nil(t, client)
				}

				// A copy pointed at another cluster must not send this one's
				// credentials there.
				loaded, err := securedConfig().LoadSecurity()
				require.NoError(t, err)
				other := loaded.Clone()
				other.SeedBrokers = []string{"127.0.0.1:29092"}
				other.SASL = &config.SASLConfig{Mechanism: "SCRAM-SHA-512", Username: "other", Password: &config.Source{File: "/missing"}}
				client, err = create(other)
				require.ErrorContains(t, err, "sasl is invalid")
				require.Nil(t, client)
			})
		})
	}
}

func TestSASLErrorText(t *testing.T) {
	const fixed = "SASL authentication exchange failed"
	start := func(t *testing.T, name, username string) (sasl.Session, []byte, error) {
		t.Helper()
		mechanism, err := saslMechanism(name, username, "password")
		require.NoError(t, err)
		require.Equal(t, name, mechanism.Name())
		return quietMechanism{mechanism}.Authenticate(context.Background(), "broker:9092")
	}

	_, _, err := start(t, "PLAIN", "")
	require.EqualError(t, err, fixed)
	session, first, err := start(t, "PLAIN", "user")
	require.NoError(t, err)
	require.Equal(t, "\x00user\x00password", string(first))
	done, _, err := session.Challenge(nil)
	require.NoError(t, err)
	require.True(t, done)

	for _, name := range []string{"SCRAM-SHA-256", "SCRAM-SHA-512"} {
		t.Run(name, func(t *testing.T) {
			session, _, err := start(t, name, "user")
			require.NoError(t, err)
			_, _, err = session.Challenge([]byte("sentinel,b,c"))
			require.EqualError(t, err, fixed)

			// This library error would quote the expected signature.
			session, first, err := start(t, name, "user")
			require.NoError(t, err)
			_, nonce, ok := strings.Cut(string(first), ",r=")
			require.True(t, ok)
			salt := base64.StdEncoding.EncodeToString([]byte("salt"))
			done, next, err := session.Challenge([]byte("r=" + nonce + "server,s=" + salt + ",i=4096"))
			require.NoError(t, err)
			require.False(t, done)
			require.NotEmpty(t, next)
			done, _, err = session.Challenge([]byte("v=sentinel"))
			require.EqualError(t, err, fixed)
			require.False(t, done)
		})
	}
}
