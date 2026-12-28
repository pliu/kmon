package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/pliu/kmon/pkg/config"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/sasl/plain"
)

const secureTopic = "secure-process-test"

// certificates holds a CA and one pair it signed, which the broker and every
// client present.
type certificates struct{ ca, certificate, key []byte }

func newCertificates(t *testing.T) certificates {
	t.Helper()
	sign := func(template, parent *x509.Certificate, signer *ecdsa.PrivateKey) ([]byte, *ecdsa.PrivateKey) {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		require.NoError(t, err)
		if signer == nil {
			signer = key
		}
		template.SerialNumber = big.NewInt(1)
		template.NotBefore = time.Now().Add(-time.Hour)
		template.NotAfter = time.Now().Add(time.Hour)
		der, err := x509.CreateCertificate(rand.Reader, template, parent, key.Public(), signer)
		require.NoError(t, err)
		return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), key
	}
	authority := &x509.Certificate{IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	ca, signer := sign(authority, authority, nil)
	certificate, private := sign(&x509.Certificate{
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
	}, authority, signer)
	der, err := x509.MarshalPKCS8PrivateKey(private)
	require.NoError(t, err)
	return certificates{ca, certificate, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})}
}

// config suits both ends of a connection and makes the broker require mutual TLS.
func (c certificates) config(t *testing.T) *tls.Config {
	t.Helper()
	pair, err := tls.X509KeyPair(c.certificate, c.key)
	require.NoError(t, err)
	pool := x509.NewCertPool()
	require.True(t, pool.AppendCertsFromPEM(c.ca))
	return &tls.Config{
		Certificates: []tls.Certificate{pair}, RootCAs: pool,
		ClientCAs: pool, ClientAuth: tls.RequireAndVerifyClientCert,
	}
}

// secrets collects a child's files and variables along with every text that
// must stay out of its output.
type secrets struct {
	dir       string
	env       []string
	sentinels []string
}

func (s *secrets) file(t *testing.T, name string, data []byte) *config.Source {
	t.Helper()
	path := filepath.Join(s.dir, name)
	require.NoError(t, os.WriteFile(path, data, 0o600))
	s.sentinels = append(s.sentinels, name)
	return &config.Source{File: path}
}

func (s *secrets) variable(name string, data []byte) *config.Source {
	s.env = append(s.env, name+"="+string(data))
	s.sentinels = append(s.sentinels, name)
	return &config.Source{Env: name}
}

func (s *secrets) sasl(mechanism, username, password string, source *config.Source) *config.SASLConfig {
	s.sentinels = append(s.sentinels, username, password)
	return &config.SASLConfig{Mechanism: mechanism, Username: username, Password: source}
}

// hideKey splits the key into lines, because the log escapes newlines.
func (s *secrets) hideKey(key []byte) {
	s.sentinels = append(s.sentinels, strings.Split(strings.TrimSpace(string(key)), "\n")...)
}

const (
	producerPassword = "sentinel-producer-password"
	consumerPassword = "sentinel-consumer-password"
)

// secureProducer reads its password from a variable and its key from a file.
func (s *secrets) secureProducer(t *testing.T, seed, mechanism string, certs *certificates) *config.KafkaConfig {
	t.Helper()
	cfg := &config.KafkaConfig{
		SeedBrokers: []string{seed},
		SASL: s.sasl(mechanism, "sentinel-producer-user", producerPassword,
			s.variable("SENTINEL_PRODUCER_VARIABLE", []byte(producerPassword))),
	}
	if certs != nil {
		s.hideKey(certs.key)
		cfg.TLS = &config.TLSConfig{
			CA:          s.file(t, "sentinel-producer-ca-file", certs.ca),
			Certificate: s.file(t, "sentinel-producer-certificate-file", certs.certificate),
			PrivateKey:  s.file(t, "sentinel-producer-key-file", certs.key),
		}
	}
	return cfg
}

// secureConsumer swaps the kinds of source and uses its own user and mechanism.
func (s *secrets) secureConsumer(t *testing.T, seed string, certs *certificates) *config.KafkaConfig {
	t.Helper()
	s.hideKey(certs.key)
	return &config.KafkaConfig{
		SeedBrokers: []string{seed},
		SASL: s.sasl("SCRAM-SHA-256", "sentinel-consumer-user", consumerPassword,
			s.file(t, "sentinel-consumer-password-file", []byte(consumerPassword+"\n"))),
		TLS: &config.TLSConfig{
			CA:          s.file(t, "sentinel-consumer-ca-file", certs.ca),
			Certificate: s.file(t, "sentinel-consumer-certificate-file", certs.certificate),
			PrivateKey:  s.variable("SENTINEL_CONSUMER_VARIABLE", certs.key),
		},
	}
}

// kfake rejects explicit replica assignments, so create the topic up front
// with the settings kmon adopts.
func createManagedTopic(t *testing.T, seeds []string, opts ...kgo.Opt) {
	t.Helper()
	client, err := kgo.NewClient(append(opts, kgo.SeedBrokers(seeds...))...)
	require.NoError(t, err)
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := kadm.NewClient(client).CreateTopic(ctx, 1, 1, map[string]*string{
		"message.timestamp.type": kadm.StringPtr("LogAppendTime"),
		"min.insync.replicas":    kadm.StringPtr("1"),
		"retention.ms":           kadm.StringPtr("1800000"),
	}, secureTopic)
	require.NoError(t, err)
	require.NoError(t, resp.Err)
}

// secureChild is a running kmon. Its checks poll until done reports true and
// examine the HTTP results on every poll.
type secureChild struct {
	*childProcess
	port     string
	launched time.Time
}

func (c *secureChild) status(t *testing.T, path string) int {
	t.Helper()
	r := request("http://127.0.0.1:"+c.port, path)
	require.NoError(t, r.err, path)
	return r.status
}

func (c *secureChild) metrics(t *testing.T) map[string]float64 {
	t.Helper()
	r := request("http://127.0.0.1:"+c.port, "/metrics")
	require.NoError(t, r.err)
	require.Equal(t, http.StatusOK, r.status)
	samples := make(map[string]float64)
	for _, line := range strings.Split(r.body, "\n") {
		if name, text, ok := strings.Cut(line, " "); ok && strings.HasPrefix(name, "kmon_") {
			value, err := strconv.ParseFloat(text, 64)
			require.NoError(t, err)
			samples[name] = value
		}
	}
	return samples
}

// Each poll opens new connections, so keep the rate low enough for many
// children to share the host's ports.
const pollInterval = 250 * time.Millisecond

func (c *secureChild) awaitReady(t *testing.T) {
	t.Helper()
	for {
		require.Equal(t, http.StatusOK, c.status(t, "/healthz"))
		ready := c.status(t, "/ready")
		require.Less(t, time.Since(c.launched), 15*time.Second)
		if ready == http.StatusOK {
			return
		}
		require.Equal(t, http.StatusServiceUnavailable, ready)
		time.Sleep(pollInterval)
	}
}

// staysUnready checks one last time after done, so the whole case is covered.
func (c *secureChild) staysUnready(t *testing.T, limit time.Duration, done func(map[string]float64) bool) {
	t.Helper()
	for finished := false; ; time.Sleep(pollInterval) {
		require.Equal(t, http.StatusServiceUnavailable, c.status(t, "/ready"))
		require.Equal(t, http.StatusOK, c.status(t, "/healthz"))
		if finished {
			return
		}
		require.Less(t, time.Since(c.launched), limit)
		finished = done(c.metrics(t))
	}
}

const (
	producedSeries    = `kmon_produce_message_count{partition="0"}`
	lastConsumeSeries = `kmon_last_successful_consume_timestamp_seconds{partition="0"}`
	fetchErrorSeries  = `kmon_consume_message_failure_count{partition="0"}`
	failuresSeries    = "kmon_reconciliation_failures_total"
	presentSeries     = "kmon_monitor_present"
)

// failsReconciliation waits for a number of failed passes.
func failsReconciliation(passes int, limit time.Duration, cause string) func(*testing.T, *secureChild) {
	return func(t *testing.T, c *secureChild) {
		t.Helper()
		c.staysUnready(t, limit, func(samples map[string]float64) bool {
			require.Zero(t, samples[presentSeries])
			return samples[failuresSeries] >= float64(passes) &&
				strings.Count(c.log.String(), "failed to reconcile topic") >= passes
		})
		require.Contains(t, c.log.String(), cause)
	}
}

// rejectedMirrorConsumer checks the symptoms listed in the README.
func rejectedMirrorConsumer(t *testing.T, c *secureChild) {
	t.Helper()
	var last float64
	var since time.Time
	rises := 0
	c.staysUnready(t, 30*time.Second, func(samples map[string]float64) bool {
		require.Zero(t, samples[lastConsumeSeries])
		require.Zero(t, samples[fetchErrorSeries])
		require.Zero(t, samples[failuresSeries])
		produced := samples[producedSeries]
		if since.IsZero() {
			// The first batch precedes the warmup. Wait for regular sampling.
			if produced > 1 {
				last, since = produced, time.Now()
			}
			return false
		}
		if time.Since(since) < 2*time.Second {
			return false
		}
		require.Greater(t, produced, last)
		last, since = produced, time.Now()
		rises++
		require.Contains(t, samples, lastConsumeSeries)
		require.EqualValues(t, 1, samples[presentSeries])
		return rises == 5
	})
	require.NotContains(t, c.log.String(), `"level":"error"`)
}

func TestSecureProcess(t *testing.T) {
	binary := buildBinary(t)
	certs, unrelated := newCertificates(t), newCertificates(t)
	ready := func(t *testing.T, c *secureChild) {
		t.Helper()
		c.awaitReady(t)
	}

	for _, tc := range []struct {
		name           string
		mechanism      string // SCRAM-SHA-512 by default.
		brokerPassword string // The producer's own password by default.
		withoutTLS     bool
		mirror         bool
		absent         bool // Leave the topic out.
		untrusted      func(*config.KMonConfig) *config.KafkaConfig
		control        func(cluster *kfake.Cluster, message string)
		check          func(*testing.T, *secureChild)
		warnings       int
	}{
		{name: "valid", check: ready},
		{
			name:      "unrelated CA",
			untrusted: func(cfg *config.KMonConfig) *config.KafkaConfig { return cfg.ProducerKafkaConfig },
			check:     failsReconciliation(2, 40*time.Second, "certificate signed by unknown authority"),
		},
		{
			name: "wrong password", brokerPassword: "another-password",
			check: failsReconciliation(1, 40*time.Second, "failed to reconcile topic"),
		},
		{
			name: "SASL rejection text",
			control: func(cluster *kfake.Cluster, message string) {
				cluster.ControlKey(int16(kmsg.SASLAuthenticate), func(req kmsg.Request) (kmsg.Response, error, bool) {
					cluster.KeepControl()
					resp := req.ResponseKind().(*kmsg.SASLAuthenticateResponse)
					resp.ErrorCode, resp.ErrorMessage = kerr.SaslAuthenticationFailed.Code, &message
					return resp, nil, true
				})
			},
			check: failsReconciliation(1, 40*time.Second, "SASL_AUTHENTICATION_FAILED"),
		},
		{
			name: "SASL failure text with a generic code",
			control: func(cluster *kfake.Cluster, message string) {
				cluster.ControlKey(int16(kmsg.SASLAuthenticate), func(req kmsg.Request) (kmsg.Response, error, bool) {
					cluster.KeepControl()
					resp := req.ResponseKind().(*kmsg.SASLAuthenticateResponse)
					resp.ErrorCode, resp.ErrorMessage = kerr.UnknownServerError.Code, &message
					return resp, nil, true
				})
			},
			check: failsReconciliation(1, 40*time.Second, "UNKNOWN_SERVER_ERROR"),
		},
		{
			name: "topic creation rejection text", absent: true,
			control: func(cluster *kfake.Cluster, message string) {
				cluster.ControlKey(int16(kmsg.CreateTopics), func(req kmsg.Request) (kmsg.Response, error, bool) {
					cluster.KeepControl()
					resp := req.ResponseKind().(*kmsg.CreateTopicsResponse)
					topic := kmsg.NewCreateTopicsResponseTopic()
					topic.Topic = req.(*kmsg.CreateTopicsRequest).Topics[0].Topic
					topic.ErrorCode, topic.ErrorMessage = kerr.TopicAuthorizationFailed.Code, &message
					resp.Topics = append(resp.Topics, topic)
					return resp, nil, true
				})
			},
			check: failsReconciliation(1, 40*time.Second, "TOPIC_AUTHORIZATION_FAILED"),
		},
		{name: "mirror", mirror: true, check: ready},
		{
			name: "mirror consumer with unrelated CA", mirror: true,
			untrusted: func(cfg *config.KMonConfig) *config.KafkaConfig { return cfg.ConsumerKafkaConfig },
			check:     rejectedMirrorConsumer,
		},
		{name: "PLAIN without TLS", mechanism: "PLAIN", withoutTLS: true, check: ready, warnings: 1},
	} {
		for _, debug := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/debug=%t", tc.name, debug), func(t *testing.T) {
				t.Parallel()
				mechanism, password := tc.mechanism, tc.brokerPassword
				if mechanism == "" {
					mechanism = "SCRAM-SHA-512"
				}
				if password == "" {
					password = producerPassword
				}
				opts := []kfake.Opt{
					kfake.NumBrokers(1), kfake.EnableSASL(), kfake.Superuser("PLAIN", "setup", "setup"),
					kfake.Superuser(mechanism, "sentinel-producer-user", password),
					kfake.Superuser("SCRAM-SHA-256", "sentinel-consumer-user", consumerPassword),
				}
				setup := []kgo.Opt{kgo.SASL(plain.Auth{User: "setup", Pass: "setup"}.AsMechanism())}
				trusted := &certs
				if tc.withoutTLS {
					trusted = nil
				} else {
					opts = append(opts, kfake.TLS(certs.config(t)))
					setup = append(setup, kgo.DialTLSConfig(certs.config(t)))
				}
				cluster, err := kfake.NewCluster(opts...)
				require.NoError(t, err)
				t.Cleanup(cluster.Close)
				seeds := cluster.ListenAddrs()
				if !tc.absent {
					createManagedTopic(t, seeds, setup...)
				}

				s := &secrets{dir: t.TempDir()}
				cfg := &config.KMonConfig{
					ProducerKafkaConfig:     s.secureProducer(t, seeds[0], mechanism, trusted),
					ProducerMonitoringTopic: secureTopic,
				}
				if tc.mirror {
					// The destination is the source topic itself, so no relay is needed.
					cfg.ConsumerKafkaConfig = s.secureConsumer(t, seeds[0], trusted)
					cfg.ConsumerMonitoringTopic = secureTopic
				}
				if tc.untrusted != nil {
					tc.untrusted(cfg).TLS.CA = s.file(t, "sentinel-unrelated-ca-file", unrelated.ca)
				}
				if tc.control != nil {
					tc.control(cluster, strings.Join(s.sentinels, " "))
				}

				data, err := json.Marshal(cfg) // String would redact the sources.
				require.NoError(t, err)
				c := &secureChild{launched: time.Now()}
				c.childProcess = launchEnv(t, s.env, binary, "test.json", data, 0, 55*time.Second, fmt.Sprintf("-debug=%t", debug))
				c.port = c.metricsPort(t)
				tc.check(t, c)
				c.stop(t, syscall.SIGTERM, c.port)

				logs := c.log.String()
				require.Equal(t, debug, strings.Contains(logs, "Debug logging enabled"))
				requireNoSentinels(t, logs, s)
				require.Equal(t, tc.warnings, strings.Count(logs, `"level":"warn"`))
				require.Equal(t, tc.warnings, strings.Count(logs, "producerKafkaConfig uses PLAIN without TLS"))
			})
		}
	}

	for _, tc := range []struct {
		name, field string
		change      func(t *testing.T, s *secrets, cfg *config.KafkaConfig)
	}{
		{"malformed mechanism", "producerKafkaConfig.sasl.mechanism", func(_ *testing.T, _ *secrets, cfg *config.KafkaConfig) {
			cfg.SASL.Mechanism = producerPassword
		}},
		{"mismatched key", "producerKafkaConfig.tls.privateKey", func(t *testing.T, s *secrets, cfg *config.KafkaConfig) {
			s.hideKey(unrelated.key)
			cfg.TLS.PrivateKey = s.file(t, "sentinel-unrelated-key-file", unrelated.key)
		}},
	} {
		for _, debug := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/debug=%t", tc.name, debug), func(t *testing.T) {
				t.Parallel()
				seed := listenTCP(t, "127.0.0.1:0")
				s := &secrets{dir: t.TempDir()}
				cfg := s.secureProducer(t, seed.Addr().String(), "SCRAM-SHA-512", &certs)
				tc.change(t, s, cfg)
				data, err := json.Marshal(&config.KMonConfig{ProducerKafkaConfig: cfg, ProducerMonitoringTopic: secureTopic})
				require.NoError(t, err)
				child := launchEnv(t, s.env, binary, "test.json", data, 0, 15*time.Second, fmt.Sprintf("-debug=%t", debug))
				logs := checkFailure(t, child, seed)
				require.Contains(t, logs, tc.field)
				requireNoSentinels(t, logs, s)
			})
		}
	}
}

// requireNoSentinels searches the complete output of a finished child.
func requireNoSentinels(t *testing.T, logs string, s *secrets) {
	t.Helper()
	require.NotEmpty(t, s.sentinels)
	for _, sentinel := range s.sentinels {
		require.NotContains(t, logs, sentinel)
	}
}
