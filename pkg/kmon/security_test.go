package kmon

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pliu/kmon/pkg/clients"
	"github.com/pliu/kmon/pkg/config"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
)

type authority struct {
	certificate *x509.Certificate
	key         *ecdsa.PrivateKey
	pem         []byte
}

func newAuthority(t *testing.T, name string) *authority {
	t.Helper()
	a := new(authority)
	a.certificate = &x509.Certificate{
		Subject:               pkix.Name{CommonName: name},
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	a.pem, a.key = a.sign(t, a.certificate)
	return a
}

// sign fills in the template. A new authority signs itself.
func (a *authority) sign(t *testing.T, template *x509.Certificate) ([]byte, *ecdsa.PrivateKey) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	signer := a.key
	if signer == nil {
		signer = key
	}
	template.SerialNumber = big.NewInt(1)
	template.NotBefore = time.Now().Add(-time.Hour)
	template.NotAfter = time.Now().Add(time.Hour)
	der, err := x509.CreateCertificate(rand.Reader, template, a.certificate, key.Public(), signer)
	require.NoError(t, err)
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), key
}

// issue returns a PEM pair that both servers and clients can use.
func (a *authority) issue(t *testing.T, host string) (certificate, key []byte) {
	t.Helper()
	template := &x509.Certificate{
		Subject:     pkix.Name{CommonName: host},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	if ip := net.ParseIP(host); ip != nil {
		template.IPAddresses = []net.IP{ip}
	} else {
		template.DNSNames = []string{host}
	}
	certificate, private := a.sign(t, template)
	der, err := x509.MarshalPKCS8PrivateKey(private)
	require.NoError(t, err)
	return certificate, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
}

func (a *authority) serve(t *testing.T, host string) *tls.Config {
	t.Helper()
	pair, err := tls.X509KeyPair(a.issue(t, host))
	require.NoError(t, err)
	return &tls.Config{Certificates: []tls.Certificate{pair}}
}

func startKafka(t *testing.T, opts ...kfake.Opt) []string {
	t.Helper()
	cluster, err := kfake.NewCluster(append(opts, kfake.NumBrokers(1))...)
	require.NoError(t, err)
	t.Cleanup(cluster.Close)
	return cluster.ListenAddrs()
}

func secureClient(t *testing.T, cfg *config.KafkaConfig) *kgo.Client {
	t.Helper()
	client, err := clients.GetFranzGoClient(cfg)
	require.NoError(t, err)
	t.Cleanup(client.Close)
	return client
}

// kfake rejects explicit replica assignments, so create topics up front the
// way kmon would want them.
func createSecureTopic(t *testing.T, ctx context.Context, cfg *config.KafkaConfig, name string) {
	t.Helper()
	settings := make(map[string]*string)
	for _, entry := range new(TopicManager).generateTopicConfigs() {
		settings[entry.Name] = entry.Value
	}
	resp, err := kadm.NewClient(secureClient(t, cfg)).CreateTopic(ctx, 1, 1, settings, name)
	require.NoError(t, err)
	require.NoError(t, resp.Err)
}

// repeatUntil is bounded by the test context.
func repeatUntil(t *testing.T, ctx context.Context, done func() bool, step func()) {
	t.Helper()
	for !done() {
		require.NoError(t, ctx.Err(), "timed out waiting for Kafka")
		step()
		time.Sleep(2 * time.Millisecond)
	}
}

// startSecureConsumer runs the real publisher and consumer loop without the
// warmup. The returned function stops both.
func startSecureConsumer(t *testing.T, m *Monitor) (context.Context, func()) {
	t.Helper()
	ctx, stop := startTestPublisher(t, m)
	m.work.Add(1)
	go func() {
		defer m.work.Done()
		m.consumeLoop(ctx)
	}()
	return ctx, stop
}

// relayUntilConsumed sends records that count for the monitor, as an external
// mirror would. A new consumer starts at the end, so keep sending.
func relayUntilConsumed(t *testing.T, ctx context.Context, m *Monitor, relay *kgo.Client) {
	t.Helper()
	before := m.e2eStats[0].Len()
	repeatUntil(t, ctx, func() bool { return m.e2eStats[0].Len() > before }, func() {
		require.NoError(t, relay.ProduceSync(ctx, &kgo.Record{
			Topic: m.consumerTopic,
			Key:   []byte(m.instanceUUID),
			Value: strconv.AppendInt(nil, time.Now().UnixNano(), 10),
		}).FirstErr())
	})
}

func TestSecureConnections(t *testing.T) {
	const (
		sourceTopic, destinationTopic = "source", "destination"

		caVariable       = "KMON_TEST_DESTINATION_CA"
		passwordVariable = "KMON_TEST_DESTINATION_PASSWORD"
	)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)

	// The source reads its secrets from files, the destination from variables.
	secrets := t.TempDir()
	file := func(name string, data []byte) *config.Source {
		path := filepath.Join(secrets, name)
		require.NoError(t, os.WriteFile(path, data, 0o600))
		return &config.Source{File: path}
	}
	sourceCA, destinationCA := newAuthority(t, "source CA"), newAuthority(t, "destination CA")
	certificate, key := sourceCA.issue(t, "kmon")
	sourceTLS := sourceCA.serve(t, "127.0.0.1")
	sourceTLS.ClientAuth = tls.RequireAndVerifyClientCert
	sourceTLS.ClientCAs = x509.NewCertPool()
	require.True(t, sourceTLS.ClientCAs.AppendCertsFromPEM(sourceCA.pem))
	source := &config.KafkaConfig{
		SeedBrokers: startKafka(t, kfake.TLS(sourceTLS), kfake.EnableSASL(), kfake.Superuser("SCRAM-SHA-512", "source-user", "source-password")),
		TLS: &config.TLSConfig{
			CA:          file("ca.pem", sourceCA.pem),
			Certificate: file("client.pem", certificate),
			PrivateKey:  file("client-key.pem", key),
		},
		SASL: &config.SASLConfig{Mechanism: "SCRAM-SHA-512", Username: "source-user", Password: file("password", []byte("source-password\n"))},
	}
	t.Setenv(caVariable, string(destinationCA.pem))
	t.Setenv(passwordVariable, "destination-password")
	destination := &config.KafkaConfig{
		SeedBrokers: startKafka(t, kfake.TLS(destinationCA.serve(t, "127.0.0.1")), kfake.EnableSASL(), kfake.Superuser("SCRAM-SHA-256", "destination-user", "destination-password")),
		TLS:         &config.TLSConfig{CA: &config.Source{Env: caVariable}},
		SASL:        &config.SASLConfig{Mechanism: "SCRAM-SHA-256", Username: "destination-user", Password: &config.Source{Env: passwordVariable}},
	}
	ordinary := &config.KMonConfig{ProducerKafkaConfig: source, ProducerMonitoringTopic: sourceTopic}
	mirror := &config.KMonConfig{
		ProducerKafkaConfig: source, ProducerMonitoringTopic: sourceTopic,
		ConsumerKafkaConfig: destination, ConsumerMonitoringTopic: destinationTopic,
	}
	createSecureTopic(t, ctx, source, sourceTopic)
	createSecureTopic(t, ctx, destination, destinationTopic)

	t.Run("producer admin", func(t *testing.T) {
		tm, err := NewTopicManagerFromConfig(mirror)
		require.NoError(t, err)
		t.Cleanup(tm.admin.Close)
		pass := tm.newPass()
		named, err := pass.observeTopic(ctx)
		require.NoError(t, err)
		require.True(t, named.present)
		require.Equal(t, 1, named.partitions)
		full, err := pass.getAllBrokers(ctx, named)
		require.NoError(t, err)
		require.Equal(t, 1, full.live.Len())
		require.Equal(t, named.id, full.listed.id)
		settings, err := tm.readTopicSettings(ctx)
		require.NoError(t, err)
		require.Equal(t, managedSettings(), settings)
	})

	t.Run("legacy deletion", func(t *testing.T) {
		const scratch = "scratch"
		createSecureTopic(t, ctx, source, scratch)
		tm, err := NewTopicManagerFromConfig(ordinary)
		require.NoError(t, err)
		t.Cleanup(tm.admin.Close)
		resp, err := tm.admin.DeleteTopic(ctx, scratch)
		require.NoError(t, err)
		require.NoError(t, resp.Err)
		topics, err := tm.admin.ListTopics(ctx, scratch)
		require.NoError(t, err)
		require.ErrorIs(t, topics[scratch].Err, kerr.UnknownTopicOrPartition)
	})

	t.Run("probe client", func(t *testing.T) {
		m, err := NewMonitorFromConfig(ordinary, 1)
		require.NoError(t, err)
		require.Same(t, m.producerClient, m.consumerClient)
		work, _ := startSecureConsumer(t, m)
		// An own probe counts only once it is both acknowledged and fetched.
		repeatUntil(t, ctx, func() bool { return m.e2eStats[0].Len() > 0 }, func() { m.publishProbe(work, 0) })
		require.Positive(t, m.producerAckStats[0].Len())
	})

	t.Run("nothing is inherited", func(t *testing.T) {
		// The source would reject a client without a certificate, and this
		// destination cannot answer one that starts a TLS handshake.
		plain := &config.KafkaConfig{SeedBrokers: startKafka(t)}
		createSecureTopic(t, ctx, plain, destinationTopic)
		mixed := *mirror
		mixed.ConsumerKafkaConfig = plain
		m, err := NewMonitorFromConfig(&mixed, 1)
		require.NoError(t, err)
		startSecureConsumer(t, m)
		relayUntilConsumed(t, ctx, m, secureClient(t, plain))
	})

	// Each case breaks one side. The other side must keep working.
	for _, tc := range []struct {
		name         string
		change       func(producer, consumer *config.KafkaConfig)
		consumer, ca bool
	}{
		{name: "producer with the destination CA", ca: true, change: func(p, c *config.KafkaConfig) { p.TLS.CA = c.TLS.CA }},
		{name: "consumer with the source CA", ca: true, consumer: true, change: func(p, c *config.KafkaConfig) { c.TLS.CA = p.TLS.CA }},
		{name: "producer with the destination credentials", change: func(p, c *config.KafkaConfig) {
			p.SASL.Username, p.SASL.Password = c.SASL.Username, c.SASL.Password
		}},
		{name: "consumer with the source credentials", consumer: true, change: func(p, c *config.KafkaConfig) {
			c.SASL.Username, c.SASL.Password = p.SASL.Username, p.SASL.Password
		}},
		{name: "producer without its client certificate", change: func(p, _ *config.KafkaConfig) {
			p.TLS.Certificate, p.TLS.PrivateKey = nil, nil
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			changed := *mirror
			changed.ProducerKafkaConfig = cloneKafkaConfig(source)
			changed.ConsumerKafkaConfig = cloneKafkaConfig(destination)
			tc.change(changed.ProducerKafkaConfig, changed.ConsumerKafkaConfig)
			m, err := NewMonitorFromConfig(&changed, 1)
			require.NoError(t, err)
			t.Cleanup(m.closeClients)
			broken, healthy := m.producerClient.(*kgo.Client), m.consumerClient.(*kgo.Client)
			if tc.consumer {
				broken, healthy = healthy, broken
			}
			require.NoError(t, healthy.Ping(ctx))
			short, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
			defer cancel()
			err = broken.Ping(short)
			var unknown x509.UnknownAuthorityError
			require.Equal(t, tc.ca, errors.As(err, &unknown), "%v", err)
			require.Error(t, err)
		})
	}

	t.Run("PLAIN and serverName", func(t *testing.T) {
		const name = "kafka.example.com"
		cfg := &config.KafkaConfig{
			SeedBrokers: startKafka(t, kfake.TLS(sourceCA.serve(t, name)), kfake.EnableSASL(),
				kfake.Superuser("PLAIN", "source-user", "source-password"), kfake.SeedTopics(1, sourceTopic)),
			TLS:  &config.TLSConfig{CA: source.TLS.CA, ServerName: name},
			SASL: &config.SASLConfig{Mechanism: "PLAIN", Username: "source-user", Password: source.SASL.Password},
		}
		read := func() error {
			tm, err := NewTopicManagerFromConfig(&config.KMonConfig{ProducerKafkaConfig: cfg, ProducerMonitoringTopic: sourceTopic})
			require.NoError(t, err)
			t.Cleanup(tm.admin.Close)
			short, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
			defer cancel()
			_, err = tm.getTopicNumPartitions(short)
			return err
		}
		require.NoError(t, read())
		cfg.TLS.ServerName = ""
		var mismatch x509.HostnameError
		require.ErrorAs(t, read(), &mismatch)
		require.Equal(t, "127.0.0.1", mismatch.Host)
	})

	// Keep this last, because it removes every secret.
	t.Run("replacement monitor and renewed mirror consumer", func(t *testing.T) {
		k, err := NewKMonFromConfig(mirror, ctx)
		require.NoError(t, err)
		t.Cleanup(k.topicManager.admin.Close)
		// This one starts from the config that was never loaded.
		m, err := NewMonitorFromConfig(mirror, 1)
		require.NoError(t, err)
		loaded, err := destination.LoadSecurity()
		require.NoError(t, err)

		require.NoError(t, os.RemoveAll(secrets))
		require.NoError(t, os.Unsetenv(caVariable))
		require.NoError(t, os.Unsetenv(passwordVariable))
		_, err = NewMonitorFromConfig(mirror, 1)
		require.ErrorContains(t, err, "producerKafkaConfig.tls.ca is missing")

		replacement, err := k.newMonitor(k.cfg, 1)
		require.NoError(t, err)
		work, stop := startSecureConsumer(t, replacement)
		replacement.publishProbe(work, 0)
		repeatUntil(t, ctx, func() bool { return replacement.producerAckStats[0].Len() == 1 }, func() {})
		relayUntilConsumed(t, ctx, replacement, secureClient(t, loaded))
		stop()

		// Hold the pause after the stale fetch until the topic is back.
		var renewals atomic.Int32
		create := m.consumerFactory
		m.consumerFactory = func() (clients.KgoClient, error) {
			renewals.Add(1)
			return create()
		}
		waits := holdPollDelays(m)
		incidents := captureIncidents(m)
		retired := m.consumerClient
		_, stop = startSecureConsumer(t, m)
		relayUntilConsumed(t, ctx, m, secureClient(t, loaded))
		resp, err := kadm.NewClient(secureClient(t, loaded)).DeleteTopic(ctx, destinationTopic)
		require.NoError(t, err)
		require.NoError(t, resp.Err)
		wait := await(t, waits)
		require.Zero(t, renewals.Load())
		createSecureTopic(t, ctx, loaded, destinationTopic)
		close(wait.release)

		// The old client's sequence numbers do not fit the new log.
		relayUntilConsumed(t, ctx, m, secureClient(t, loaded))
		stop()
		require.EqualValues(t, 1, renewals.Load())
		require.NotSame(t, retired, m.consumerClient)
		require.Len(t, incidents.observed, 1)
		require.ErrorIs(t, incidents.observed[0].err, kerr.UnknownTopicID)
	})
}
