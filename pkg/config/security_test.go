package config

import (
	"bytes"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// readmeExamples returns the two secured configurations in the README, so the
// documentation cannot drift from what kmon accepts.
func readmeExamples(t *testing.T) (ordinary, mirror string) {
	t.Helper()
	readme, err := os.ReadFile("../../README.md")
	require.NoError(t, err)
	var examples []string
	for _, block := range strings.Split(string(readme), "```json\n")[1:] {
		example, _, closed := strings.Cut(block, "\n```")
		require.True(t, closed)
		if strings.Contains(example, `"tls"`) {
			examples = append(examples, example)
		}
	}
	require.Len(t, examples, 2)
	return examples[0], examples[1]
}

// Every value an operator could mistake for harmless contains this word.
const sentinel = "sentinel"

func parseConfig(t *testing.T, input string) *KMonConfig {
	t.Helper()
	data := []byte(input)
	cfg, err := GetKMonConfigFromBytes(&data)
	require.NoError(t, err)
	return cfg
}

// eachSide runs a test on both Kafka objects of a mirror config.
func eachSide(t *testing.T, test func(t *testing.T, object string, decode func(fields string) (*KafkaConfig, error))) {
	t.Helper()
	for _, object := range []string{"producerKafkaConfig", "consumerKafkaConfig"} {
		t.Run(object, func(t *testing.T) {
			test(t, object, func(fields string) (*KafkaConfig, error) {
				data := []byte(fmt.Sprintf(`{%q:{"seedBrokers":["broker"],%s}}`, object, fields))
				cfg, err := GetKMonConfigFromBytes(&data)
				if err != nil {
					require.Nil(t, cfg)
					return nil, err
				}
				if object == "producerKafkaConfig" {
					return cfg.ProducerKafkaConfig, nil
				}
				return cfg.ConsumerKafkaConfig, nil
			})
		})
	}
}

func requireNoSentinel(t *testing.T, text string) {
	t.Helper()
	require.NotContains(t, strings.ToLower(text), sentinel)
}

type clientPair struct{ certificate, key []byte }

func newClientPair(t *testing.T) clientPair {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	return newClientPairFor(t, key)
}

func newClientPairFor(t *testing.T, key crypto.Signer) clientPair {
	t.Helper()
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "kmon test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, key.Public(), key)
	require.NoError(t, err)
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	return clientPair{pemBlock("CERTIFICATE", der), pemBlock("PRIVATE KEY", keyDER)}
}

func pemBlock(kind string, data []byte) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: data})
}

func join(parts ...[]byte) []byte { return bytes.Join(parts, nil) }

func writeFile(t *testing.T, data []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "sentinel-path")
	require.NoError(t, os.WriteFile(path, data, 0o600))
	return path
}

func TestSecurityConfig(t *testing.T) {
	ordinaryExample, mirrorExample := readmeExamples(t)
	t.Run("examples", func(t *testing.T) {
		source := &KafkaConfig{
			SeedBrokers: []string{"kafka-1.example.com:9093", "kafka-2.example.com:9093"},
			TLS:         &TLSConfig{CA: &Source{File: "/etc/kmon/source-ca.pem"}},
			SASL:        &SASLConfig{Mechanism: "SCRAM-SHA-512", Username: "kmon", Password: &Source{Env: "KMON_SOURCE_PASSWORD"}},
		}
		cfg := parseConfig(t, ordinaryExample)
		require.Equal(t, &KMonConfig{ProducerKafkaConfig: source, ProducerMonitoringTopic: "kmon-probe"}, cfg)
		require.NoError(t, cfg.ProducerKafkaConfig.ValidateSecurity())
		require.Nil(t, cfg.ProducerKafkaConfig.Security())

		cfg = parseConfig(t, mirrorExample)
		require.Equal(t, &KMonConfig{
			ProducerKafkaConfig: &KafkaConfig{
				SeedBrokers: []string{"source.example.com:9093"},
				TLS:         &TLSConfig{CA: &Source{File: "/etc/kmon/source-ca.pem"}},
				SASL:        &SASLConfig{Mechanism: "SCRAM-SHA-512", Username: "kmon-source", Password: &Source{File: "/run/secrets/source-password"}},
			},
			ProducerMonitoringTopic: "kmon-probe",
			ConsumerKafkaConfig: &KafkaConfig{
				SeedBrokers: []string{"10.0.0.5:9093"},
				TLS: &TLSConfig{
					CA:          &Source{File: "/etc/kmon/destination-ca.pem"},
					ServerName:  "destination.example.com",
					Certificate: &Source{File: "/etc/kmon/client.pem"},
					PrivateKey:  &Source{File: "/run/secrets/client-key.pem"},
				},
				SASL: &SASLConfig{Mechanism: "SCRAM-SHA-256", Username: "kmon-destination", Password: &Source{Env: "KMON_DESTINATION_PASSWORD"}},
			},
			ConsumerMonitoringTopic: "source.kmon-probe",
		}, cfg)
		require.NoError(t, cfg.ProducerKafkaConfig.ValidateSecurity())
		require.NoError(t, cfg.ConsumerKafkaConfig.ValidateSecurity())

		before, err := json.Marshal(cfg)
		require.NoError(t, err)
		require.JSONEq(t, `{
			"producerKafkaConfig":{
				"seedBrokers":["source.example.com:9093"],
				"tls":{"ca":{"file":"[redacted]"}},
				"sasl":{"mechanism":"SCRAM-SHA-512","username":"[redacted]","password":{"file":"[redacted]"}}},
			"producerMonitoringTopic":"kmon-probe",
			"consumerKafkaConfig":{
				"seedBrokers":["10.0.0.5:9093"],
				"tls":{"ca":{"file":"[redacted]"},"serverName":"destination.example.com",
					"certificate":{"file":"[redacted]"},"privateKey":{"file":"[redacted]"}},
				"sasl":{"mechanism":"SCRAM-SHA-256","username":"[redacted]","password":{"env":"[redacted]"}}},
			"consumerMonitoringTopic":"source.kmon-probe"}`, cfg.String())
		after, err := json.Marshal(cfg)
		require.NoError(t, err)
		require.Equal(t, before, after, "String must not change the config")
	})

	t.Run("plaintext String", func(t *testing.T) {
		for _, tc := range []struct{ input, want string }{
			{`{}`, `{"producerKafkaConfig":null,"producerMonitoringTopic":""}`},
			{`{"producerKafkaConfig":{}}`, `{"producerKafkaConfig":{"seedBrokers":null},"producerMonitoringTopic":""}`},
			{`{"producerKafkaConfig":{"seedBrokers":[]}}`, `{"producerKafkaConfig":{"seedBrokers":[]},"producerMonitoringTopic":""}`},
			{
				`{"producerKafkaConfig":{"seedBrokers":["localhost:10000"]},"producerMonitoringTopic":"kmon-probe","sampleFrequencyMs":100}`,
				`{"producerKafkaConfig":{"seedBrokers":["localhost:10000"]},"producerMonitoringTopic":"kmon-probe","sampleFrequencyMs":100}`,
			},
			{
				`{"producerKafkaConfig":{"seedBrokers":["a","b"]},"consumerKafkaConfig":{"seedBrokers":["c"]},"producerMonitoringTopic":"p","consumerMonitoringTopic":"q"}`,
				`{"producerKafkaConfig":{"seedBrokers":["a","b"]},"consumerKafkaConfig":{"seedBrokers":["c"]},"producerMonitoringTopic":"p","consumerMonitoringTopic":"q"}`,
			},
		} {
			require.Equal(t, tc.want, parseConfig(t, tc.input).String())
		}
		require.Equal(t, "null", (*KMonConfig)(nil).String())
	})

	t.Run("decode", func(t *testing.T) {
		eachSide(t, func(t *testing.T, object string, decode func(string) (*KafkaConfig, error)) {
			for _, tc := range []struct{ fields, detail string }{
				{`"tls":{"insecure":"sentinel"}`, `unknown field "insecure"`},
				{`"sasl":{"token":"sentinel"}`, `unknown field "token"`},
				{`"tls":{"ca":{"path":"sentinel"}}`, `unknown field "path"`},
				{`"sasl":{"password":{"value":"sentinel"}}`, `unknown field "value"`},
				{`"tls":"sentinel"`, object + ".tls expected object"},
				{`"tls":true`, object + ".tls expected object"},
				{`"sasl":["sentinel"]`, object + ".sasl expected object"},
				{`"sasl":{"password":"sentinel"}`, object + ".sasl.password expected object"},
				{`"tls":{"privateKey":"sentinel"}`, object + ".tls.privateKey expected object"},
				{`"sasl":{"mechanism":1}`, object + ".sasl.mechanism expected string"},
				{`"tls":{"ca":{"file":["sentinel"]}}`, object + ".tls.ca.file expected string"},

				{`"tls":null`, object + ".tls expected object"},
				{`"sasl":null`, object + ".sasl expected object"},
				{`"tls":{"ca":null}`, object + ".tls.ca expected object"},
				{`"tls":{"serverName":null}`, object + ".tls.serverName expected string"},
				{`"tls":{"certificate":null}`, object + ".tls.certificate expected object"},
				{`"tls":{"privateKey":null}`, object + ".tls.privateKey expected object"},
				{`"tls":{"ca":{"file":null}}`, object + ".tls.ca.file expected string"},
				{`"tls":{"certificate":{"env":null}}`, object + ".tls.certificate.env expected string"},
				{`"tls":{"privateKey":{"file":null}}`, object + ".tls.privateKey.file expected string"},
				{`"sasl":{"mechanism":null}`, object + ".sasl.mechanism expected string"},
				{`"sasl":{"username":null}`, object + ".sasl.username expected string"},
				{`"sasl":{"password":null}`, object + ".sasl.password expected object"},
				{`"sasl":{"password":{"file":"sentinel","env":null}}`, object + ".sasl.password.env expected string"},

				{`"tls":{"serverName":""}`, object + ".tls.serverName expected nonempty string"},
				{`"tls":{"ca":{"file":""}}`, object + ".tls.ca.file expected nonempty string"},
				{`"tls":{"certificate":{"file":"sentinel","env":""}}`, object + ".tls.certificate.env expected nonempty string"},
				{`"tls":{"privateKey":{"file":"","env":"sentinel"}}`, object + ".tls.privateKey.file expected nonempty string"},
				{`"sasl":{"mechanism":""}`, object + ".sasl.mechanism expected nonempty string"},
				{`"sasl":{"username":""}`, object + ".sasl.username expected nonempty string"},
				{`"sasl":{"password":{"file":"","env":"sentinel"}}`, object + ".sasl.password.file expected nonempty string"},
				{`"sasl":{"password":{"env":"","env":"sentinel"}}`, object + ".sasl.password.env expected nonempty string"},
				{`"TLS":{"SERVERNAME":""},"tls":{"serverName":"sentinel"}`, object + ".tls.serverName expected nonempty string"},

				{`"tls":null,"tls":{}`, object + ".tls expected object"},
				{`"tls":{},"tls":null`, object + ".tls expected object"},
				{`"TLS":null,"tls":{}`, object + ".tls expected object"},
				{`"tls":{},"Tls":null`, object + ".tls expected object"},
				{`"\u017fasl":null`, object + ".sasl expected object"}, // Folds to "sasl" in the decoder.
				{`"sasl":{"PASSWORD":null,"password":{"env":"sentinel"}}`, object + ".sasl.password expected object"},
			} {
				t.Run(tc.fields, func(t *testing.T) {
					cfg, err := decode(tc.fields)
					require.Nil(t, cfg)
					require.ErrorContains(t, err, "one JSON configuration object is required: "+tc.detail)
					requireNoSentinel(t, err.Error())
				})
			}
		})

		t.Run("null in a repeated Kafka object", func(t *testing.T) {
			data := []byte(`{"PRODUCERKAFKACONFIG":{"tls":null},"producerKafkaConfig":{"tls":{}}}`)
			_, err := GetKMonConfigFromBytes(&data)
			require.ErrorContains(t, err, "producerKafkaConfig.tls expected object")
		})
		t.Run("other null handling is unchanged", func(t *testing.T) {
			cfg := parseConfig(t, `{"producerKafkaConfig":null,"consumerKafkaConfig":{"seedBrokers":null,"tls":{}},"producerMonitoringTopic":null}`)
			require.Equal(t, &KMonConfig{ConsumerKafkaConfig: &KafkaConfig{TLS: &TLSConfig{}}}, cfg)
		})
	})

	t.Run("validate", func(t *testing.T) {
		const source = `{"file":"sentinel"}`
		eachSide(t, func(t *testing.T, _ string, decode func(string) (*KafkaConfig, error)) {
			for _, tc := range []struct{ fields, want string }{
				{`"tls":{"ca":{}}`, "tls.ca is invalid"},
				{`"tls":{"ca":{"file":"sentinel","env":"sentinel"}}`, "tls.ca is invalid"},
				{`"tls":{"ca":{"file":"sentinel"},"ca":{"env":"sentinel"}}`, "tls.ca is invalid"},
				{`"tls":{"ca":{"env":"sentinel-name"}}`, "tls.ca.env is invalid"},
				{`"tls":{"certificate":` + source + `}`, "tls.privateKey is missing"},
				{`"tls":{"privateKey":` + source + `}`, "tls.certificate is missing"},
				{`"tls":{"certificate":{},"privateKey":` + source + `}`, "tls.certificate is invalid"},
				{`"tls":{"certificate":` + source + `,"privateKey":{"env":"1sentinel"}}`, "tls.privateKey.env is invalid"},
				{`"sasl":{}`, "sasl.mechanism is missing"},
				{`"sasl":{"mechanism":"sentinel"}`, "sasl.mechanism is invalid"},
				{`"sasl":{"mechanism":"scram-sha-512","username":"sentinel","password":` + source + `}`, "sasl.mechanism is invalid"},
				{`"sasl":{"mechanism":"PLAIN","password":` + source + `}`, "sasl.username is missing"},
				{`"sasl":{"mechanism":"PLAIN","username":"sentinel\u0000","password":` + source + `}`, "sasl.username is invalid"},
				{`"sasl":{"mechanism":"PLAIN","username":"sentinel"}`, "sasl.password is missing"},
				{`"sasl":{"mechanism":"PLAIN","username":"sentinel","password":{}}`, "sasl.password is invalid"},
				{`"sasl":{"mechanism":"PLAIN","username":"sentinel","password":{"file":"sentinel","env":"sentinel"}}`, "sasl.password is invalid"},
				{`"sasl":{"mechanism":"PLAIN","username":"sentinel","password":{"env":"sentinel\n"}}`, "sasl.password.env is invalid"},
			} {
				t.Run(tc.fields, func(t *testing.T) {
					cfg, err := decode(tc.fields)
					require.NoError(t, err)
					for _, check := range []func() error{
						cfg.ValidateSecurity,
						func() error {
							loaded, err := cfg.LoadSecurity()
							require.Nil(t, loaded)
							return err
						},
					} {
						err := check()
						require.Error(t, err)
						require.True(t, strings.HasPrefix(err.Error(), tc.want), err.Error())
						requireNoSentinel(t, err.Error())
					}
				})
			}

			for _, name := range []string{
				"broker", "kafka_1", "kafka-1.example.org", "kafka-1.example.org.", "127.0.0.1", "::1", "2001:db8::1", strings.Repeat("a", 63),
			} {
				cfg, err := decode(fmt.Sprintf(`"tls":{"serverName":%q}`, name))
				require.NoError(t, err)
				require.NoError(t, cfg.ValidateSecurity(), name)
				loaded, err := cfg.LoadSecurity()
				require.NoError(t, err)
				require.Equal(t, name, loaded.Security().TLS().ServerName)
			}
			for _, name := range []string{
				" ", "sentinel:9093", "https://sentinel", "*.sentinel", "sentinel ", "sentinel\n", "a..sentinel", ".", "[::1]", "[::1]:9093",
				"127.0.0.1:9093", "fe80::1%sentinel", "sentinel,b", "u@sentinel", "sentinel/", strings.Repeat("a", 64), strings.Repeat("a.", 127) + "a",
			} {
				cfg, err := decode(fmt.Sprintf(`"tls":{"serverName":%q}`, name))
				require.NoError(t, err)
				err = cfg.ValidateSecurity()
				require.ErrorContains(t, err, "tls.serverName is invalid", name)
				requireNoSentinel(t, err.Error())
			}
		})

		t.Run("reads nothing", func(t *testing.T) {
			cfg := parseConfig(t, mirrorExample).ConsumerKafkaConfig
			// This host can have the documented files.
			cfg.TLS.CA.File = filepath.Join(t.TempDir(), "missing")
			require.NoError(t, cfg.ValidateSecurity())
			_, err := cfg.LoadSecurity()
			require.EqualError(t, err, "tls.ca is missing")
		})
	})

	t.Run("sources", testSecuritySources)
	t.Run("material", testSecurityMaterial)
	t.Run("load", testLoadSecurity)
}

// Check how each source is read, using the password as the simplest consumer.
func testSecuritySources(t *testing.T) {
	const variable = "KMON_TEST_SENTINEL"
	dir := t.TempDir()
	link := filepath.Join(dir, "sentinel-link")
	require.NoError(t, os.Symlink(writeFile(t, []byte("linked\n")), link))
	dangling := filepath.Join(dir, "sentinel-dangling")
	require.NoError(t, os.Symlink(filepath.Join(dir, "sentinel-gone"), dangling))
	pipe := filepath.Join(dir, "sentinel-pipe")
	require.NoError(t, syscall.Mkfifo(pipe, 0o600))
	secret := writeFile(t, []byte("sentinel"))
	limit := strings.Repeat("s", maxSourceBytes)
	env := func(value string) func(*testing.T) Source {
		return func(t *testing.T) Source {
			t.Setenv(variable, value)
			return Source{Env: variable}
		}
	}
	file := func(data string) func(*testing.T) Source {
		return func(t *testing.T) Source { return Source{File: writeFile(t, []byte(data))} }
	}
	path := func(path string) func(*testing.T) Source {
		return func(*testing.T) Source { return Source{File: path} }
	}

	for _, tc := range []struct {
		name, want, failure string
		source              func(*testing.T) Source
	}{
		{name: "file", source: file(" pass word "), want: " pass word "},
		{name: "one LF", source: file("password\n"), want: "password"},
		{name: "one CRLF", source: file("password\r\n"), want: "password"},
		{name: "two LF", source: file("password\n\n"), want: "password\n"},
		{name: "two CRLF", source: file("password\r\n\r\n"), want: "password\r\n"},
		{name: "lone CR", source: file("password\r"), want: "password\r"},
		{name: "symlink", source: path(link), want: "linked"},
		{name: "size limit", source: file(limit), want: limit},
		{name: "variable", source: env("password"), want: "password"},
		{name: "variable is verbatim", source: env("password\r\n"), want: "password\r\n"},

		{name: "missing file", source: path(filepath.Join(dir, "sentinel-gone")), failure: "missing"},
		{name: "dangling symlink", source: path(dangling), failure: "missing"},
		{name: "path through a file", source: path(filepath.Join(secret, "sentinel")), failure: "unreadable"},
		{name: "unreadable", failure: "unreadable", source: func(t *testing.T) Source {
			if os.Geteuid() == 0 {
				t.Skip("root can read every file")
			}
			path := writeFile(t, []byte("sentinel"))
			require.NoError(t, os.Chmod(path, 0))
			return Source{File: path}
		}},
		{name: "oversized", source: file(limit + "s"), failure: "too large"},
		{name: "empty file", source: file(""), failure: "empty"},
		{name: "only a newline", source: file("\r\n"), failure: "empty"},
		{name: "directory", source: path(dir), failure: "not a regular file"},
		{name: "pipe", source: path(pipe), failure: "not a regular file"},
		{name: "device", source: path(os.DevNull), failure: "not a regular file"},
		{name: "NUL in file", source: file("sentinel\x00"), failure: "invalid"},
		{name: "unset variable", failure: "missing", source: func(t *testing.T) Source {
			t.Setenv(variable, "") // Restores the original value.
			require.NoError(t, os.Unsetenv(variable))
			return Source{Env: variable}
		}},
		{name: "empty variable", source: env(""), failure: "empty"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			encoded, err := json.Marshal(tc.source(t))
			require.NoError(t, err)
			eachSide(t, func(t *testing.T, _ string, decode func(string) (*KafkaConfig, error)) {
				cfg, err := decode(`"sasl":{"mechanism":"PLAIN","username":"sentinel","password":` + string(encoded) + `}`)
				require.NoError(t, err)
				loaded, err := cfg.LoadSecurity()
				if tc.failure != "" {
					require.EqualError(t, err, "sasl.password is "+tc.failure)
					require.Nil(t, loaded)
					return
				}
				require.NoError(t, err)
				require.Nil(t, loaded.Security().TLS())
				mechanism, username, password, ok := loaded.Security().SASL()
				require.True(t, ok)
				require.Equal(t, "PLAIN", mechanism)
				require.Equal(t, sentinel, username)
				require.Equal(t, tc.want, password)
			})
		})
	}

	// The other sources share the reader but report their own field.
	pair := newClientPair(t)
	valid := &Source{File: writeFile(t, pair.certificate)}
	for field, cfg := range map[string]*TLSConfig{
		"tls.ca":          {CA: &Source{File: dangling}},
		"tls.certificate": {Certificate: &Source{File: dangling}, PrivateKey: valid},
		"tls.privateKey":  {Certificate: valid, PrivateKey: &Source{File: dangling}},
	} {
		_, err := (&KafkaConfig{TLS: cfg}).LoadSecurity()
		require.EqualError(t, err, field+" is missing")
	}
}

func testSecurityMaterial(t *testing.T) {
	pair, other := newClientPair(t), newClientPair(t)
	damaged := bytes.Replace(pair.certificate, []byte("\n"), []byte("\n*sentinel*"), 1)
	garbage := pemBlock("CERTIFICATE", []byte(sentinel))
	header := []byte("sentinel comment\n")
	encryptedPKCS8 := pemBlock("ENCRYPTED PRIVATE KEY", []byte(sentinel))
	encryptedLegacy := pem.EncodeToMemory(&pem.Block{
		Type: "EC PRIVATE KEY", Bytes: []byte(sentinel),
		Headers: map[string]string{"Proc-Type": "4,ENCRYPTED", "DEK-Info": "AES-256-CBC,00"},
	})
	eachSide(t, func(t *testing.T, _ string, decode func(string) (*KafkaConfig, error)) {
		load := func(t *testing.T, sources map[string][]byte) (*KafkaConfig, error) {
			t.Helper()
			fields := map[string]Source{}
			for name, data := range sources {
				fields[name] = Source{File: writeFile(t, data)}
			}
			encoded, err := json.Marshal(fields)
			require.NoError(t, err)
			cfg, err := decode(`"tls":` + string(encoded))
			require.NoError(t, err)
			return cfg.LoadSecurity()
		}

		for _, tc := range []struct {
			name  string
			data  []byte
			count int // Zero expects a failure.
		}{
			{"one", pair.certificate, 1},
			{"two", join(header, pair.certificate, header, other.certificate), 2},
			{"CRLF", bytes.ReplaceAll(pair.certificate, []byte("\n"), []byte("\r\n")), 1},
			{"no PEM", []byte("sentinel"), 0},
			{"damaged alone", damaged, 0},
			{"damaged first", join(damaged, other.certificate), 0},
			{"damaged last", join(other.certificate, damaged), 0},
			{"truncated", join(other.certificate, pair.certificate[:len(pair.certificate)/2]), 0},
			{"indented", join(other.certificate, []byte(" "), pair.certificate), 0},
			{"unparseable", join(other.certificate, garbage), 0},
			{"private key", join(pair.certificate, pair.key), 0},
		} {
			t.Run("CA "+tc.name, func(t *testing.T) {
				loaded, err := load(t, map[string][]byte{"ca": tc.data})
				if tc.count == 0 {
					require.ErrorContains(t, err, "tls.ca is invalid")
					requireNoSentinel(t, err.Error())
					require.Nil(t, loaded)
					return
				}
				require.NoError(t, err)
				want := x509.NewCertPool()
				require.True(t, want.AppendCertsFromPEM(tc.data))
				require.True(t, want.Equal(loaded.Security().TLS().RootCAs))
				block, _ := pem.Decode(tc.data)
				require.NotNil(t, block)
				certificate, err := x509.ParseCertificate(block.Bytes)
				require.NoError(t, err)
				_, err = certificate.Verify(x509.VerifyOptions{Roots: loaded.Security().TLS().RootCAs, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageAny}})
				require.NoError(t, err)
			})
		}

		for _, tc := range []struct {
			name             string
			certificate, key []byte
			failure          string
		}{
			{"valid", pair.certificate, pair.key, ""},
			{"chain", join(pair.certificate, other.certificate), pair.key, ""},
			{"combined file", join(pair.key, pair.certificate), join(pair.key, pair.certificate), ""},
			{"mismatch", pair.certificate, other.key, "tls.privateKey is invalid"},
			{"certificate is not PEM", []byte(sentinel), pair.key, "tls.certificate is invalid"},
			{"certificate has only a key", pair.key, pair.key, "tls.certificate is invalid"},
			{"damaged chain", join(pair.certificate, damaged), pair.key, "tls.certificate is invalid"},
			{"unparseable chain", join(pair.certificate, garbage), pair.key, "tls.certificate is invalid"},
			{"key is not PEM", pair.certificate, []byte(sentinel), "tls.privateKey is invalid"},
			{"unparseable key", pair.certificate, pemBlock("PRIVATE KEY", []byte(sentinel)), "tls.privateKey is invalid"},
			{"key has only a certificate", pair.certificate, pair.certificate, "tls.privateKey is invalid"},
			{"encrypted PKCS #8", pair.certificate, encryptedPKCS8, "tls.privateKey is invalid: encrypted keys are unsupported"},
			{"encrypted legacy", pair.certificate, encryptedLegacy, "tls.privateKey is invalid: encrypted keys are unsupported"},
		} {
			t.Run("pair "+tc.name, func(t *testing.T) {
				loaded, err := load(t, map[string][]byte{"certificate": tc.certificate, "privateKey": tc.key})
				if tc.failure != "" {
					require.ErrorContains(t, err, tc.failure)
					requireNoSentinel(t, err.Error())
					require.Nil(t, loaded)
					return
				}
				require.NoError(t, err)
				got := loaded.Security().TLS()
				want, err := tls.X509KeyPair(tc.certificate, tc.key)
				require.NoError(t, err)
				require.Len(t, got.Certificates, 1)
				require.Equal(t, want.Certificate, got.Certificates[0].Certificate)
				require.Nil(t, got.RootCAs)
			})
		}

		t.Run("defaults", func(t *testing.T) {
			loaded, err := load(t, nil)
			require.NoError(t, err)
			got := loaded.Security().TLS()
			require.EqualValues(t, tls.VersionTLS12, got.MinVersion)
			require.Nil(t, got.RootCAs)
			require.Empty(t, got.Certificates)
			require.Empty(t, got.ServerName)
			require.False(t, got.InsecureSkipVerify)
			_, _, _, ok := loaded.Security().SASL()
			require.False(t, ok)
		})
	})
}

func testLoadSecurity(t *testing.T) {
	const variable = "KMON_TEST_SENTINEL"
	pair := newClientPair(t)
	caPath := writeFile(t, join([]byte("sentinel comment\n"), pair.certificate))
	certificatePath := writeFile(t, pair.certificate)
	keyPath := writeFile(t, pair.key)
	fields := fmt.Sprintf(`"tls":{"ca":{"file":%q},"serverName":"broker","certificate":{"file":%q},"privateKey":{"file":%q}},
		"sasl":{"mechanism":"SCRAM-SHA-256","username":"sentinel-user","password":{"env":%q}}`, caPath, certificatePath, keyPath, variable)

	t.Run("plaintext", func(t *testing.T) {
		cfg := &KafkaConfig{SeedBrokers: []string{"broker"}}
		loaded, err := cfg.LoadSecurity()
		require.NoError(t, err)
		require.Equal(t, cfg, loaded)
		require.Nil(t, loaded.Security())
		cfg.SeedBrokers[0] = "changed"
		require.Equal(t, "broker", loaded.SeedBrokers[0])
	})

	load := func(t *testing.T, decode func(string) (*KafkaConfig, error)) (cfg, loaded *KafkaConfig) {
		t.Helper()
		t.Setenv(variable, "sentinel-password")
		cfg, err := decode(fields)
		require.NoError(t, err)
		loaded, err = cfg.LoadSecurity()
		require.NoError(t, err)
		require.NotNil(t, loaded.Security())
		return cfg, loaded
	}

	t.Run("returned TLS config is independent", func(t *testing.T) {
		_, edKey, err := ed25519.GenerateKey(rand.Reader)
		require.NoError(t, err)
		rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
		require.NoError(t, err)
		ecKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		require.NoError(t, err)
		for name, key := range map[string]crypto.Signer{"Ed25519": edKey, "RSA": rsaKey, "ECDSA": ecKey} {
			t.Run(name, func(t *testing.T) {
				pair := newClientPairFor(t, key)
				want, err := tls.X509KeyPair(pair.certificate, pair.key)
				require.NoError(t, err)
				cfg := &KafkaConfig{TLS: &TLSConfig{
					CA:          &Source{File: writeFile(t, pair.certificate)},
					Certificate: &Source{File: writeFile(t, pair.certificate)},
					PrivateKey:  &Source{File: writeFile(t, pair.key)},
				}}
				loaded, err := cfg.LoadSecurity()
				require.NoError(t, err)
				again, err := loaded.LoadSecurity()
				require.NoError(t, err)

				// Wipe one result the way a cleanup might.
				used := loaded.Security().TLS()
				roots := used.RootCAs.Clone()
				require.True(t, used.RootCAs.AppendCertsFromPEM(newClientPair(t).certificate))
				certificate := &used.Certificates[0]
				clear(certificate.Leaf.Raw)
				clear(certificate.Certificate[0])
				switch key := certificate.PrivateKey.(type) {
				case ed25519.PrivateKey:
					clear(key)
				case *rsa.PrivateKey:
					clear(key.D.Bits())
					clear(key.Primes[0].Bits())
				case *ecdsa.PrivateKey:
					clear(key.D.Bits())
				default:
					require.Fail(t, "unexpected key type")
				}
				*certificate = tls.Certificate{}

				for _, other := range []*KafkaConfig{loaded, again} {
					fresh := other.Security().TLS()
					require.True(t, roots.Equal(fresh.RootCAs))
					require.Equal(t, []tls.Certificate{want}, fresh.Certificates)
				}
			})
		}
	})

	t.Run("shared source is read once", func(t *testing.T) {
		for _, kind := range []string{"file", "env"} {
			t.Run(kind, func(t *testing.T) {
				combined := join(pair.certificate, pair.key)
				source := Source{Env: variable}
				rotate := func() { t.Setenv(variable, "sentinel") }
				if kind == "file" {
					source = Source{File: writeFile(t, combined)}
					rotate = func() { require.NoError(t, os.Remove(source.File)) }
				} else {
					t.Setenv(variable, string(combined))
				}
				certificate, key := source, source
				cfg := &KafkaConfig{TLS: &TLSConfig{Certificate: &certificate, PrivateKey: &key}}
				loaded, err := cfg.LoadSecurity()
				require.NoError(t, err)
				want := loaded.Security().TLS().Certificates

				// Change the source after the first read. Both fields must
				// still see the data of that read.
				sources := sourceCache{}
				_, err = sources.read("tls.certificate", &certificate)
				require.NoError(t, err)
				rotate()
				rebuilt, err := cfg.TLS.load(sources)
				require.NoError(t, err)
				got, err := rebuilt.config()
				require.NoError(t, err)
				require.Equal(t, want, got.Certificates)

				// A new load reads again.
				_, err = cfg.LoadSecurity()
				require.ErrorContains(t, err, "tls.certificate is ")
			})
		}
	})

	eachSide(t, func(t *testing.T, object string, decode func(string) (*KafkaConfig, error)) {
		// Loaded material must not stand in for different settings.
		t.Run("changed after loading", func(t *testing.T) {
			_, loaded := load(t, decode)
			for name, change := range map[string]func(*KafkaConfig){
				"tls removed":         func(c *KafkaConfig) { c.TLS = nil },
				"tls replaced":        func(c *KafkaConfig) { c.TLS = &TLSConfig{} },
				"tls CA":              func(c *KafkaConfig) { c.TLS.CA.File = "/sentinel" },
				"tls server name":     func(c *KafkaConfig) { c.TLS.ServerName = "sentinel" },
				"tls certificate":     func(c *KafkaConfig) { *c.TLS.Certificate = Source{Env: variable} },
				"tls key":             func(c *KafkaConfig) { *c.TLS.PrivateKey = Source{Env: variable} },
				"sasl removed":        func(c *KafkaConfig) { c.SASL = nil },
				"sasl mechanism":      func(c *KafkaConfig) { c.SASL.Mechanism = "PLAIN" },
				"sasl username":       func(c *KafkaConfig) { c.SASL.Username = "sentinel" },
				"sasl password":       func(c *KafkaConfig) { c.SASL.Password.Env = "SENTINEL" },
				"sasl invalid source": func(c *KafkaConfig) { c.SASL.Password = nil },
			} {
				t.Run(name, func(t *testing.T) {
					changed := loaded.Clone()
					changed.SeedBrokers = []string{"destination"}
					again, err := changed.LoadSecurity()
					require.NoError(t, err, "other fields can change")
					require.Same(t, loaded.Security(), again.Security())

					change(changed)
					field, _, _ := strings.Cut(name, " ")
					again, err = changed.LoadSecurity()
					require.EqualError(t, err, field+" is invalid: it changed after the settings were loaded")
					require.Nil(t, again)
					require.NoError(t, loaded.ValidateSecurity(), "copies are independent")
				})
			}
		})

		t.Run("redaction", func(t *testing.T) {
			_, loaded := load(t, decode)
			whole := &KMonConfig{ProducerKafkaConfig: loaded}
			if object == "consumerKafkaConfig" {
				whole = &KMonConfig{ConsumerKafkaConfig: loaded}
			}
			requireNoSentinel(t, whole.String())
			require.Contains(t, whole.String(), `"serverName":"broker"`)
			require.Contains(t, whole.String(), `"mechanism":"SCRAM-SHA-256"`)
			require.Contains(t, whole.String(), `"env":"[redacted]"`)
			key := strings.Split(string(pair.key), "\n")[1]
			for _, format := range []string{"%v", "%+v", "%#v", "%s", "%d", "%q"} {
				for _, value := range []any{whole, *whole, loaded, *loaded} {
					text := fmt.Sprintf(format, value)
					// Verbs that do not fit a struct make fmt follow one pointer more.
					if strings.HasSuffix(format, "v") {
						requireNoSentinel(t, text)
					}
					require.NotContains(t, text, "sentinel-password")
					require.NotContains(t, text, key)
				}
				require.Equal(t, "[redacted]", fmt.Sprintf(format, loaded.Security()))
				require.Equal(t, "[redacted]", fmt.Sprintf(format, *loaded.Security()))
			}
		})

		t.Run("copies", func(t *testing.T) {
			cfg, loaded := load(t, decode)
			require.Nil(t, cfg.Security(), "the receiver stays unloaded")

			// A second read would now see other values or fail.
			t.Setenv(variable, "changed")
			again, err := loaded.LoadSecurity()
			require.NoError(t, err)
			require.Equal(t, loaded, again)
			require.Same(t, loaded.Security(), again.Security())

			for _, clone := range []*KafkaConfig{loaded, again} {
				require.NotSame(t, cfg.TLS, clone.TLS)
				require.NotSame(t, cfg.TLS.CA, clone.TLS.CA)
				require.NotSame(t, cfg.TLS.Certificate, clone.TLS.Certificate)
				require.NotSame(t, cfg.TLS.PrivateKey, clone.TLS.PrivateKey)
				require.NotSame(t, cfg.SASL, clone.SASL)
				require.NotSame(t, cfg.SASL.Password, clone.SASL.Password)
			}
			require.NotSame(t, loaded.TLS, again.TLS)
			require.NotSame(t, loaded.SASL.Password, again.SASL.Password)
			loaded.SeedBrokers[0] = "changed"
			require.Equal(t, "broker", again.SeedBrokers[0])

			settings := again.Security().TLS()
			require.Equal(t, "broker", settings.ServerName)
			settings.ServerName = "changed"
			require.Equal(t, "broker", again.Security().TLS().ServerName)
			_, username, password, ok := again.Security().SASL()
			require.True(t, ok)
			require.Equal(t, "sentinel-user", username)
			require.Equal(t, "sentinel-password", password)
		})
	})
}
