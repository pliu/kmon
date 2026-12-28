package config

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/netip"
	"os"
	"reflect"
	"regexp"
	"slices"
	"strings"
)

// TLSConfig enables TLS by its presence. Without a CA the system roots apply.
type TLSConfig struct {
	CA          *Source `json:"ca,omitempty"`
	ServerName  string  `json:"serverName,omitempty"`
	Certificate *Source `json:"certificate,omitempty"`
	PrivateKey  *Source `json:"privateKey,omitempty"`
}

// SASLConfig enables SASL by its presence. Every field is required.
type SASLConfig struct {
	Mechanism string  `json:"mechanism"`
	Username  string  `json:"username"`
	Password  *Source `json:"password"`
}

// Source names the one place to read a secret or certificate from.
type Source struct {
	File string `json:"file,omitempty"`
	Env  string `json:"env,omitempty"`
}

// Security holds loaded TLS and SASL material. It never changes after loading.
type Security struct {
	// A second pointer, because verbs such as %s make fmt follow the first
	// one from a KafkaConfig without calling Format.
	material *material
}

type material struct {
	// The settings this was loaded from, to notice later changes.
	tlsSettings  *TLSConfig
	saslSettings *SASLConfig

	tls                           *tlsMaterial // Nil without TLS.
	mechanism, username, password string
}

// tlsMaterial keeps the checked PEM bytes and never hands them out.
type tlsMaterial struct {
	serverName           string
	ca, certificate, key []byte
}

// TLS returns a new copy of the client settings, or nil without TLS.
// Config.Clone would share the roots, certificates and private key, so a
// caller changing or wiping one result could break other connections. Parse
// again instead.
func (s *Security) TLS() *tls.Config {
	if s.material.tls == nil {
		return nil
	}
	cfg, err := s.material.tls.config()
	if err != nil {
		// LoadSecurity has parsed the same bytes. Never return nil here,
		// because that means plaintext.
		panic("loaded TLS settings no longer parse: " + err.Error())
	}
	return cfg
}

func (m *tlsMaterial) config() (*tls.Config, error) {
	cfg := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: m.serverName}
	if m.ca != nil {
		roots, err := parseCA(m.ca)
		if err != nil {
			return nil, err
		}
		cfg.RootCAs = roots
	}
	if m.certificate != nil {
		pair, err := parseClientPair(m.certificate, m.key)
		if err != nil {
			return nil, err
		}
		cfg.Certificates = []tls.Certificate{pair}
	}
	return cfg, nil
}

// SASL returns the credentials for pkg/clients. Never log them.
func (s *Security) SASL() (mechanism, username, password string, ok bool) {
	m := s.material
	return m.mechanism, m.username, m.password, m.mechanism != ""
}

// ExposesPassword reports whether connections send the password unencrypted.
// It accepts nil, which stands for a config without security settings.
func (s *Security) ExposesPassword() bool {
	return s != nil && s.material.mechanism == "PLAIN" && s.material.tls == nil
}

// Format hides the material from every fmt verb. The value receiver also
// covers a dereferenced copy.
func (Security) Format(f fmt.State, _ rune) {
	_, _ = io.WriteString(f, redacted)
}

const redacted = "[redacted]"

// Security returns the loaded material, or nil when nothing is loaded or configured.
func (cfg *KafkaConfig) Security() *Security {
	return cfg.security
}

// Errors name a field and one of these categories. They never include
// configured values or underlying errors, since a secret can be pasted into
// the wrong field.
const (
	missing    = "missing"
	unreadable = "unreadable"
	tooLarge   = "too large"
	irregular  = "not a regular file"
	empty      = "empty"
	invalid    = "invalid"
)

func fieldError(field, category string) error {
	return fmt.Errorf("%s is %s", field, category)
}

func invalidField(field, reason string) error {
	return fmt.Errorf("%s is %s: %s", field, invalid, reason)
}

// ValidateSecurity checks the shape of the TLS and SASL settings without
// reading any file or variable. It also rejects a loaded config whose settings
// have changed since. The loaded material would silently replace the new ones,
// and could send one cluster's credentials to another.
func (cfg *KafkaConfig) ValidateSecurity() error {
	if cfg.security != nil {
		const changed = "it changed after the settings were loaded"
		loaded := cfg.security.material
		if !reflect.DeepEqual(cfg.TLS, loaded.tlsSettings) {
			return invalidField("tls", changed)
		}
		if !reflect.DeepEqual(cfg.SASL, loaded.saslSettings) {
			return invalidField("sasl", changed)
		}
	}
	if t := cfg.TLS; t != nil {
		if t.CA != nil {
			if err := t.CA.validate("tls.ca"); err != nil {
				return err
			}
		}
		if t.ServerName != "" && !validServerName(t.ServerName) {
			return invalidField("tls.serverName", "use one host name or IP address without a port")
		}
		if t.Certificate != nil || t.PrivateKey != nil {
			if err := t.Certificate.validate("tls.certificate"); err != nil {
				return err
			}
			if err := t.PrivateKey.validate("tls.privateKey"); err != nil {
				return err
			}
		}
	}
	if s := cfg.SASL; s != nil {
		switch s.Mechanism {
		case "PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512":
		case "":
			return fieldError("sasl.mechanism", missing)
		default:
			return invalidField("sasl.mechanism", "use PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512")
		}
		if s.Username == "" {
			return fieldError("sasl.username", missing)
		}
		if strings.Contains(s.Username, "\x00") {
			return fieldError("sasl.username", invalid)
		}
		return s.Password.validate("sasl.password")
	}
	return nil
}

var environmentName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

func (s *Source) validate(field string) error {
	switch {
	case s == nil:
		return fieldError(field, missing)
	case (s.File == "") == (s.Env == ""):
		return invalidField(field, "set exactly one of file and env")
	case s.Env != "" && !environmentName.MatchString(s.Env):
		return fieldError(field+".env", invalid)
	}
	return nil
}

func validServerName(name string) bool {
	if addr, err := netip.ParseAddr(name); err == nil {
		return addr.Zone() == ""
	}
	return ValidHostName(name)
}

// Allow underscores in local broker names, including Compose service names.
var hostLabel = regexp.MustCompile(`^[a-zA-Z0-9_]([a-zA-Z0-9_-]{0,61}[a-zA-Z0-9_])?$`)

// ValidHostName applies the rules shared by seed brokers and tls.serverName.
func ValidHostName(host string) bool {
	host = strings.TrimSuffix(host, ".")
	if len(host) > 253 {
		return false
	}
	for _, label := range strings.Split(host, ".") {
		if !hostLabel.MatchString(label) {
			return false
		}
	}
	return true
}

// LoadSecurity validates the settings, reads each source once and returns a
// deep copy holding the result. A loaded config is copied without reading
// again. To load changed settings, build a new KafkaConfig from them.
func (cfg *KafkaConfig) LoadSecurity() (*KafkaConfig, error) {
	if err := cfg.ValidateSecurity(); err != nil {
		return nil, err
	}
	if cfg.security != nil {
		return cfg.Clone(), nil
	}
	loaded := cfg.Clone()
	if cfg.TLS == nil && cfg.SASL == nil {
		return loaded, nil
	}
	// Keep separate copies, because the caller can change the returned config.
	settings := cfg.Clone()
	m := &material{tlsSettings: settings.TLS, saslSettings: settings.SASL}
	sources := sourceCache{}
	if cfg.TLS != nil {
		var err error
		if m.tls, err = cfg.TLS.load(sources); err != nil {
			return nil, err
		}
	}
	if cfg.SASL != nil {
		password, err := cfg.SASL.loadPassword(sources)
		if err != nil {
			return nil, err
		}
		m.mechanism, m.username, m.password = cfg.SASL.Mechanism, cfg.SASL.Username, password
	}
	loaded.security = &Security{m}
	return loaded, nil
}

func (t *TLSConfig) load(sources sourceCache) (*tlsMaterial, error) {
	m := &tlsMaterial{serverName: t.ServerName}
	var err error
	if t.CA != nil {
		if m.ca, err = sources.read("tls.ca", t.CA); err != nil {
			return nil, err
		}
	}
	if t.Certificate != nil {
		if m.certificate, err = sources.read("tls.certificate", t.Certificate); err != nil {
			return nil, err
		}
		if m.key, err = sources.read("tls.privateKey", t.PrivateKey); err != nil {
			return nil, err
		}
	}
	if _, err := m.config(); err != nil {
		return nil, err
	}
	return m, nil
}

func (s *SASLConfig) loadPassword(sources sourceCache) (string, error) {
	const field = "sasl.password"
	data, err := sources.read(field, s.Password)
	if err != nil {
		return "", err
	}
	password := string(data)
	if s.Password.File != "" {
		if line, ok := strings.CutSuffix(password, "\n"); ok {
			password = strings.TrimSuffix(line, "\r")
		}
	}
	if password == "" {
		return "", fieldError(field, empty)
	}
	if strings.Contains(password, "\x00") {
		return "", fieldError(field, invalid)
	}
	return password, nil
}

// A sourceCache lets fields that name the same source share one read during a
// load. Otherwise a rotation between two reads of a combined PEM file could
// pair an old certificate with a new key.
type sourceCache map[Source][]byte

func (c sourceCache) read(field string, s *Source) ([]byte, error) {
	if data, ok := c[*s]; ok {
		return data, nil
	}
	data, err := s.read(field)
	if err != nil {
		return nil, err
	}
	c[*s] = data
	return data, nil
}

const maxSourceBytes = 1 << 20

func (s *Source) read(field string) ([]byte, error) {
	if s.Env != "" {
		value, ok := os.LookupEnv(s.Env)
		if !ok {
			return nil, fieldError(field, missing)
		}
		if value == "" {
			return nil, fieldError(field, empty)
		}
		return []byte(value), nil
	}

	// Opening a pipe can block, so check the type first. Stat follows the
	// symlinks that mounted secrets use.
	info, err := os.Stat(s.File)
	if err != nil {
		return nil, fileError(field, err)
	}
	if !info.Mode().IsRegular() {
		return nil, fieldError(field, irregular)
	}
	file, err := os.Open(s.File)
	if err != nil {
		return nil, fileError(field, err)
	}
	defer func() { _ = file.Close() }()
	data, err := io.ReadAll(io.LimitReader(file, maxSourceBytes+1))
	switch {
	case err != nil:
		return nil, fileError(field, err)
	case len(data) > maxSourceBytes:
		return nil, fieldError(field, tooLarge)
	case len(data) == 0:
		return nil, fieldError(field, empty)
	}
	return data, nil
}

func fileError(field string, err error) error {
	if errors.Is(err, fs.ErrNotExist) {
		return fieldError(field, missing)
	}
	// This covers fs.ErrPermission and every other I/O failure.
	return fieldError(field, unreadable)
}

// decodePEM reports false when a block is damaged. pem.Decode skips those
// silently, so compare its results with the block headers.
func decodePEM(data []byte) ([]*pem.Block, bool) {
	begins := 0
	for _, line := range bytes.Split(data, []byte("\n")) {
		if bytes.HasPrefix(bytes.TrimSpace(line), []byte("-----BEGIN")) {
			begins++
		}
	}
	var blocks []*pem.Block
	for {
		block, rest := pem.Decode(data)
		if block == nil {
			return blocks, len(blocks) > 0 && len(blocks) == begins
		}
		blocks = append(blocks, block)
		data = rest
	}
}

func parseCA(data []byte) (*x509.CertPool, error) {
	err := invalidField("tls.ca", "every PEM block must be a certificate")
	blocks, ok := decodePEM(data)
	if !ok {
		return nil, err
	}
	pool := x509.NewCertPool()
	for _, block := range blocks {
		if block.Type != "CERTIFICATE" {
			return nil, err
		}
		certificate, parseErr := x509.ParseCertificate(block.Bytes)
		if parseErr != nil {
			return nil, err
		}
		pool.AddCert(certificate)
	}
	return pool, nil
}

func parseClientPair(certificate, key []byte) (tls.Certificate, error) {
	err := invalidField("tls.certificate", "a PEM certificate chain is required")
	blocks, ok := decodePEM(certificate)
	if !ok {
		return tls.Certificate{}, err
	}
	// X509KeyPair ignores other block types and parses only the first certificate.
	certificates := 0
	for _, block := range blocks {
		if block.Type != "CERTIFICATE" {
			continue
		}
		if _, parseErr := x509.ParseCertificate(block.Bytes); parseErr != nil {
			return tls.Certificate{}, err
		}
		certificates++
	}
	if certificates == 0 {
		return tls.Certificate{}, err
	}

	const field = "tls.privateKey"
	blocks, ok = decodePEM(key)
	if !ok {
		return tls.Certificate{}, invalidField(field, "a PEM private key is required")
	}
	for _, block := range blocks {
		if block.Type == "ENCRYPTED PRIVATE KEY" || strings.Contains(block.Headers["Proc-Type"], "ENCRYPTED") || block.Headers["DEK-Info"] != "" {
			return tls.Certificate{}, invalidField(field, "encrypted keys are unsupported")
		}
	}
	pair, pairErr := tls.X509KeyPair(certificate, key)
	if pairErr != nil {
		return tls.Certificate{}, invalidField(field, "a private key matching tls.certificate is required")
	}
	return pair, nil
}

func clonePointer[T any](p *T) *T {
	if p == nil {
		return nil
	}
	c := *p
	return &c
}

// Clone returns a deep copy of the settings that shares the immutable loaded
// material. It returns nil for a nil config.
func (cfg *KafkaConfig) Clone() *KafkaConfig {
	c := clonePointer(cfg)
	if c == nil {
		return nil
	}
	c.SeedBrokers = slices.Clone(cfg.SeedBrokers)
	if c.TLS = clonePointer(cfg.TLS); c.TLS != nil {
		c.TLS.CA = clonePointer(c.TLS.CA)
		c.TLS.Certificate = clonePointer(c.TLS.Certificate)
		c.TLS.PrivateKey = clonePointer(c.TLS.PrivateKey)
	}
	if c.SASL = clonePointer(cfg.SASL); c.SASL != nil {
		c.SASL.Password = clonePointer(c.SASL.Password)
	}
	return c
}

// redact returns a deep copy that is safe to print. It keeps the mechanism,
// the server name and the kind of each source.
func (cfg *KafkaConfig) redact() *KafkaConfig {
	c := cfg.Clone()
	if c == nil {
		return nil
	}
	if c.TLS != nil {
		c.TLS.CA.redact()
		c.TLS.Certificate.redact()
		c.TLS.PrivateKey.redact()
	}
	if c.SASL != nil {
		c.SASL.Username = redacted
		c.SASL.Password.redact()
	}
	return c
}

func (s *Source) redact() {
	if s == nil {
		return
	}
	if s.File != "" {
		s.File = redacted
	}
	if s.Env != "" {
		s.Env = redacted
	}
}

// A shape describes a value that checkConfigValues inspects.
type shape struct {
	expected string           // The type to report for null. Empty permits null.
	fields   map[string]shape // The inspected fields of an object.
}

var (
	stringShape  = shape{expected: "string"}
	integerShape = shape{expected: "integer"}
	sourceShape  = shape{"object", map[string]shape{"file": stringShape, "env": stringShape}}
	tlsShape     = shape{"object", map[string]shape{
		"ca": sourceShape, "serverName": stringShape, "certificate": sourceShape, "privateKey": sourceShape,
	}}
	saslShape = shape{"object", map[string]shape{
		"mechanism": stringShape, "username": stringShape, "password": sourceShape,
	}}
	// The Kafka objects themselves keep the usual handling of null.
	kafkaShape  = shape{fields: map[string]shape{"tls": tlsShape, "sasl": saslShape}}
	configShape = shape{fields: map[string]shape{
		"producerKafkaConfig":             kafkaShape,
		"consumerKafkaConfig":             kafkaShape,
		"sampleFrequencyMs":               integerShape,
		"statsWindowSeconds":              integerShape,
		"topicReconciliationFrequencyMin": integerShape,
	}}
)

// checkConfigValues rejects null for the timing and security fields, and empty
// strings for the security fields. It checks every occurrence, so a repeated
// key cannot hide one. encoding/json ignores null for an int and turns it into
// an absent pointer, which would silently downgrade a connection to plaintext.
// An empty string looks like an omitted field after decoding, so a failed
// template substitution could select another secret source or certificate name.
// The input has already passed the typed decoder, so any other value has the
// right type.
func checkConfigValues(dec *json.Decoder, path string, value shape) error {
	token, err := dec.Token()
	if err != nil {
		return configDecodeError(err)
	}
	if token == nil && value.expected != "" {
		return typeError(path, value.expected)
	}
	if token == "" {
		return typeError(path, "nonempty string")
	}
	if token != json.Delim('{') {
		return nil
	}
	for dec.More() {
		key, err := dec.Token()
		if err != nil {
			return configDecodeError(err)
		}
		name, ok := value.match(key)
		if !ok {
			if err := dec.Decode(new(json.RawMessage)); err != nil {
				return configDecodeError(err)
			}
			continue
		}
		child := name
		if path != "" {
			child = path + "." + name
		}
		if err := checkConfigValues(dec, child, value.fields[name]); err != nil {
			return err
		}
	}
	if _, err := dec.Token(); err != nil {
		return configDecodeError(err)
	}
	return nil
}

// match finds a field the way the typed decoder does, ignoring case.
func (s shape) match(key json.Token) (string, bool) {
	text, _ := key.(string)
	for name := range s.fields {
		if strings.EqualFold(name, text) {
			return name, true
		}
	}
	return "", false
}
