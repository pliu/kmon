# Connection security

## Responsibility

Item 3 adds TLS and SASL to every Kafka connection kmon opens. The producer and consumer sides are configured separately. `pkg/config` decodes, checks and loads the settings. `pkg/clients` turns loaded settings into franz-go options. No other package handles certificates, keys or passwords.

A configuration without `tls` and `sasl` keeps its current plaintext behavior. Validation stays strict, and every malformed option fails before kmon contacts Kafka.

## Interface

### Configuration

Each Kafka object accepts two optional objects next to `seedBrokers`.

| Field | Type | Rule |
| --- | --- | --- |
| `tls` | object | Presence enables TLS. `{}` uses system trust and verifies each broker's own hostname. |
| `tls.ca` | source | PEM bundle that **replaces** the system roots. |
| `tls.serverName` | string | One name or IP address to verify on every broker of this cluster. Omit to verify the host being dialed. |
| `tls.certificate`, `tls.privateKey` | sources | PEM client certificate chain and unencrypted key. Supply both or neither. |
| `sasl` | object | Presence enables SASL. All three fields below are required. |
| `sasl.mechanism` | string | Exactly `PLAIN`, `SCRAM-SHA-256` or `SCRAM-SHA-512`. |
| `sasl.username` | string | Nonempty, without NUL. |
| `sasl.password` | source | Nonempty after loading, without NUL. |

A **source** is an object with exactly one nonempty field: `{"file": "<path>"}` or `{"env": "<name>"}`. Secrets are never written inline, so a string at `sasl.password` is a type error. Relative paths resolve against the working directory, like `-config.path`. Environment names match `^[A-Za-z_][A-Za-z0-9_]*$`.

### Go types

Add these to `pkg/config`, with the existing `json` tag style and `omitempty` on optional fields. Keep `Mechanism` a plain `string` so type errors still say "expected string".

```go
type KafkaConfig struct {
	SeedBrokers []string    // unchanged
	TLS         *TLSConfig  // json "tls"
	SASL        *SASLConfig // json "sasl"
	security    *Security   // set only by LoadSecurity
}

type TLSConfig struct {
	CA, Certificate, PrivateKey *Source
	ServerName                  string
}

type SASLConfig struct {
	Mechanism, Username string
	Password            *Source
}

type Source struct{ File, Env string }
```

| Operation | Contract |
| --- | --- |
| `(*KafkaConfig).ValidateSecurity() error` | Check shape only. Read no file or variable. Errors start with the path inside the Kafka object, for example `sasl.password`. |
| `(*KafkaConfig).LoadSecurity() (*KafkaConfig, error)` | Validate, read each source once and return a deep copy holding an immutable `*Security`. If the receiver is already loaded, return a deep copy sharing the same material without reading again. |
| `(*KafkaConfig).Security() *Security` | Loaded material, or nil when nothing is loaded or configured. |
| `(*Security).TLS() *tls.Config` | A clone, or nil without TLS. |
| `(*Security).SASL() (mechanism, username, password string, ok bool)` | Credentials for `pkg/clients` only. |
| `(*Security).Format(fmt.State, rune)` | Always write `[redacted]`. Keep `Security` behind a pointer in an unexported field, because `fmt` does not call methods on nested unexported values. |

`pkg/clients/security.go` maps loaded material to options.

| Setting | franz-go v1.19.5 option |
| --- | --- |
| TLS | `kgo.DialTLSConfig`. It clones the config per dial and fills an empty `ServerName` from the broker being dialed. |
| `PLAIN` | `kgo.SASL` with `plain.Auth.AsMechanism()` |
| `SCRAM-SHA-256`, `SCRAM-SHA-512` | `kgo.SASL` with `scram.Auth.AsSha256Mechanism()` or `AsSha512Mechanism()` |

Pass exactly one mechanism so the client can never fall back to a weaker one. Do not set a `kgo` logger in either log mode.

## Interactions

```mermaid
flowchart TD
    J[Strict JSON decode] --> V[Validate shape on both sides]
    V --> L[Load sources once]
    L --> S[Private service snapshot]
    S --> A[Producer admin]
    A --> D[Legacy delete client]
    S --> P[Probe client]
    S --> C[Mirror consumer]
    C --> R[Renewed mirror consumer]
```

Every connection gets its settings through `clientOptions` in `pkg/clients/kafka.go`, which both factories already share.

| Connection | Side | How it gets the settings |
| --- | --- | --- |
| Producer admin, including ID-fenced deletes | Producer | `GetFranzGoClient` |
| Legacy name deletion | Producer | Existing copy of the admin's `client.Opts()`, which keeps TLS and SASL |
| Probe client, shared with the ordinary consumer | Producer | `GetProbeClient` |
| Mirror consumer | Consumer | `GetFranzGoClient` |
| Renewed mirror consumer | Consumer | The existing factory closure, which captures the loaded consumer copy |

**Nothing is inherited between sides.** A mirror whose consumer object has no `tls` connects to the destination in plaintext even if the producer uses TLS. Say this in the README. In ordinary mode only the producer object exists and covers production and consumption.

### Construction order

`NewKMonFromConfig` does the following. Any failure returns before a Kafka client exists.

1. Clone both Kafka objects. `cloneKafkaConfig` also deep-copies `TLS`, `SASL` and their sources.
2. Run the existing monitor checks, then `ValidateSecurity` for the consumer.
3. Run the existing manager checks (interval, producer seeds, source topic), then `ValidateSecurity` for the producer. Move them into a private helper shared with `NewTopicManagerFromConfig` so the current error precedence stays the same.
4. Load the producer side, then the consumer side, into the snapshot.
5. Construct the manager. All later monitors and mirror renewals use this snapshot.

`NewTopicManagerFromConfig` and `NewMonitorFromConfig` also accept a config that has not been loaded. They validate and load before constructing any client. The mirror factory must capture the loaded consumer copy, so renewals never read a source again. Prefix errors with `producerKafkaConfig.` or `consumerKafkaConfig.` as for seeds.

`clientOptions` fails closed. If `TLS` or `SASL` is set and the config is not loaded, it loads it or returns an error. It never builds a plaintext client from a config that asks for security.

## Behavior

### Decoding

Keep the typed decoder with `DisallowUnknownFields`. Do not add custom `UnmarshalJSON` methods to these types: they would drop strictness and field paths for nested keys.

`encoding/json` silently turns `null` into an absent pointer, which here would downgrade a connection to plaintext. After typed decoding succeeds, scan the same bytes once with `Decoder.Token`. Reject `null` for `tls`, `sasl` or anything inside them, in either Kafka object. Compare names with `strings.EqualFold` and check every occurrence, so a duplicate key cannot hide one. Report it like other type errors, for example `producerKafkaConfig.tls expected object`. Other `null` handling is unchanged.

Repeated keys keep the existing merge behavior. A merge that leaves both `file` and `env` set fails validation.

### Validation and loading

| Check | Failure |
| --- | --- |
| `serverName` | Accept a hostname under the existing broker label rules or an IP literal. Reject a port, scheme, wildcard or whitespace. |
| Source shape | Neither or both of `file` and `env`, or an invalid environment name. |
| File | Must resolve to a regular file of at most 1 MiB. Symlinks are allowed because mounted secrets use them. Rejecting pipes and devices keeps startup from hanging. |
| Environment | Must be set and nonempty. |
| Password | Strip one trailing LF or CRLF from a file. Use an environment value verbatim. Then reject empty values and NUL. |
| CA bundle | At least one `CERTIFICATE` block. Every block must be a parseable certificate. |
| Client pair | Must parse and match. Report an encrypted key as unsupported. |

Build `tls.Config` with `MinVersion` TLS 1.2, `RootCAs` only when `ca` is set and one certificate when the pair is set. There is no option to skip verification.

Errors name the field and one of these fixed categories: missing, unreadable, too large, not a regular file, empty, invalid. Never include the path, variable name, PEM text, username or an underlying error string, because an operator may paste a secret into the wrong field. Classify with `errors.Is` against `fs.ErrNotExist` and `fs.ErrPermission`.

### Redaction

| Surface | Rule |
| --- | --- |
| `KMonConfig.String()` | Marshal a redacted deep copy. Replace the username and each source value with `[redacted]`. Keep the mechanism, the server name and whether a source is `file` or `env`. Output for a plaintext config is byte-for-byte unchanged. |
| SASL exchange errors | Wrap the mechanism and session. Replace any `Authenticate` or `Challenge` error with a fixed `SASL authentication exchange failed`. The SCRAM library's own errors can quote server text and a value derived from the password. |
| Broker authentication errors | franz-go appends the broker's message to the Kafka error. In `finishReconciliation`, reduce an error matching `kerr.SaslAuthenticationFailed`, `UnsupportedSaslMechanism` or `IllegalSaslState` to that bare Kafka error. This keeps the code and `errors.Is`, and drops the text. |
| Certificate errors | Keep them. They name hosts and issuers, which operators need. |

Never log a config, `Security` value or client option in either log mode.

### Failure at runtime

| Fault | What an operator sees |
| --- | --- |
| Producer credentials or CA rejected | Reconciliation fails and retries every five seconds. `kmon_reconciliation_failures_total` rises, `kmon_monitor_present` is 0 and `/ready` stays 503. |
| Mirror consumer credentials or CA rejected | The source monitor runs and producer counters rise. `/ready` stays 503 and the last-consume timestamp stays 0. |

**The mirror case logs nothing.** franz-go retries the failing metadata request internally and `PollFetches` does not return, so `kmon_consume_message_failure_count` does not move either. Document this symptom in the README. A new destination health signal is outside this batch.

Credentials and certificates are read once at startup. Rotating them requires a restart, which keeps the topic and starts a new monitor. This avoids a half-rotated secret stopping the process when a monitor is replaced.

### Supported combinations

| Kafka listener | `tls` | `sasl` | Notes |
| --- | --- | --- | --- |
| `PLAINTEXT` | absent | absent | Existing behavior |
| `SSL` | set | absent | Add the client pair for mutual TLS |
| `SASL_SSL` | set | set | Any supported mechanism, with or without a client pair |
| `SASL_PLAINTEXT` | absent | set | Allowed. `PLAIN` sends the password unencrypted, so log one startup warning naming only the Kafka object. |

Not supported: OAUTHBEARER, GSSAPI, AWS IAM, JKS or PKCS#12 stores, encrypted keys and disabled verification.

### Permissions

Document this table in the README. kmon uses no consumer group.

| Principal | Resource | Operations |
| --- | --- | --- |
| Producer side, both modes | `producerMonitoringTopic` | Describe, DescribeConfigs, Create, Delete, Write |
| Producer side, ordinary mode | `producerMonitoringTopic` | also Read |
| Producer side, older brokers | Cluster | IdempotentWrite, where the broker does not accept Write on a topic for idempotent producers |
| Consumer side, mirror mode | `consumerMonitoringTopic` | Describe, Read |

Describe on other topics is optional. Kafka leaves topics out of the full listing when the principal cannot describe them, and kmon uses that listing to find brokers that are offline when a topic is first created.

### Examples for the README

Ordinary mode, with SCRAM over TLS:

```json
{
  "producerKafkaConfig": {
    "seedBrokers": ["kafka-1.example.com:9093", "kafka-2.example.com:9093"],
    "tls": { "ca": { "file": "/etc/kmon/source-ca.pem" } },
    "sasl": {
      "mechanism": "SCRAM-SHA-512",
      "username": "kmon",
      "password": { "env": "KMON_SOURCE_PASSWORD" }
    }
  },
  "producerMonitoringTopic": "kmon-probe"
}
```

Mirror mode, with a different CA, mutual TLS and separate credentials for the destination:

```json
{
  "producerKafkaConfig": {
    "seedBrokers": ["source.example.com:9093"],
    "tls": { "ca": { "file": "/etc/kmon/source-ca.pem" } },
    "sasl": {
      "mechanism": "SCRAM-SHA-512",
      "username": "kmon-source",
      "password": { "file": "/run/secrets/source-password" }
    }
  },
  "producerMonitoringTopic": "kmon-probe",
  "consumerKafkaConfig": {
    "seedBrokers": ["10.0.0.5:9093"],
    "tls": {
      "ca": { "file": "/etc/kmon/destination-ca.pem" },
      "serverName": "destination.example.com",
      "certificate": { "file": "/etc/kmon/client.pem" },
      "privateKey": { "file": "/run/secrets/client-key.pem" }
    },
    "sasl": {
      "mechanism": "SCRAM-SHA-256",
      "username": "kmon-destination",
      "password": { "env": "KMON_DESTINATION_PASSWORD" }
    }
  },
  "consumerMonitoringTopic": "source.kmon-probe"
}
```

Replace the README's statement that `tls` and `sasl` are unsupported. See [verification](verification.md#connection-security-checks) for the fixture and acceptance cases.
