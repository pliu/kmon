# Process, configuration and health

## Responsibility

`main.go` owns arguments, signals, logs, the HTTP listener and exit status. `pkg/config` decodes the file. `pkg/kmon` validates local inputs, records manager results and decides whether consumption is fresh. The process can report an outage before Kafka has ever answered. TLS and SASL settings follow [connection security](connection-security.md).

## Interface

| Surface | Contract |
| --- | --- |
| CLI | Keep `-config.path` default `config.yaml`, `-metrics.port` integer default 2112 and `-debug` false with phuslu logging. Help for the path says “Path to a JSON configuration file (one object, regardless of extension)”. |
| `config.GetKMonConfigFromBytes(data *[]byte) (*KMonConfig, error)` | Keep the signature, tags, getters and file selection. Reject unknown JSON fields, invalid types and additional input. Semantic checks still run in each configured constructor. |
| Private process runner | Return errors to main for a single nonzero exit after cleanup. Accept a cancellation context. Separate listener acquisition and serving on a supplied `net.Listener` so tests can exercise both paths. |
| `GET /metrics` | Keep `promhttp.Handler()` on the default registry. Serve process and Go metrics with HTTP 200 even if Kafka has never responded. |
| `GET /healthz` | Respond 200 with `ok` while serving, independently of Kafka, reconciliation and monitor presence. |
| `GET /ready` | Use `KMon.Ready() bool` for that instance. Respond 200 with `ready` or 503 with `not ready`. Plain text, no diagnostics or configuration. Preserve 404 at `/`. |

Keep the existing mux per server. Health handlers read only local state. No handler issues Kafka requests, waits for startup or takes the reconciliation mutex. No endpoint triggers a quantile refresh. Test the mux with an injected readiness function and exercise the real readiness decision separately.

## Interactions

```mermaid
flowchart TD
    F[Decode JSON] --> B[Bind listener]
    B -->|failure| E[Exit nonzero]
    B -->|success| K[Validate, load secrets and construct KMon]
    K -->|failure| C[Close listener]
    C --> E
    K -->|success| S[Serve HTTP and start manager]
    S -->|signal| D[Cancel and drain]
    S -->|serve error| D
    D -->|unexpected error or timeout| E
    D -->|clean shutdown| O[Exit zero]
```

### Listener lifecycle

1. Read the selected file and decode locally. Keep missing-file errors distinct. Establish a root cancelled by interrupt or SIGTERM and by service failure. Stop signal notification on return. Bind TCP synchronously with `net.Listen` at the configured `:port` before constructing any Kafka client. This replaces the former background `ListenAndServe` after `go k.Start()`. On collision wrap the attempted address and underlying OS error, emit no server or kmon start message and exit nonzero. Never fall back to a different port.
2. Own the bound listener until transferring it to `http.Server.Serve`. Run constructor validation and load referenced secrets before opening a Kafka client, starting HTTP or starting the manager. Close the listener on any setup error. Keep the configuration path in logs and omit serialized values. Serve on the same listener, log the actual bound address (including an OS-assigned port for `-metrics.port 0`) and launch `KMon.Start` once under the root. Emit startup success only after successful bind and setup. The first Kafka response is never a prerequisite for serving. On cancellation during setup, skip new work. If construction already succeeded, let `KMon.Start` run under its cancelled root so the manager closes its admin without reconciling.
3. Send the single serve result to a buffered channel. Supervise both it and root cancellation. An unexpected failure, including a permanent accept failure, cancels the root immediately and must reach main with address and cause. Keep that error even when cancellation races the return. The manager and active monitors already use the root. Preserve their context-driven teardown and admin ownership.
4. On either exit path cancel monitoring and call `Shutdown` once using a **fresh background context with a five-second timeout**. Start the drain immediately, independently of Kafka cleanup. Collect the serve result exactly once. `http.ErrServerClosed` during intentional shutdown is expected. Do not convert an unrelated listener error into success. A shutdown error or timeout forces server close and a nonzero exit. Clean SIGINT or SIGTERM logs the normal stop and exits zero. No fatal logging in the serving goroutine or unbounded Kafka join on the HTTP critical path.

### Reconciliation and presence

Three unlabelled collectors are registered once in `pkg/kmon/metrics.go` with the `promauto` default registry. They are scalar, so every fresh process has all three at zero before any manager work. Item 2 adds three more scalars for [sampling coverage](measurements.md#sampling-coverage): both batch counters start at zero, and the period already holds the configured value because `NewKMonFromConfig` sets it before HTTP serving begins. Production runs one service per registry. Do not reset or unregister on replacement. Use isolated processes or sequential deltas for tests sharing the default registry.

| Name | Type | Update |
| --- | --- | --- |
| `kmon_monitor_present` | Gauge | 1 when the current monitor is published, including warmup and stalls. 0 before installation, on withdrawal and on service stop. |
| `kmon_reconciliation_failures_total` | Counter | Add one per completed failed pass with the parent still live. |
| `kmon_last_successful_reconciliation_timestamp_seconds` | Gauge | Unix seconds at the completion of the last successful check, zero until then. |

Update presence under [monitor ownership](monitor-lifecycle.md) at publication and retirement. Avoid polling the pointer for exposition since it can outlive root cancellation. A failed check before withdrawal can leave presence at 1, the previous success time unchanged and consumers still ready. A failed repair after withdrawal keeps presence at 0.

Account once at the common `TopicManager.reconcileLocked` return, after combining operation and one-minute child context errors, before retry handling. Use the parent context to distinguish shutdown from an expired child with a live parent. Exclude root cancellation and passes never entered. A real startup, direct, scheduled, early or retry pass returning an error increments once regardless of internal attempts or joined errors. No increments for individual request retries, fetch errors, log lines or sleeps. Only a successful pass updates the timestamp, including a compatible degraded check, a successful identity-only check and a no-change check. Ignored or coalesced signals do nothing. Read the completion clock only on success. Use a private function defaulting to `time.Now`, with a controlled clock in tests.

## Behavior

### Readiness

Use the greatest eligible **local poll time** on the current monitor. Keep a private `time.Time` maximum on `Monitor`, initially unset. Update it under `Monitor.mu` only in `recordObservation` with the original `obs.consume` if newer. This is the maximum over the same [events that advance partition freshness](measurements.md#consumption-freshness). One maximum implements “any partition” in constant time because the interval and mode are common to the monitor. Never use the producer clock, Kafka record timestamp, time of a delayed acknowledgement, last reconciliation or a quantile as a substitute.

`Ready` rejects a cancelled root or nil current pointer. Under `Monitor.mu` copy the latest time and stopping state, release it, then check retirement under `gaugesMu` and recheck the current pointer and root. Do not nest the locks. A changed pointer fails closed for that request. Use the same monitor clock as consumption. An unset time, a stopped or retired monitor, a negative elapsed time or a stale maximum returns false. Never read mutable maps without ownership. A stalled Kafka call holds neither lock.

**Chosen bound.** Allow a gap of at most the greater of 30 seconds and three configured sample intervals, plus 30 seconds in mirror mode for additional relay delay. Use saturating duration arithmetic up to the maximum Go duration, including the addition. Equality is fresh. At 100 ms sampling the bounds are 30 seconds ordinary and 60 seconds mirrored. At a 20-second interval they are 60 and 90 seconds. The allowance concerns gaps between eligible polls. It places no age limit on the original probe. A mirror with longer intermittent gaps can become unready even if copies eventually arrive.

During warmup, before the first eligible consume, during withdrawal and after a complete stall return 503. Acknowledgements, filtered records and held observations awaiting success cannot make the instance ready. One fresh partition suffices despite failures elsewhere. Mirror renewal retains the maximum at aggregate index zero. Replacement starts empty. A fresh eligible observation restores readiness immediately. Keep scraping even when unready.

### Configuration contract

The file contains **one JSON object** regardless of its suffix. Document a working example in the README alongside [the existing example](../../../../test_config.json). For the repository's dedicated local cluster, save the following as `probe.json` with an exclusively reserved topic, then run `./build/kmon -config.path probe.json`.

```json
{
  "producerKafkaConfig": { "seedBrokers": ["localhost:10000"] },
  "producerMonitoringTopic": "kmon-probe",
  "sampleFrequencyMs": 100
}
```

* Decode with `encoding/json.Decoder` and `DisallowUnknownFields` on the typed configuration, including nested Kafka configs. Decode into a nullable configuration pointer, reject a nil result, require a second decode to return exactly EOF and allow trailing whitespace. Reject empty input, YAML, arrays, scalars, null, multiple objects and trailing garbage. Keep Go's existing matching of known JSON tags and case variants and existing duplicate-known-field behavior. After a successful decode, reject [`null` for any security field](connection-security.md#decoding) so it cannot silently disable TLS or SASL. Struct validation tags alone remain inert.
* The top-level names are `producerKafkaConfig`, `consumerKafkaConfig`, `producerMonitoringTopic`, `consumerMonitoringTopic`, `sampleFrequencyMs`, `statsWindowSeconds` and `topicReconciliationFrequencyMin`. Each Kafka object supports `seedBrokers`, a string array, and the optional [`tls` and `sasl` objects](connection-security.md#configuration). Reject `sampleFrequencyMillis`, top-level `tls` and `sasl`, and all other unknown keys at every level, including inside the security objects. Do not implement alternate formats or aliases.
* Parse errors must explicitly say that one JSON configuration object is required. Include the safely quoted unknown field name or known field path and expected type when available. For syntax errors give a safe category and byte offset where available. Reject trailing input with a single-object diagnostic. Do not include raw input, offending values, arbitrary decoder text containing a value, or the decoded config. Keep field names and constraints in semantic errors and sanitize existing seed, topic, client option and duration errors before logging. Never print `config.String()` in the startup path, even in debug mode. Preserve `String()` as a library helper and [redact](connection-security.md#redaction) its security fields.
* Share the existing topic expression `^[a-zA-Z0-9._-]{1,249}$` and explicit exclusions `.` and `..` between source and destination. No trimming or normalization. Require `producerMonitoringTopic` in both modes. Validate the destination only with a non-nil consumer config. Preserve the ordinary behavior for an unused destination field.
* Pass the source name into the shared producer validator alongside its Kafka config. Check required producer config and seeds before the topic so the existing empty-object test still identifies `producerKafkaConfig`. Keep file shape decoding separate from semantic validation. `NewKMonFromConfig` keeps a deep snapshot of both Kafka objects and follows the [construction order](connection-security.md#construction-order): validate both sides, load secrets, then build the manager, all before any client. The manager also checks its own interval. `NewMonitorFromConfig` validates the same source before creating either data client, including standalone mirror use. Leave explicit injected-client constructors unchanged.
* Preserve local seed validation via `kgo.ValidateOpts` and `validKafkaSeed`, including bare hosts, Compose names, IP literals and optional valid ports without DNS or dialing. Preserve positive duration checks before multiplication and overflow rejection. Absent or zero values default to **100 ms**, **60 seconds** and **60 minutes** respectively. Invalid inputs return a nil constructed result plus a field-specific error. CLI startup fails nonzero without reconciliation, probes or a success log.

### Operator guidance

Add a no-monitor alert next to the [existing partition stall rule](../../../../README.md#alerting-on-stalled-consumption). For example, use `kmon_monitor_present == 0` with `for: 1m` to cover startup and prolonged repair. Alert separately on failed scrapes. Inspect `increase(kmon_reconciliation_failures_total[5m])` and the last successful timestamp, treating zero as “never”. Scheduled checks can be an hour apart. Continue the partition rule for stalls even when another partition keeps readiness green. Add the [producer-stall and slow-consumption queries](measurements.md#oldest-outstanding-probe), the [sampling-rate queries](measurements.md#sampling-coverage) and a Kafka security section covering supported combinations, permissions and both examples. Tune alert holds for scrape intervals, sampling and relay delay.

Use **only `/healthz` for restart decisions**. A Kafka outage should surface in readiness, freshness and reconciliation metrics while the same process retries. See [verification](verification.md#process-and-configuration) for the executable and blocked-request cases.
