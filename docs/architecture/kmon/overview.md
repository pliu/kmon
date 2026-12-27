# kmon architecture

kmon measures Kafka latency by sending probes to every physical partition of a dedicated topic and consuming them locally or through a mirror. One process runs one `KMon` and serves Prometheus and health checks on the same listener, by default port 2112.

Reserve the producer topic exclusively for kmon. **A confirmed incompatible topic can still be deleted.** Reuse compatible topics on both healthy and degraded starts. This supersedes first-pass deletion of a correct log. A restart preserves that log and its records, starts a fresh monitor UUID and warms up new windows. An operator owns the mirror destination and the copy mechanism. kmon renews only the destination subscription when that log changes.

## Modules

The Go module `github.com/pliu/kmon` targets Go 1.23.8. Most of the monitor and manager code lives in `pkg/kmon`.

| Module | Scope |
| --- | --- |
| [Service and topic lifecycle](modules/service.md) | `pkg/kmon/kmon.go`, `topic_manager.go`, `topic_reconciliation.go`, `topic_identity.go` and `pkg/set`. Confirm state and serialize changes. |
| [Process, configuration and health](modules/process.md) | `main.go`, `pkg/config`, `pkg/kmon/config.go` and local health state. Validate, supervise HTTP and report readiness. |
| [Managed topic assignment](modules/topic-assignment.md) | Define reuse, ordered creation and the link from measured partitions to assigned brokers. |
| [Connection security](modules/connection-security.md) | `pkg/config/security.go` and `pkg/clients/security.go`. Validate, load and apply TLS and SASL settings without exposing secrets. |
| [Kafka clients](modules/kafka.md) | `pkg/clients/kafka.go`, `pkg/kmon/probe_policy.go`, `topic_metadata.go` and admin requests. Own clients and preserve delivery limits. |
| [Monitor](modules/monitor.md) | `monitor.go`, `publisher.go` and `sampling.go`. Schedule probes, account for missed batches, isolate partitions, resolve deadlines and stop safely. |
| [Monitor lifecycle](modules/monitor-lifecycle.md) | Coordinate withdrawal, startup, shutdown and ownership of Prometheus gauges across monitors. |
| [Fetch errors and recovery](modules/fetch-recovery.md) | Consumer polling, incident handling, early checks and independent mirror resubscription. |
| [Measurements](modules/measurements.md) | `measurements.go`, record handling, `metrics.go`, `pkg/stats`, `pkg/ring` and `pkg/sorted_list`. Determine eligibility and export counters, freshness, latency, outstanding age and sampling coverage. |
| [Kafka-free tests](modules/monitor-tests.md) | Deterministic coverage of polling, reconciliation, delivery and outages. |
| [Verification](modules/verification.md) | Check process behavior, configuration, reconciliation, placement, gauge expiry, freshness and handoff. |
| [Integration harness](modules/integration-harness.md) | Tagged fixture ownership, observation, timing and cleanup. |
| [Kafka integration cases](modules/integration-tests.md) | Eight healthy-cluster cases and isolated checks for restarts, broker outages and a secured broker. |

## Interactions

```mermaid
flowchart TD
    C[Read JSON] --> L[Bind TCP listener]
    L --> H[HTTP server]
    L --> K[KMon]
    H -->|unexpected error| X[Cancel root and fail]
    K -->|load security once| T[TopicManager]
    T -->|confirm or repair| A[Producer cluster]
    T -->|install or keep| M[Monitor]
    M --> P[Partition publishers and consumer]
    P -->|stale source ID| T
    P -->|stale mirror ID| R[Renew consumer]
    H -->|local reads| S[Health and metrics]
    T --> S
    M --> S
```

The manager owns changes to the producer topic. Each installed monitor has one immutable UUID, one physical partition count and its own latency windows. The Kafka topic ID identifies a log. The UUID in a record key identifies the monitor that sent it. The existing counter and freshness labels identify the partition. Latency gauges also identify the quantile. New information and failure series have their own labels.

The manager serializes changes and withdraws an installed monitor once before repair or replacement. Reusing a compatible topic at startup requires no withdrawal. Installation creates fresh clients, publishers, a UUID and empty windows. Each monitor sends an initial batch, warms up for three seconds and then starts polling, sampling and refreshing quantiles. The default sampling interval is 100 ms and the statistics window is 60 seconds.

The outstanding-probe age starts refreshing with the first batch. The sampling schedule starts after warmup.

### Comparing partition history

For each managed create, kmon assigns one single-replica partition per broker in ascending numeric order of broker ID. With IDs 11, 2 and 7, partitions 0, 1 and 2 map to 2, 7 and 11. This makes the mapping repeatable on the same set of IDs. Earlier versions iterated a Go map and could produce a different order after a restart. Membership changes, external assignments and adopted replacements can also change placement. Use the [last confirmed placement](modules/measurements.md#broker-attribution) for the period of interest. It can lag Kafka until the next full check.

Mirror mode combines all measurements at `partition="0"`. A healthy source can mask another source's stall.

## Behavior

### Batch in implementation order

Three improvements to commit `c74265c`. Implement them in this order. Everything else in these documents describes behavior that already exists and must be preserved. Where a section outside these items says to add or extend something, the code at that commit already does it.

| Item | Current behavior | Deliverable |
| --- | --- | --- |
| 1 | Nothing shows a probe that is still waiting. During an 11.58 s broker pause both p99 gauges stayed near 5 ms, and the first expirations appeared only after about five seconds. | Export the [oldest outstanding probe age](modules/measurements.md#oldest-outstanding-probe) per partition from the [existing reservations](modules/monitor.md#oldest-outstanding-probe). |
| 2 | `Monitor.Start` publishes on each delivered tick and never notices skipped ones. | Track the [sampling schedule](modules/monitor.md#sampling-schedule). Export the [configured period, delivered batches and missed batches](modules/measurements.md#sampling-coverage). |
| 3 | `KafkaConfig` accepts only `seedBrokers`, and no transport options reach franz-go. | Add independent [TLS and SASL settings](modules/connection-security.md) for each Kafka object, loaded from files or environment variables. |

No item depends on another. Items 1 and 2 both edit `Monitor.Start`, `monitorClock` and `metrics.go`, so do them one after the other. Update the README and run the [focused checks](modules/verification.md) with each item.

**Before the first product edit**, add the [throughput driver](modules/monitor-tests.md#sampling-throughput) and build it against the unchanged code. Items 1 and 2 need that binary as their baseline.

### Decisions and assumptions

| Topic | Decision |
| --- | --- |
| Age sampling | Refresh once a second from startup, including warmup, so a hang in the first batch is visible. |
| Delivered-batch counter | Export it next to the requested period and missed count. The existing counters cannot give an achieved rate in mirror mode, where all partitions share one label, or while probes are still outstanding. |
| Secrets | References only. Inline passwords and keys are rejected. |
| Rotation | Secrets are read once at startup. Rotation needs a restart. |
| `PLAIN` without TLS | Allowed, because Kafka supports it, with one startup warning. |
| Test dependency | Add `github.com/twmb/franz-go/pkg/kfake` at `v0.0.0-20250624205640-5216ac6dcf59`, imported only by tests. Earlier revisions fail against franz-go v1.19.5 and later ones need a newer Go. Planning confirmed that this revision serves TLS with SCRAM and that the current binary becomes ready against it. |

**Out of scope.** Fractional latency units, histograms, mirror loss detection, live credential reload, a destination health signal, faster broker discovery and deployment manifests. Operators still need to allow the [startup settings read](modules/kafka.md#startup-configuration-read) and keep one owner per managed name.

### Operating contract

| Observation | Required result |
| --- | --- |
| Compatible pre-existing producer topic | Install against its actual ID and full count, with zero administrative writes. With one broker offline require two successive increases of all four sample counts on both healthy partitions within 15 seconds of launch. |
| Offline sole replica at launch | Keep the physical index active with zero last consumption, rising produce failures and no samples. Require growth everywhere within 30 seconds of restoration on the same ID and monitor UUID. |
| No monitor or all consumption stale | Keep `/metrics` and `/healthz` available during Kafka outages. Return 503 on `/ready`. One fresh eligible partition restores 200. |
| Live Kafka fetch error | Add one consume failure for that occurrence. Process eligible records in the same result. Cancellation and closure contribute nothing. |
| Repeated `UNKNOWN_TOPIC_ID` | One warning per topic incident, a cancellable pause after error-only polls and one outstanding recovery operation. No permanent increase in polling or reconciliation frequency. |
| Established producer topic missing | Confirm disappearance and create with managed settings. Resume on a fresh monitor. |
| Different producer ID, compatible count and unchanged broker set | Adopt the observed log, including its contents and settings. Replace the monitor once. Further checks of the same state preserve the UUID. |
| Confirmed wrong size or broker membership change | Preserve safe managed topology correction, including four partitions back to three. Defer destructive changes during degradation. |
| Destination alone replaced | Refresh the mirror subscription by name. Preserve source Kafka ID, producer, UUID and measurement index zero. |
| Ordinary stalled broker | Peers keep sampling on the original UUID. Delivery limits and eventual reuse of capacity still apply. |
| Empty latency window | Remove that family's p50 and p99 on the next refresh. Restore both on the next populated refresh. Keep a measured 0 ms visible. |
| Producer callback withheld | Report the oldest reservation's age, measured from admission, even after expiry. Exceed 1 s within 3 s and 10 s within 12 s while healthy peers stay below 1 s. Return near zero within two refreshes of capacity draining. |
| Local sampler falls behind | Count each missed batch interval once, without replaying it and without a produce failure. |
| Rejected credentials or CA | Never become ready. Keep `/metrics` and `/healthz` available and keep secrets out of every log. |
| Consumption stops | Keep the partition active and its last successful consume time unchanged. Acknowledgements can continue independently. |
| Monitor withdrawal or shutdown | Remove the outgoing monitor's gauges, including dropped partitions. Counters remain cumulative within the process. |

For **each** default-interval managed fault on the healthy reference cluster, require a new UUID and two positive, strictly growing observations of all four latency families at every partition **within 15 seconds of the first surfaced stale-ID error**. Start timing when the consumer sees that error. Include subsequent metadata propagation, repair, the real three-second warmup and both observations. Bound the wait for the first error separately. The restart and running-stall exercises have separate clocks and run outside the healthy-cluster protocol.

The default reconciliation period is 60 minutes. The service integration test shortens it for scheduled recovery checks. The stale-ID cases use the default.

### Verification

See the [operator guide](../../../README.md#recognizing-a-stalled-partition), [test commands](../../../README.md#testing) and [verification cases](modules/verification.md). The live suite uses a dedicated cluster because it creates and deletes topics.

1. Use `GOTOOLCHAIN=go1.23.8` for Go and Make. The supplied host-default Go 1.26.5 with golangci-lint v1.64.8 failed lint before testing. Check changed work with `gofmt -l main.go main_test.go pkg`, `go vet ./...`, `go vet -tags integration ./...`, `golangci-lint run --build-tags integration`, `make unit_tests`, `go test -race -count=1 ./...`, the [focused regressions](modules/monitor-tests.md) and `make build`. The unit target runs untagged lint and uncached coverage tests. Keep test access to real Kafka behind the integration tag.
2. Use an exclusively owned, ready three-broker `confluentinc/cp-kafka:7.8.0` cluster with elected controller, reachable advertised listeners and working create and delete operations. Record host, CPU, OS, architecture, tool versions, parallelism, listeners and readiness. The reference platform is darwin/arm64. Compose advertises `localhost:10000` through `localhost:10002`. Use `make start_kafka` and `make stop_kafka` only for a dedicated deployment owned by this run. Select other isolated seeds with `KMON_TEST_BROKERS`, for example `localhost:24000,localhost:24001,localhost:24002` when those are the advertised ports. Run `make all_tests` as an untimed workflow check.
3. Use a private temporary directory outside the checkout for `TMPDIR`. Build once with `go test -c -tags integration -cover -o "$TMPDIR/kmon.test" ./pkg/kmon`. Run `/usr/bin/time -p "$TMPDIR/kmon.test" -test.v -test.count=1 -test.parallel=5 -test.timeout=2m` **three times sequentially** on the same ready cluster. Include ordinary tests, setup, observations and cleanup. Exclude compilation, cluster startup, external listings and teardown. Record all three real times in order. The middle of the sorted values must be **at most 25 seconds** on comparable hardware. Keep slow and failed attempts. Diagnose a miss by phase and repeat the full protocol after changes.
4. Build once with `go test -c -race -tags integration -o "$TMPDIR/kmon-race.test" ./pkg/kmon`. Run `"$TMPDIR/kmon-race.test" -test.v -test.count=1 -test.parallel=5 -test.timeout=2m` **twice sequentially** as fresh processes. Finish the first run and its cleanup check before starting the second. Record both results separately from the timing median.
5. Build the [throughput driver](modules/monitor-tests.md#sampling-throughput) from the finished code. Compare it with the baseline binary on an idle host and require a median ratio of at least 0.98. Run it alone, because parallel work would compete for CPU.
6. After every full healthy-suite run check all eight named cases and the other tests in verbose output, all nine distinct owned names against cleanup confirmations, and absence in a read-only topic listing on the same cluster. Keep logs, timings, exit status and listings outside the checkout. Any skip, filtering, race, panic, hang, timeout, failed assertion, cleanup failure, leftover test topic or nonzero exit invalidates the run. Run the [restart](modules/integration-tests.md#healthy-and-degraded-restarts) and [single-broker stall](modules/integration-tests.md#single-broker-stall-outside-parallel-runs) exercises separately with exclusive access, and the [secured broker](modules/integration-tests.md#secured-broker-outside-parallel-runs) exercise on its own deployment. These are implementation acceptance steps. The supplied single uninstrumented tagged run establishes neither the timing median nor tagged race results.
