# kmon architecture

kmon measures Kafka latency by sending probes to every physical partition of a dedicated topic and consuming them locally or through a mirror. One process runs one `KMon` and serves Prometheus and health checks on the same listener, by default port 2112.

Reserve the producer topic exclusively for kmon. **A confirmed incompatible topic can still be deleted.** Reuse compatible topics on both healthy and degraded starts. This supersedes first-pass deletion of a correct log. A restart preserves that log and its records, starts a fresh monitor UUID and warms up new windows. An operator owns the mirror destination and the copy mechanism. kmon renews only the destination subscription when that log changes.

## Modules

The Go module `github.com/pliu/kmon` targets Go 1.23.8. Most of the monitor and manager code lives in `pkg/kmon`.

| Module | Scope |
| --- | --- |
| [Service and topic lifecycle](modules/service.md) | `pkg/kmon/kmon.go`, `topic_manager.go`, `topic_reconciliation.go`, `topic_identity.go` and `internal/set`. Confirm state and serialize changes. |
| [Process, configuration and health](modules/process.md) | `main.go`, `pkg/config`, `pkg/kmon/config.go` and local health state. Validate, supervise HTTP and report readiness. |
| [Managed topic assignment](modules/topic-assignment.md) | Define reuse, ordered creation and the link from measured partitions to assigned brokers. |
| [Kafka clients](modules/kafka.md) | `pkg/clients/kafka.go`, `pkg/kmon/probe_policy.go`, `topic_metadata.go` and admin requests. Own clients and preserve delivery limits. |
| [Monitor](modules/monitor.md) | `monitor.go` and `publisher.go`. Schedule probes, isolate partitions, resolve deadlines and stop safely. |
| [Monitor lifecycle](modules/monitor-lifecycle.md) | Coordinate withdrawal, startup, shutdown and ownership of Prometheus gauges across monitors. |
| [Fetch errors and recovery](modules/fetch-recovery.md) | Consumer polling, incident handling, early checks and independent mirror resubscription. |
| [Measurements](modules/measurements.md) | `measurements.go`, record handling, `metrics.go` and the internal statistics packages. Determine eligibility and export counters, freshness and latency. |
| [Kafka-free tests](modules/monitor-tests.md) | Deterministic coverage of polling, reconciliation, delivery and outages. |
| [Verification](modules/verification.md) | Check process behavior, configuration, reconciliation, placement, gauge expiry, freshness and handoff. |
| [Integration harness](modules/integration-harness.md) | Tagged fixture ownership, observation, timing and cleanup. |
| [Kafka integration cases](modules/integration-tests.md) | Eight healthy-cluster cases and isolated checks for restarts and broker outages. |

## Interactions

```mermaid
flowchart TD
    C[Read JSON] --> L[Bind TCP listener]
    L --> H[HTTP server]
    L --> K[KMon]
    H -->|unexpected error| X[Cancel root and fail]
    K --> T[TopicManager]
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

### Comparing partition history

For each managed create, kmon assigns one single-replica partition per broker in ascending numeric order of broker ID. With IDs 11, 2 and 7, partitions 0, 1 and 2 map to 2, 7 and 11. This makes the mapping repeatable on the same set of IDs. Earlier versions iterated a Go map and could produce a different order after a restart. Membership changes, external assignments and adopted replacements can also change placement. Use the [last confirmed placement](modules/measurements.md#broker-attribution) for the period of interest. It can lag Kafka until the next full check.

Mirror mode combines all measurements at `partition="0"`. A healthy source can mask another source's stall.

## Behavior

### Batch in implementation order

These are changes to the checked-out service. The rest of this design retains the existing contracts unless a change is specified.

| Item | Current behavior | Deliverable |
| --- | --- | --- |
| 1 | Both managed metadata paths reject leader loss. With no baseline the manager assumes membership changed. | [Reuse a compatible topic](modules/service.md#startup-and-degraded-operation) on either kind of start. Confirm all physical assignments, retain offline targets and fence destructive work. Include the [isolated restart exercise](modules/integration-tests.md#healthy-and-degraded-restarts). |
| 2 | Kafka starts before the bind and HTTP errors are only logged. | Bind first, propagate serve failure and preserve the five-second graceful shutdown. Exercise the executable. |
| 3 | Partition gauges begin at monitor startup. There are no kmon process metrics or health routes. | Use the supervised listener from item 2. Export three process series and serve local health and freshness decisions, even during blocked requests. |
| 4 | JSON silently ignores unknown fields. Only the destination has a topic syntax check. | Enforce [one JSON object and both topic rules](modules/process.md#configuration-contract). Keep the existing paths, seed checks and duration defaults. |
| 5 | One total combines local skips, expirations and callback errors. Tests infer the split. | Export [three causes](modules/measurements.md#produce-failure-causes) at the existing decision points and verify their totals directly. |
| 6 | Metadata assignments are discarded after reconciliation. | Use item 1's validated layout for a separate partition-to-broker gauge, including on same-ID checks. Retire obsolete labels. |

The order describes implementation. At runtime configuration precedes Kafka work. Items 2, 4 and 5 can be implemented against existing interfaces. Item 3 builds on item 2's server lifecycle and item 6 needs item 1's confirmed layout including unavailable partitions. Include README updates and focused verification with each item.

**Scope.** The reuse prerequisite belongs to item 1. This checkout has no kmon Deployment. Leave deployments, overlap coordination, cluster permissions, missing-topic sizing, security transports, latency units and timing flags outside this batch. Operators must allow the [startup settings read](modules/kafka.md#startup-configuration-read). Keep one owner per managed name. Compatible restart reuse does not serialize competing administrators.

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
| Consumption stops | Keep the partition active and its last successful consume time unchanged. Acknowledgements can continue independently. |
| Monitor withdrawal or shutdown | Remove the outgoing monitor's gauges, including dropped partitions. Counters remain cumulative within the process. |

For **each** default-interval managed fault on the healthy reference cluster, require a new UUID and two positive, strictly growing observations of all four latency families at every partition **within 15 seconds of the first surfaced stale-ID error**. Start timing when the consumer sees that error. Include subsequent metadata propagation, repair, the real three-second warmup and both observations. Bound the wait for the first error separately. The restart and running-stall exercises have separate clocks and run outside the healthy-cluster protocol.

The default reconciliation period is 60 minutes. The service integration test shortens it for scheduled recovery checks. The stale-ID cases use the default.

### Verification

See the [operator guide](../../../README.md#recognizing-a-stalled-partition), [test commands](../../../README.md#testing) and [verification cases](modules/verification.md). The live suite uses a dedicated cluster because it creates and deletes topics.

1. Use `GOTOOLCHAIN=go1.23.8` for Go and Make. The supplied host-default Go 1.26.5 with golangci-lint v1.64.8 failed lint before testing. Check changed work with `gofmt -l main.go main_test.go internal pkg`, `go vet ./...`, `go vet -tags integration ./...`, `golangci-lint run --build-tags integration`, `make unit_tests`, `go test -race -count=1 ./...`, the [focused regressions](modules/monitor-tests.md) and `make build`. The unit target runs untagged lint and uncached coverage tests. Keep test access to real Kafka behind the integration tag.
2. Use an exclusively owned, ready three-broker `confluentinc/cp-kafka:7.8.0` cluster with elected controller, reachable advertised listeners and working create and delete operations. Record host, CPU, OS, architecture, tool versions, parallelism, listeners and readiness. The reference platform is darwin/arm64. Compose advertises `localhost:10000` through `localhost:10002`. Use `make start_kafka` and `make stop_kafka` only for a dedicated deployment owned by this run. Select other isolated seeds with `KMON_TEST_BROKERS`, for example `localhost:24000,localhost:24001,localhost:24002` when those are the advertised ports. Run `make all_tests` as an untimed workflow check.
3. Use a private temporary directory outside the checkout for `TMPDIR`. Build once with `go test -c -tags integration -cover -o "$TMPDIR/kmon.test" ./pkg/kmon`. Run `/usr/bin/time -p "$TMPDIR/kmon.test" -test.v -test.count=1 -test.parallel=5 -test.timeout=2m` **three times sequentially** on the same ready cluster. Include ordinary tests, setup, observations and cleanup. Exclude compilation, cluster startup, external listings and teardown. Record all three real times in order. The middle of the sorted values must be **at most 25 seconds** on comparable hardware. Keep slow and failed attempts. Diagnose a miss by phase and repeat the full protocol after changes.
4. Build once with `go test -c -race -tags integration -o "$TMPDIR/kmon-race.test" ./pkg/kmon`. Run `"$TMPDIR/kmon-race.test" -test.v -test.count=1 -test.parallel=5 -test.timeout=2m` **twice sequentially** as fresh processes. Finish the first run and its cleanup check before starting the second. Record both results separately from the timing median.
5. After every full healthy-suite run check all eight named cases and the other tests in verbose output, all nine distinct owned names against cleanup confirmations, and absence in a read-only topic listing on the same cluster. Keep logs, timings, exit status and listings outside the checkout. Any skip, filtering, race, panic, hang, timeout, failed assertion, cleanup failure, leftover test topic or nonzero exit invalidates the run. Run the [restart](modules/integration-tests.md#healthy-and-degraded-restarts) and [single-broker stall](modules/integration-tests.md#single-broker-stall-outside-parallel-runs) exercises separately with exclusive access. These are implementation acceptance steps. The supplied single uninstrumented tagged run establishes neither the timing median nor tagged race results.
