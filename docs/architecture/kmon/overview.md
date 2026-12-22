# kmon architecture

kmon measures Kafka latency by producing probes to every partition of a dedicated topic and consuming them locally or through a mirror. `main.go` reads JSON through `pkg/config`, runs one `KMon` and serves the default Prometheus registry at `/metrics` on port 2112 by default.

The producer topic belongs exclusively to kmon. **Initial provisioning can delete an existing topic.** Once running, kmon detects changes to the log behind the name, adopts a compatible replacement in place and recreates a missing topic after confirmation. A mirror destination belongs to its operator. Only its consumer reconnects when the destination changes.

## Modules

The Go module `github.com/pliu/kmon` targets Go 1.23.8. Most of the monitor and manager code lives in `pkg/kmon`.

| Module | Scope |
| --- | --- |
| [Service and topic lifecycle](modules/service.md) | `main.go`, `pkg/config`, `pkg/kmon/kmon.go`, `topic_manager.go`, `internal/set`. Compare identities, serialize changes and publish monitors. |
| [Managed topic assignment](modules/topic-assignment.md) | Order broker IDs for each create request and preserve existing placement on adoption. |
| [Kafka clients](modules/kafka.md) | `pkg/clients/kafka.go`, `pkg/kmon/probe_policy.go` and admin requests. Own clients and preserve delivery limits. |
| [Monitor](modules/monitor.md) | `monitor.go` and `publisher.go`. Schedule probes, isolate partitions, resolve deadlines and stop safely. |
| [Monitor lifecycle](modules/monitor-lifecycle.md) | Coordinate withdrawal, startup, shutdown and ownership of Prometheus gauges across monitors. |
| [Fetch errors and recovery](modules/fetch-recovery.md) | Consumer polling, incident handling, early checks and independent mirror resubscription. |
| [Measurements](modules/measurements.md) | `measurements.go`, record handling, `metrics.go` and the internal statistics packages. Determine eligibility and export counters, freshness and latency. |
| [Kafka-free tests](modules/monitor-tests.md) | Deterministic coverage of polling, reconciliation, delivery and outages. |
| [Verification](modules/verification.md) | Check replica assignments, adoption, gauge expiry, freshness and monitor handoff. |
| [Integration harness](modules/integration-harness.md) | Tagged fixture ownership, observation, timing and cleanup. |
| [Kafka integration cases](modules/integration-tests.md) | The five original live cases, three independent recovery cases and the separate broker stall check. |

## Interactions

```mermaid
flowchart TD
    T[Startup or ticker] --> A[Producer topic manager]
    A -->|confirmed absence| R[Create with sorted broker IDs]
    A -->|compatible replacement| U[Adopt existing layout]
    R -->|confirmed visible| K[KMon]
    U --> K
    K -->|publish| M[Monitor]
    M --> P[Partition publishers]
    M --> F[Consumer loop]
    F -->|stale managed ID| A
    F -->|stale mirror ID| D[Renew destination consumer]
    P --> S[Delivery and measurement state]
    F -->|records| S
    F -->|fetch errors| C[Consume failures]
    M -->|startup| L[Active partitions]
    S -->|eligible consumption| H[Last successful consume time]
    S --> W[Independent latency windows]
    W -->|every second| G[Publish or remove quantile pairs]
```

The manager owns changes to the producer topic. Each installed monitor has one immutable UUID, one physical partition count and its own latency windows. The Kafka topic ID identifies a log. The UUID in a record key identifies the monitor that sent it. Prometheus labels identify the partition and, for latency gauges, the quantile.

The manager serializes changes and withdraws the old monitor once before repair or adoption. Installation creates fresh clients, publishers, a UUID and empty windows. Each monitor sends an initial batch, warms up for three seconds and then starts polling, sampling and refreshing quantiles. The default sampling interval is 100 ms and the statistics window is 60 seconds.

### Comparing partition history

For each managed create, kmon assigns one single-replica partition per broker in ascending numeric order of broker ID. With IDs 11, 2 and 7, partitions 0, 1 and 2 map to 2, 7 and 11. This makes the mapping repeatable on the same set of IDs. Earlier versions iterated a Go map and could produce a different order after a restart. Membership changes, external assignments and adopted replacements can also change placement. Check the Kafka assignment for the period of interest.

Mirror mode combines all measurements at `partition="0"`. A healthy source can mask another source's stall.

## Behavior

| Observation | Required result |
| --- | --- |
| Live Kafka fetch error | Add one consume failure for that occurrence. Process eligible records in the same result. Cancellation and closure contribute nothing. |
| Repeated `UNKNOWN_TOPIC_ID` | One warning per topic incident, a cancellable pause after error-only polls and one outstanding recovery operation. No permanent increase in polling or reconciliation frequency. |
| Established producer topic missing | Confirm disappearance and create with managed settings. Resume on a fresh monitor. |
| Different producer ID, compatible count and unchanged broker set | Adopt the observed log, including its contents and settings. Replace the monitor once. Further checks of the same state preserve the UUID. |
| Confirmed wrong size or broker membership change | Preserve managed topology correction, including four partitions back to three. |
| Destination alone replaced | Refresh the mirror subscription by name. Preserve source Kafka ID, producer, UUID and measurement index zero. |
| Ordinary stalled broker | Peers keep sampling on the original UUID. Delivery limits and eventual reuse of capacity still apply. |
| Empty latency window | Remove that family's p50 and p99 on the next refresh. Restore both on the next populated refresh. Keep a measured 0 ms visible. |
| Consumption stops | Keep the partition active and its last successful consume time unchanged. Acknowledgements can continue independently. |
| Monitor withdrawal or shutdown | Remove the outgoing monitor's gauges, including dropped partitions. Counters remain cumulative within the process. |

For **each** default-interval managed fault on the healthy reference cluster, require a new UUID and two positive, strictly growing observations of all four latency families at every partition **within 15 seconds of the first surfaced stale-ID error**. Start timing when the consumer sees that error. Include subsequent metadata propagation, repair, the real three-second warmup and both observations. Bound the wait for the first error separately. The broker stall check runs outside the healthy-cluster protocol.

The default reconciliation period is 60 minutes. The service integration test shortens it for scheduled recovery checks. The stale-ID cases use the default.

### Verification

See the [operator guide](../../../README.md#recognizing-a-stalled-partition), [test commands](../../../README.md#testing) and [verification cases](modules/verification.md). The live suite uses a dedicated cluster because it creates and deletes topics.

1. Use `GOTOOLCHAIN=go1.23.8` for Go and Make. The supplied host-default Go 1.26.5 with golangci-lint v1.64.8 failed lint before testing. Check changed work with `gofmt -l main.go internal pkg`, `go vet ./...`, `go vet -tags integration ./...`, `golangci-lint run --build-tags integration`, `make unit_tests`, `go test -race -count=1 ./...`, the [focused regressions](modules/monitor-tests.md) and `make build`. The unit target runs untagged lint and uncached coverage tests. Keep test access to real Kafka behind the integration tag.
2. Use an exclusively owned, ready three-broker `confluentinc/cp-kafka:7.8.0` cluster with elected controller, reachable advertised listeners and working create and delete operations. Record host, CPU, OS, architecture, tool versions, parallelism, listeners and readiness. The reference platform is darwin/arm64. Compose advertises `localhost:10000` through `localhost:10002`. Use `make start_kafka` and `make stop_kafka` only for a dedicated deployment owned by this run. Select other isolated seeds with `KMON_TEST_BROKERS`, for example `localhost:24000,localhost:24001,localhost:24002` when those are the advertised ports. Run `make all_tests` as an untimed workflow check.
3. Use a private temporary directory outside the checkout for `TMPDIR`. Build once with `go test -c -tags integration -cover -o "$TMPDIR/kmon.test" ./pkg/kmon`. Run `/usr/bin/time -p "$TMPDIR/kmon.test" -test.v -test.count=1 -test.parallel=5 -test.timeout=2m` **three times sequentially** on the same ready cluster. Include ordinary tests, setup, observations and cleanup. Exclude compilation, cluster startup, external listings and teardown. Record all three real times in order. The middle of the sorted values must be **at most 25 seconds** on comparable hardware. Keep slow and failed attempts. Diagnose a miss by phase and repeat the full protocol after changes.
4. Build once with `go test -c -race -tags integration -o "$TMPDIR/kmon-race.test" ./pkg/kmon`. Run `"$TMPDIR/kmon-race.test" -test.v -test.count=1 -test.parallel=5 -test.timeout=2m` **twice sequentially** as fresh processes. Finish the first run and its cleanup check before starting the second. Record both results separately from the timing median.
5. After every tagged run check all eight named cases and the other tests in verbose output, all nine distinct owned names against cleanup confirmations, and absence in a read-only topic listing on the same cluster. Keep logs, timings, exit status and listings outside the checkout. Any skip, filtering, race, panic, hang, timeout, failed assertion, cleanup failure, leftover test topic or nonzero exit invalidates the run. Run the separate single-broker stall exercise with exclusive cluster access outside the healthy runs.
