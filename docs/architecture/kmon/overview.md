# Resuming Kafka latency measurement after topic changes

A Kafka name can refer to a different log while its partition count stays the same. kmon must detect that change, bind a fresh monitor to the replacement and leave its records intact. When the managed topic stays absent, kmon recreates it. A mirror destination belongs to its operator and only its consumer needs to reconnect.

## Modules

Keep the Go module `github.com/pliu/kmon`, package layout, exported entry points, build targets and pinned dependencies. The module boundaries below are responsibilities within that layout. Private interfaces can stay in `pkg/kmon`.

| Module | Scope |
| --- | --- |
| [Service and topic lifecycle](modules/service.md) | `main.go`, `pkg/config`, `pkg/kmon/kmon.go`, `topic_manager.go`, `internal/set`. Compare identities, serialize changes and publish monitors. |
| [Kafka clients](modules/kafka.md) | `pkg/clients/kafka.go`, `pkg/kmon/probe_policy.go` and admin requests. Own clients and preserve delivery limits. |
| [Monitor](modules/monitor.md) | `monitor.go` and `publisher.go`. Schedule probes, isolate partitions, resolve deadlines and stop safely. |
| [Fetch errors and recovery](modules/fetch-recovery.md) | Consumer polling, incident handling, early checks and independent mirror resubscription. |
| [Measurements](modules/measurements.md) | `measurements.go`, record handling, `metrics.go` and the internal statistics packages. Decide eligibility and export rates and latency. |
| [Kafka-free tests](modules/monitor-tests.md) | Deterministic coverage of polling, reconciliation, delivery and outages. |
| [Integration harness](modules/integration-harness.md) | Tagged fixture ownership, observation, timing and cleanup. |
| [Kafka integration cases](modules/integration-tests.md) | The five original live cases, three independent recovery cases and the separate broker stall check. |

## Interactions

```mermaid
flowchart TD
    T[Startup or ticker] --> A[Producer topic manager]
    A -->|confirmed change| K[KMon]
    K -->|publish| M[Monitor]
    M --> P[Partition publishers]
    M --> F[Consumer loop]
    F -->|stale managed ID| A
    F -->|stale mirror ID| D[Renew destination consumer]
    P --> S[Delivery and measurement state]
    F -->|records| S
    F -->|fetch errors| C[Consume failures]
```

The manager owns changes to the producer topic. Each installed monitor has one immutable UUID, one physical partition count and its own latency windows. The Kafka topic ID identifies a log. The UUID in a record key identifies the monitor that sent it. Neither is a Prometheus label.

In the two reported replacements, roughly 685 produces coincided with 43,000 to 46,000 reported consumes per partition. The old error path credited each failed fetch as a consume. The next scheduled count and broker check could also miss the new log. Correct the counter at the poll boundary and compare topic IDs even without a fetch error. Protect both paths against repeated events.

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

For **each** default-interval managed fault on the healthy reference cluster, require a new UUID and two positive, strictly growing observations of all four latency families at every partition **within 15 seconds of the first surfaced stale-ID error**. Start timing when the consumer sees that error. Include subsequent metadata propagation, repair, the real three-second warmup and both observations. Bound the wait for the first error separately. The broker stall check runs outside the healthy-cluster protocol.

Keep the JSON configuration, command line, wire format, sampling and statistics policy, metric names, HTTP lifecycle and default 60-minute reconciliation period. The only shortened manager interval belongs to the original service test. No new production flags, health probes, perpetual metadata poller or external replication service are required.

### Implementation verification and README

Update the README with the [operator guidance](modules/measurements.md) and the expanded [test procedure](modules/integration-tests.md). Keep the Kafka-free commands, outage explanation, isolated cluster warning, Compose lifecycle and broker override. Replace fixed references to five topics with the complete case and ownership list. Include the recovery clock, identity and sentinel checks, sequential runs and cleanup verification.

1. Use `GOTOOLCHAIN=go1.23.8` for Go and Make. The supplied host-default Go 1.26.5 with golangci-lint v1.64.8 failed lint before testing. Check changed work with `gofmt -l main.go internal pkg`, `go vet ./...`, `go vet -tags integration ./...`, `golangci-lint run --build-tags integration`, `make unit_tests`, `go test -race -count=1 ./...`, the [focused regressions](modules/monitor-tests.md) and `make build`. The unit target runs untagged lint and uncached coverage tests. Keep test access to real Kafka behind the integration tag.
2. Use an exclusively owned, ready three-broker `confluentinc/cp-kafka:7.8.0` cluster with elected controller, reachable advertised listeners and working create and delete operations. Record host, CPU, OS, architecture, tool versions, parallelism, listeners and readiness. The reference platform is darwin/arm64. Compose advertises `localhost:10000` through `localhost:10002`. Use `make start_kafka` and `make stop_kafka` only for a dedicated deployment owned by this run. Select other isolated seeds with `KMON_TEST_BROKERS`, for example `localhost:24000,localhost:24001,localhost:24002` when those are the advertised ports. Run `make all_tests` as an untimed workflow check.
3. Use a private temporary directory outside the checkout for `TMPDIR`. Build once with `go test -c -tags integration -cover -o "$TMPDIR/kmon.test" ./pkg/kmon`. Run `/usr/bin/time -p "$TMPDIR/kmon.test" -test.v -test.count=1 -test.parallel=5 -test.timeout=2m` **three times sequentially** on the same ready cluster. Include ordinary tests, setup, observations and cleanup. Exclude compilation, cluster startup, external listings and teardown. Record all three real times in order. The middle of the sorted values must be **at most 25 seconds** on comparable hardware. Keep slow and failed attempts. Diagnose a miss by phase and repeat the full protocol after changes.
4. Build once with `go test -c -race -tags integration -o "$TMPDIR/kmon-race.test" ./pkg/kmon`. Run `"$TMPDIR/kmon-race.test" -test.v -test.count=1 -test.parallel=5 -test.timeout=2m` **twice sequentially** as fresh processes. Finish the first run and its cleanup check before starting the second. Record both results separately from the timing median.
5. After every tagged run check all eight named cases and the other tests in verbose output, all nine distinct owned names against cleanup confirmations, and absence in a read-only topic listing on the same cluster. Keep logs, timings, exit status and listings outside the checkout. Any skip, filtering, race, panic, hang, timeout, failed assertion, cleanup failure, leftover test topic or nonzero exit invalidates the run. Run the separate single-broker stall exercise with exclusive cluster access outside the healthy runs.

The supplied 15.94-second median describes the earlier five-case binary. Its two reported race processes overlapped. Neither provides acceptance results for the expanded implementation.
