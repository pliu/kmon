# Fast, isolated Kafka integration tests for kmon

The full `pkg/kmon` binary built with the `integration` tag must exercise all five Kafka cases and the ordinary tests. On a ready, isolated three-broker cp-kafka 7.8.0 cluster, the target is **a median of at most 25 seconds across three uncached runs** with Go 1.23.8 on comparable hardware. Two more full runs under the race detector must pass without races, hangs or skips.

## Modules

Keep the Go module `github.com/pliu/kmon`, package layout, public interfaces and pinned dependencies. These documents describe the resulting system, including the existing protection against stalled partitions.

| Module | Location and responsibility |
| --- | --- |
| [Service and topic lifecycle](modules/service.md) | `main.go`, `pkg/config`, `pkg/kmon/kmon.go`, `topic_manager.go`, `internal/set`. Reconcile topics, publish replacements safely and make shutdown observable. |
| [Kafka clients](modules/kafka.md) | `pkg/clients/kafka.go` and `pkg/kmon/probe_policy.go`. Keep client ownership, buffer limits and delivery options. |
| [Monitor](modules/monitor.md) | `pkg/kmon/monitor.go` and `publisher.go`. Keep the real warmup, independent partition workers, deadlines and shutdown. |
| [Measurements](modules/measurements.md) | `pkg/kmon/measurements.go`, `monitor.go`, `metrics.go` and `internal` statistics packages. Correlate results, filter late copies and expose latency. |
| [Monitor tests](modules/monitor-tests.md) | Kafka-free tests in `pkg/kmon`. Preserve deterministic outage, recovery, delivery and cancellation coverage. |
| [Integration harness](modules/integration-harness.md) | Shared tagged test helpers in `pkg/kmon`. Own each case's cluster access, topic, bounded observations and cleanup. |
| [Kafka integration cases](modules/integration-tests.md) | The three existing `*_integration_test.go` case files. Verify automatic recovery, both monitor modes and both direct reconciliations. |

## Interactions

The tagged cases run as parallel top-level Go tests. Each creates its own clients and unique topic on the selected cluster. The harness observes Kafka through an independent admin client. For sample checks it reads the specific monitor's statistics. Process-wide metrics have overlapping partition labels across tests and monitor lifetimes.

```mermaid
flowchart TD
    T[One parallel case] --> A[Case admin]
    T --> K[KMon or direct manager]
    K -->|reconcile| Q[Owned Kafka topic]
    K -->|KMon publishes| M[Monitor]
    T -->|standalone cases| M
    A -->|observe or change| Q
    M <-->|produce and fetch| Q
    M --> S[Local statistics]
    S -->|readiness| T
```

The service case exercises three reconciliations that create a topic. Each spends about two seconds in the existing metadata checks even with immediate broker responses. Startup and final sampling each include three seconds of warmup. Together these waits account for about twelve seconds before ticker alignment, Kafka requests, sample arrival, unit work and cleanup. The other four cases can progress during those waits.

A successful deletion can be followed immediately by recreation. The test identifies the replacement using the topic ID and monitor UUID, without requiring the observer to catch the missing topic. The later fault deliberately deletes and recreates the topic **with four partitions**, verifies it in Kafka, then lets the running manager correct it.

## Behavior

### What changes

The five individual baseline times sum to 91.3 seconds, including 72 seconds of fixed test sleeps. The reported parallel polling experiment took 17.51 and 17.37 seconds for the full binary. It changed the fault setup and retained the unsafe monitor read implicated in four race reports. None of those observations qualifies as an acceptance run.

Replace fixed test delays, redundant setup deletions, shared topic names and unchecked admin results with the [harness contracts](modules/integration-harness.md). Before startup, only `TestKMonIntegration` sets its manager's interval to **three seconds**. Preserve the three-second `Monitor.Start` warmup on every start, the production reconciliation interval, consistency checks and live retry delay. Synchronize monitor publication, serialize changes to the managed topic during fault setup and let cancellation interrupt manager waits. Keep asynchronous replacement and the existing HTTP shutdown sequence.

Between reconciliations each physical partition still has its own pending limit. On three partitions each may hold 64 probes. A full partition rejects immediately. The five-second delivery budget starts at admission. Failed probes cannot add successful latency samples. Healthy partitions continue sampling and the stalled partition can recover under the same UUID. Keep the wire format, mirror behavior, configuration, CLI, metric names, labels, fetch-error accounting, percentile calculations and build targets.

### How to measure acceptance

Document this procedure in the README testing section along with the broker override, default, destructive topic operations, isolation requirement and cleanup. Retain its existing outage guidance, Kafka-free commands and Compose instructions. Use the following environment for the implementation checks.

1. Set `GOTOOLCHAIN=go1.23.8` for Go and Make commands. Use an exclusively owned, ready three-broker `confluentinc/cp-kafka:7.8.0` cluster with reachable advertised listeners and working topic creation and deletion. Record host, architecture, parallelism, Go version and cluster setup. The reference platform is darwin/arm64. Compose exposes `localhost:10000` through `localhost:10002`. Use `make start_kafka` and `make stop_kafka` only for a cluster owned by the run.
2. Set `KMON_TEST_BROKERS` in the invoking environment, for example `localhost:24000,localhost:24001,localhost:24002` for an isolated cluster advertising those ports. Confirm broker readiness before timing. Do not use a shared cluster. Keep the cluster up across runs.
3. Compile once outside the checkout with `go test -c -tags integration -cover -o "$TMPDIR/kmon.test" ./pkg/kmon` using a private temporary directory for `TMPDIR`. Run `/usr/bin/time -p "$TMPDIR/kmon.test" -test.v -test.count=1 -test.parallel=5 -test.timeout=2m` **three times sequentially**, each as a fresh process. Use the same flags and machine for all three. No test filter, short mode, result cache, source edits or separately timed subsets. Include all test setup, polling, unit work and cleanup in each real elapsed time. Exclude compilation and cluster startup.
4. Record all three wall times and the middle value after sorting. All three runs must pass, show the five named cases and the ordinary tests, and leave no test topics. A failed or skipped case invalidates the run. Do not discard slow successes or substitute a sum of test durations. If the median exceeds 25 seconds, report it as unmet, use phase diagnostics to locate the delay and repeat the full protocol after changes.
5. Build `go test -c -race -tags integration -o "$TMPDIR/kmon-race.test" ./pkg/kmon`. Run `"$TMPDIR/kmon-race.test" -test.v -test.count=1 -test.parallel=5 -test.timeout=2m` **twice** in separate processes with the same cluster and complete case set. Record both outcomes. Any race report, suppressed race, panic, skip, timeout, failed cleanup or nonzero exit fails verification. Race durations are separate from the median.

### Regression checks

For changed code check `gofmt -l main.go internal pkg`, `go vet ./...`, `go vet -tags integration ./...`, `go test -count=1 -cover ./...` and `go test -race -count=1 ./...`. Keep [focused concurrency coverage](modules/monitor-tests.md). Check `golangci-lint run --build-tags integration` explicitly. The supplied baseline reported 12 tagged `errcheck` findings. Resolve the ignored results in the integration paths without suppressing checks.

`make unit_tests` and `make build` include formatting and untagged lint. `make all_tests` adds the integration tag to the test command and must inherit the isolated broker setting. The supplied default Go 1.26.5 and golangci-lint v1.64.8 combination failed before tests ran. Use the module toolchain above. Make target timings include other work and do not measure the binary target. The timings and race passes requested here remain implementation checks.
