# Measuring the healthy partitions during a broker outage

Once monitoring has started, every sampling tick must reach every partition. A broker that stops acknowledging probes can use **at most 64 pending probes** on a three-broker cluster. Each admitted probe gets **five seconds** to receive an acknowledgement. When a partition runs out of space, kmon counts the missed probe immediately and continues the batch.

## Modules

These are responsibilities within the existing Go module `github.com/pliu/kmon`. Keep the current packages and dependencies.

| Read in order | Source | Design scope |
| --- | --- | --- |
| [Service and topic lifecycle](modules/service.md) | `main.go`, `pkg/config`, `pkg/kmon/kmon.go`, `topic_manager.go`, `internal/set` | Existing startup, ownership and replacement boundaries |
| [Kafka clients](modules/kafka.md) | `pkg/clients/kafka.go` and monitor construction | Producer-only buffer and timeout settings |
| [Monitor](modules/monitor.md) | `pkg/kmon/monitor.go` and private publishing helpers in the same package | Admission, partition workers, outcomes, recovery and cancellation |
| [Measurements](modules/measurements.md) | Consumer and quantile paths in `monitor.go`, `metrics.go`, `internal/stats`, `internal/ring`, `internal/sorted_list` | Exclude failed deliveries and preserve existing measurements |
| [Monitor tests](modules/monitor-tests.md) | `pkg/kmon/monitor_test.go` and adjacent test files | Deterministic outage, recovery, compatibility and race checks |

## Interactions

`KMon` creates a monitor for a fixed partition count after topic reconciliation. Each monitor owns its own UUID, clients, pending work and statistics. The diagram shows the new publishing path for one monitor. Each partition has its own worker and capacity, even when metrics are aggregated.

```mermaid
flowchart TD
    M[Monitor] -->|batch| W[Partition workers]
    W --> K[Shared producer]
    K -->|callback| D[Probe outcome]
    M -->|rejection or deadline| D
    C[Consumer] -->|matching record| D
    D --> S[Statistics and counters]
```

The producer callback, the deadline and the consumer can run in any order. The monitor makes one delivery decision per probe. Only the Kafka callback releases a submitted probe's capacity while the monitor is running. This distinction prevents slow Kafka cleanup from moving the backlog out of sight.

## Behavior

### Baseline and evidence

The current `Monitor.publishProbeBatch` calls `Produce` serially. Although acknowledgements arrive asynchronously, the call itself waits for buffer space. In the pinned franz-go v1.19.5, `pkg/kgo/config.go` defaults to 10,000 buffered records, effectively unlimited record retries and no record delivery timeout. `pkg/kgo/producer.go` waits inside `Produce` at capacity. The current factory sets no limits of its own. One unacknowledged record every 10 ms can occupy 10,000 slots in about 100 seconds. The next blocked call prevents the sampler from reaching other partitions or later ticks.

This explains the critique's exact 10,000-record stop and the five-slot reproduction. Those are reported observations. Source inspection and local baseline checks establish the mechanism, without rerunning a live broker outage. No elapsed-time extrapolation is an acceptance test.

### Required change

| Situation | Observable result |
| --- | --- |
| All partitions responsive | One probe per source partition per batch, including warmup. Existing UUID key, decimal send timestamp, latency units and mirror aggregation continue. |
| One partition stops responding | Its pending count stays bounded. Its failure counter rises on rejection or expiry. Each other partition continues to acknowledge and consume throughout the outage. |
| Kafka returns a late result | A timed-out attempt cannot add an acknowledgement sample or count twice. A copy fetched from Kafka cannot become a fresh latency observation. |
| Broker returns | As the client releases old records, ordinary later ticks send fresh probes with the same monitor and UUID. No replay of cached sampling ticks. |
| Monitor context ends | Stop scheduling, cancel blocked calls, join monitor work and close each owned client once. |

In **README.md**, document the per-partition formula and three-broker example, the five-second budget from admission, failure accounting, buffer release on callback, late-record handling and automatic recovery. Explain that in ordinary mode an increasing `kmon_produce_message_failure_count{partition="2"}` with flat successes on partition 2 and increasing successes elsewhere identifies the affected partition. Overload and producer errors also increment that counter. Mirror mode reports the combined label `"0"`. A partition number does not identify a stable broker across reconciliations. Old quantile gauges can retain their last value.

The scope is an already running monitor with reachable peers and an unchanged topology. Keep topic creation and deletion, startup while brokers are down, configuration parsing, flags, HTTP behavior, broker assignment, fetch-error accounting, empty-window gauges, percentile definitions and build tooling as they are. No new settings, metric series, labels or dependencies are needed.

### Verification and conventions

Use Go 1.23.8 as declared in `go.mod`. Follow the repository's package-local tests with `testify/require`. Keep integration tests behind the `integration` tag. Ignore source TODOs and avoid Git commands.

| Purpose | Command |
| --- | --- |
| Non-writing format check | `gofmt -l main.go internal pkg` |
| Default tests and coverage | `go test -v -count=1 -cover ./...` |
| Concurrency checks | `go test -race -count=1 ./...` |
| Static checks | `go vet ./...` and `go vet -tags integration ./...` |
| Build without a checkout artifact | `go build -o /dev/null .` |
| Project targets | `make unit_tests`, `make build` and, on an isolated cluster only, `make all_tests` |

The unmodified checkout passed the format check, untagged tests, untagged race run, both vet commands and the direct build. Coverage was 17.0% for `pkg/kmon`. The other packages had no tests. The existing untagged suite has no sustained outage scenario. The [new checks](modules/monitor-tests.md) are implementation requirements.

The Makefile runs `go fmt` before lint and gates both test targets and the build on lint. I reproduced the type-check failure with Go 1.26.5 and golangci-lint v1.64.8 built with Go 1.25.1. Untagged lint and race tests passed with `GOTOOLCHAIN=go1.23.8`. Use `GOTOOLCHAIN=go1.23.8 make unit_tests` or the equivalent prefix for other Make targets. A separate lint run with `--build-tags integration` reported 12 existing `errcheck` findings here, compared with 10 in the critique. The Makefile does not lint with that tag.

The integration suite creates and deletes fixed topics on `localhost:10000`. Run it only with a disposable, exclusively owned three-node cluster. The Compose targets are `make start_kafka` and `make stop_kafka`. No live Kafka tests were run during planning.
