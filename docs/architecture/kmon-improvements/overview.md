# kmon latency gauge lifetime

A latency quantile on `/metrics` should describe a sampled window of a live monitor. At each one-second refresh, remove both quantiles for each empty window and publish both for each populated one, including a measured zero. Withdrawing a monitor removes its gauges immediately, even if Kafka client shutdown is still in progress.

## Modules

These are responsibilities in the existing Go module `github.com/pliu/kmon` (Go 1.23.8). Keep the package layout, exported APIs, dependencies and build targets.

| Design | Existing location | Planned change |
| --- | --- | --- |
| [Measurements and exposition](modules/measurements.md) | `pkg/kmon/measurements.go`, `metrics.go`, `internal/stats` | Use the existing window result to set or delete a specific pair of series. Update the operator and measurement contracts. |
| [Monitor lifecycle](modules/monitor-lifecycle.md) | `pkg/kmon/kmon.go`, `monitor.go`, `publisher.go`, shared vectors in `metrics.go` | Serialize gauge mutations with withdrawal and stop. Retain asynchronous monitor replacement. |
| [Verification](modules/verification.md) | Untagged `pkg/kmon` tests, existing tagged harness and README procedures | Check actual Prometheus output at controlled refreshes and across concurrent teardown and startup. |

## Interactions

```mermaid
flowchart TD
    K[KMon] -->|install| M[Monitor]
    M --> P[Partition publishers]
    M --> F[Consumer]
    P -->|timely success| W[Latency windows]
    F -->|eligible observation| W
    W -->|one second refresh| G[Gauge publication]
    K -->|withdraw| G
    M -->|stop| G
    G --> V[Prometheus gauge vectors]
```

`main.go` reads JSON via `pkg/config`, starts one `KMon` and serves the default Prometheus registry at `/metrics` on port 2112 by default. The producer-side `TopicManager` serializes reconciliation, confirms changes to the managed topic and calls `KMon` to withdraw or install a monitor. Each installation gets fresh franz-go clients from `pkg/clients`, a UUID, a fixed physical partition count and new statistics windows. Topic ID identifies the Kafka log. UUID identifies probes. Neither appears in metric labels.

The monitor sends an initial batch, warms up for three seconds, then starts polling, periodic sampling and the independent quantile ticker. Delivery and fetch paths increment counters directly. Only the ticker publishes latency values. The consumer can renew a mirror destination subscription without replacing the monitor.

## Behavior

### Existing gap

The four `GaugeVec` collectors live for the process. Today `Monitor.updateQuantiles` returns when `Stats.Percentile` reports no result. The last exported children remain visible even after all samples expire. Cancellation leaves them behind too. This explains why the earlier broker-stall exercise still showed end-to-end p99 of 0 ms and acknowledgement p99 of 1 ms at 33 seconds with a five-second window.

### New contract

| Event | Output after the operation |
| --- | --- |
| No first sample yet, or first refresh finding a window empty | That family and partition have neither `p50` nor `p99`. |
| Refresh finds samples | Both series show current integer millisecond values. A zero is visible. One fresh sample suffices for recovery. |
| Only acknowledgements continue | Acknowledgement quantiles update while the three consume families expire on their own windows. Healthy partitions keep updating. |
| Confirmed withdrawal or monitor stop | All pairs still owned by the old monitor disappear, including removed partitions. During repair or warmup there is no carryover. |
| A retiring worker runs late | It cannot recreate a series or change its successor's output. |

The guarantee applies to a gather started after a completed refresh or withdrawal. An in-progress scrape can straddle updates to individual series. Prometheus storage, scrape intervals and dashboard display of older samples are outside the exporter.

### Preserved behavior

Keep the 100 ms sampling and 60-second window defaults, integer millisecond precision, three-second warmup, five-second delivery deadline, correlation and failure rules, cumulative counters, mirror aggregation, Kafka assignments, topic identity checks, retries and HTTP shutdown. Keep the existing `docs/architecture/kmon` contracts for those paths. This change introduces no new metrics, labels, configuration, recovery triggers or background jobs.
