# Stable broker assignments and latency history

When kmon creates the producer monitoring topic, partition 0 goes to the lowest numeric broker ID, partition 1 to the next, and so on. Each broker gets one partition with a single replica. Across kmon creations on the same set of IDs, operators can compare an ordinary partition's measurements for the same broker. A new monitor still starts with empty latency windows.

## Modules

Keep the Go 1.23.8 module `github.com/pliu/kmon`, package layout, pinned dependencies, public interfaces and build targets. The production change is confined to building replica assignments in `pkg/kmon/topic_manager.go`.

| Module | Location and responsibility |
| --- | --- |
| [Managed topic assignment](modules/topic-assignment.md) | `TopicManager` in `pkg/kmon` orders the IDs for each create request. Discovery, reconciliation and adoption retain their existing rules. Includes the operator and Kafka documentation changes. |
| [Measurements and exposition](modules/measurements.md) | `measurements.go`, `metrics.go` and `internal/stats` retain partition labels, independent windows and removal of expired gauge pairs. |
| [Monitor lifecycle](modules/monitor-lifecycle.md) | `kmon.go`, `monitor.go`, `publisher.go` and `metrics.go` retain serialized withdrawal, asynchronous replacement and ownership of published gauges. |
| [Verification](modules/verification.md) | Extend the existing request and Kafka tests to compare exact mappings. Retain the controlled refresh and monitor handoff tests. |

## Interactions

```mermaid
flowchart TD
    R[Producer topic reconciliation] -->|unchanged| K[Keep monitor]
    R -->|confirmed absence| C[Create with sorted broker IDs]
    C --> V[Confirm visible topic]
    R -->|compatible replacement| A[Adopt existing layout]
    V -->|compatible| M[Install fresh monitor]
    A --> M
    M --> P[Probe physical partitions]
    P --> W[Independent latency windows]
    W -->|every second| G[Publish or remove gauge pairs]
```

`main.go` reads JSON through `pkg/config`, runs one `KMon` and serves the default Prometheus registry at `/metrics` on port 2112 by default. The manager serializes producer-side decisions. After confirming a change it withdraws the old monitor once, before repair or adoption. A confirmed destructive correction targets the old log first. The manager evaluates fresh metadata before choosing whether to create or adopt.

An installation passes the observed partition count to `KMon`. The monitor gets fresh franz-go clients, a UUID, per-partition publishers and new windows. The Kafka topic ID identifies the log. The UUID identifies the monitor's probes. The partition number selects the physical target and supplies the ordinary metric label. Metrics omit the broker ID, topic ID and UUID.

## Behavior

### Why the ordering matters

In the inspected checkout, `internal/set.Set.Items` copies keys by ranging over a Go map. `generatePartitionAssignment` immediately uses the iteration index as the partition number. Even equal sets can produce different orders. The existing `requireManagedCreate` accepts any permutation of the brokers. This explains how the reported nine creates could produce two layouts and a restart could switch the replica sequence from `[2, 3, 1]` to `[1, 2, 3]` without changing a series label.

### What operators can compare

| Event | Result |
| --- | --- |
| Managed creates with IDs 11, 2 and 7 in any order | Partitions 0, 1 and 2 always have sole replicas 2, 7 and 11 respectively. Retries, new managers and new log IDs use the same rule. |
| A different ID set, even of the same size | A broker's numeric rank can change. Verify the assignment before comparing across the change. |
| Compatible external replacement on a running service | Adopt its actual layout and preserve records and settings. A different replica order alone never triggers repair. Initial managed provisioning can still replace an existing topic. |
| First populated refresh after warmup or expiry | Export both p50 and p99 for the sampled family and partition. A measured 0 ms stays visible. |
| First refresh finding an empty window | Remove both quantiles for that window. Peers and other families continue independently, including acknowledgements when consumption stops. |
| Withdrawal or stop | Immediately remove all gauge pairs still owned by that monitor, including dropped partitions. Late work cannot overwrite or erase successor values. Counters remain cumulative within the process. |

The mapping guarantee starts with topics created under this rule. Earlier layouts and externally assigned topics can differ. In mirror mode, only the source is managed and all measurements still use `partition="0"`. Gauge removal leaves stored Prometheus history intact. A scrape already in progress can straddle changes.

Preserve the existing sampling, delivery deadlines, failure accounting, mirror renewal, identity checks, recovery timing and HTTP shutdown described in `docs/architecture/kmon`. There are no new configuration fields, metrics, storage, Kafka operations or background jobs.
