# Measurements and exposition

## Responsibility

Preserve the current meaning and lifetime of each latency quantile. Each sampled window of a live monitor contributes a p50 and a p99 to `/metrics`. A measured zero is valid. An empty window has no quantile. The [assignment rule](topic-assignment.md) makes the broker behind a managed partition repeatable without changing the measurement path.

## Interface

Keep the process-wide `promauto` gauge vectors in `pkg/kmon/metrics.go` with their existing help strings and ordered labels `partition`, `quantile`. One pair means one gauge vector and one decimal partition label, with the quantile labels `p50` and `p99`.

| Monitor window | Gauge vector | Metric | Sample in integer milliseconds |
| --- | --- | --- | --- |
| `producerAckStats` | `ProducerAckLatencyQuantile` | `kmon_producer_ack_quantile` | Timely acknowledgement decision minus actual send |
| `p2bStats` | `P2BMessageLatencyQuantile` | `kmon_p2b_message_latency_quantile` | Broker timestamp minus encoded send time |
| `b2cStats` | `B2CMessageLatencyQuantile` | `kmon_b2c_message_latency_quantile` | Poll time minus broker timestamp |
| `e2eStats` | `E2EMessageLatencyQuantile` | `kmon_e2e_message_latency_quantile` | Poll time minus encoded send time |

`monitorClock.quantileTicker` takes a duration and returns a receive-only time channel and a stop function. `newMonitorWithClients` supplies the production factory using `time.NewTicker`. In `pkg/kmon/measurements.go`, `updateQuantilesLoop(ctx)` requests one second, defers the stop function, calls `refreshQuantiles(ctx)` synchronously once per delivered tick and exits on cancellation.

`updateQuantiles` takes the monitor context, one `*stats.Stats`, its `*prometheus.GaugeVec` and the decimal partition label. It passes the ordered percentile values and availability to [guarded publication](monitor-lifecycle.md). Preserve these private interfaces and all exported entry points.

## Interactions

- Each monitor sends an initial batch and waits three seconds before polling, starting periodic batches and refreshing quantiles. Keep the default 100 ms batch interval and 60-second statistics window. The five-second producer deadline starts at admission, including queue time.
- `recordProduceSuccess` credits the captured source target. Warmup acknowledgements can contribute, but warmup records stay excluded. `recordObservation` adds all three consume samples for each eligible observation, including a held record released on timely success. Preserve UUID and timestamp correlation, failure history and late-copy filtering. Failed probes and ignored records add no latency samples.
- In ordinary mode the maps share immutable keys 0 through P - 1 for P physical partitions. In mirror mode `measurementPartition` returns 0 across sources and destinations. The refresh iterates the acknowledgement map's keys, computes `partitionLabel` once per index and visits all four window/vector pairs, even if another window is empty. Renewing the mirror consumer preserves the windows.
- Counters increment directly on delivery and fetch paths. Keep `kmon_produce_message_count`, `kmon_consume_message_count`, `kmon_produce_message_failure_count` and `kmon_consume_message_failure_count` with `partition` as their only label. An ordinary topic-level fetch error can increment the failure counter at `partition="-1"` without creating latency gauges. Mirror successes, failures and windows use only `partition="0"`.

## Behavior

### Refresh and expiry

1. Read percentiles 50 and 99 together in that order. `Stats.Percentile` expires entries and reads both ranks under the window mutex. Use its availability result directly. A separate length read could observe a different window. Each zero-based rank is the floor of (count - 1) times the percentile divided by 100.
2. Commit through the monitor's ownership guard. For a populated result obtain both children with `WithLabelValues` and set the values as `float64`. Preserve signed results, equal ranks and zero. A single sample supplies both quantiles.
3. For an unavailable result, read no values. The owner removes both children with `DeleteLabelValues` for that exact partition, attempting both even when one is already absent. No creating accessor, substitute value, NaN, error or counter increment belongs on this path.
4. On the first populated refresh after expiry, acquire fresh children. In client_golang v1.23.2 a deleted child handle is detached from exposition. Keep no cached handle across deletion. Leave all vectors registered and never reset a whole vector.

Age starts at insertion into each window. `internal/stats` keeps a sample whose age equals the window and expires it once older. With a five-second window, a last insertion at time zero and whole-second ticks, the pair stays through second 5 and disappears at second 6. A sample arriving before a read can keep that pair visible. A sample arriving after the read participates in the next refresh. Scrapes, probe failures and incident notifications do not schedule extra expiry work.

### Interpreting a scrape

The guarantee applies to a gather started after a completed refresh or withdrawal. Collection can overlap individual updates. On a successful scrape, a missing pair means kmon exported no current quantile for that family and partition. This can occur before the first populated refresh, after expiry, during repair or warmup, or after partition removal. Acknowledgements can keep updating while all three consume families expire. Stored history and dashboard timing remain outside the exporter.

Retain the five-second example and rate guidance in `README.md` and the **Samples and exports** and **README guidance for operators** sections of `docs/architecture/kmon/modules/measurements.md`. Missing quantiles alone cannot identify a failed broker. Compare success and failure counter deltas over the same interval with healthy peers, then check Kafka placement. The [managed creation guarantee](topic-assignment.md) has limits across membership changes and external layouts. Mirror aggregation cannot isolate a source broker.
