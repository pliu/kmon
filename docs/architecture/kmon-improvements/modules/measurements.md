# Measurements and exposition

## Responsibility

Export the p50 and p99 of each latency window for as long as the window contains samples and the monitor can publish. Change the refresh path in `pkg/kmon/measurements.go` and the management of the existing Prometheus children in `pkg/kmon/metrics.go`. Keep sample production and `internal/stats` unchanged.

## Interface

Keep all four package-level `promauto` gauge vectors registered with the same names, help strings and ordered labels `partition`, `quantile`. One family at one measurement index contributes two children, with literal quantile labels `p50` and `p99`.

| Monitor map | Gauge vector | Metric name | Sample in milliseconds |
| --- | --- | --- | --- |
| `producerAckStats` | `ProducerAckLatencyQuantile` | `kmon_producer_ack_quantile` | Timely acknowledgement decision minus actual send |
| `p2bStats` | `P2BMessageLatencyQuantile` | `kmon_p2b_message_latency_quantile` | Broker timestamp minus encoded send time |
| `b2cStats` | `B2CMessageLatencyQuantile` | `kmon_b2c_message_latency_quantile` | Poll time minus broker timestamp |
| `e2eStats` | `E2EMessageLatencyQuantile` | `kmon_e2e_message_latency_quantile` | Poll time minus encoded send time |

Keep `updateQuantilesLoop(ctx)` as the single ticker owner. Give `monitorClock` a private quantile ticker factory taking a duration and returning a receive-only time channel and stop function. Initialize it in `newMonitorWithClients` using `time.NewTicker`. The loop requests one second, defers stop and exits on context cancellation. This lets [tests](verification.md) release individual ticks.

Extract a private `refreshQuantiles(ctx)` for exactly one synchronous pass per delivered tick. The per-window `updateQuantiles` receives the monitor context, one `*stats.Stats`, its `*prometheus.GaugeVec` and the decimal partition label. It passes the result and receiver identity to the [guarded publication operation](monitor-lifecycle.md). No exported API changes.

## Interactions

- `recordProduceSuccess` adds an acknowledgement sample for the captured source target. `recordObservation` adds the three consume samples for an eligible record, including a held observation released on timely success. Warmup sends can contribute acknowledgements. Their records remain excluded. Failures and ignored records cannot keep a window alive.
- Use the fixed measurement indices established by `newMonitorWithClients`. In ordinary mode these are 0 through P - 1. In mirror mode `measurementPartition` gives index 0 for every source and destination. Iterate the common immutable keys of the statistics maps, using `partitionLabel` once per index. Never derive gauge labels from fetch errors, physical mirror targets or the next monitor's layout.
- Keep the existing one-second cadence after warmup. Each tick visits all four map/vector combinations at every index, even if a prior window was empty. Do no work on a scrape or per probe to expire gauges. An incident, acknowledgement gap or consumer renewal alone causes no deletion.

## Behavior

### One refresh

1. For each window request percentiles 50 and 99 together, in that order. `Stats.Percentile` expires old entries and reads both ranks under its own mutex. Use its boolean directly. A separate length check could observe a different window. The fixed valid ranks use the existing zero-based floor of (count - 1) times percentile divided by 100.
2. Commit each result under the lifecycle guard. On success, obtain each child through `WithLabelValues` and set the corresponding value converted to `float64`. Preserve zeros, equal percentiles and signed measurements. A one-sample window exports that value twice.
3. On a false result, read no result elements. Remove the owned pair with `DeleteLabelValues` for the exact partition and each of the two quantile labels. A missing child is already clean. Attempt both deletions independently. Emit no error, counter increment, fallback value or NaN. Never call a creating accessor on the empty path.
4. The next populated refresh obtains fresh child handles. In client_golang v1.23.2 a deleted handle can still be written but is detached from exposition. Keep no cached child across deletion. Leave the vectors registered and never reset an entire vector.

Age is measured from insertion into each `Stats` by its clock. Equality with `statsWindowSeconds` is still live. With a final insertion at time zero and ticks on whole seconds, a five-second window is visible at second 5 and absent at second 6. For other alignments the first pass finding no samples removes it. A fresh sample arriving before that read can keep the series continuously visible. A sample arriving after the read participates in the next refresh. The five-second probe deadline has separate semantics.

### Operator and repository documentation

During implementation update both stale statements in `README.md` under **Topic ownership and recovery** and **Recognizing a stalled partition**. Update **Samples and exports** and **README guidance for operators** in `docs/architecture/kmon/modules/measurements.md`. Remove the claims that empty windows retain their last value and that old gauges can persist until fresh data arrives.

Explain that a missing pair on a successful scrape means no current quantile was exported for that family and partition. This can occur before the first populated refresh, after expiry, during withdrawal or warmup, or after partition removal. Absence alone does not diagnose a broker outage. A displayed 0 ms is a measured result. Describe independent one-second removal and return, including acknowledgements continuing without consumes. Retain the stalled-partition example, comparison of success and failure counter rates with peers, and the limitation of mirror `partition="0"`. Cumulative counters survive expiry and replacement.
