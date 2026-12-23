# Measurements

## Responsibility

Correlate delivery and consumption within a single monitor UUID. Count real failures, preserve successful probe latency and suppress late copies of failed submissions. Keep existing units, windows, Prometheus names and label sets.

## Interface

| Input or output | Contract |
| --- | --- |
| Probe record | Producer topic, explicit physical partition, monitor UUID bytes as key, decimal Unix nanoseconds as value. |
| Producer result | Captured source target, actual send time, decision time and error. The callback's returned partition is unreliable on rejection. |
| `handleConsumedRecord(record, consumeTime)` | Check UUID, parse a signed base-10 64-bit timestamp and evaluate correlation under the monitor lock. Use the local poll time for every record from that poll. |
| `producerAckStats`, `p2bStats`, `b2cStats`, `e2eStats` | Separate maps of `*stats.Stats` per instance. One key per physical partition in normal mode and only key zero in mirror mode. |
| `metrics.go` | Process-wide Prometheus vectors with decimal `partition` labels. Latency gauges also carry `quantile` values `p50` and `p99`. Preserve every existing label set. Only the new breakdown adds `cause` and only the new information gauge uses `broker_id`. No topic, error text or UUID labels. |

## Interactions

The physical partition selects the queue, reservation and actual Kafka target. `measurementPartition` selects the counters, freshness gauges, correlation history and windows. Use the source target for delivery and the destination record partition for consumption. They coincide in normal mode. Mirror mode always maps to zero, even for a different destination partition or a fetch error.

Register the attempt before calling Produce. Within a measurement index, `probeMeasurements.register` assigns the greater of wall-clock Unix nanoseconds and the next allowed timestamp, initially the minimum signed 64-bit value. Advance the minimum to the issued value plus one. Keep the monotonic send instant separately. This distinguishes simultaneous mirror sends and repeated wall times. Clock adjustments can still affect wall-time durations.

Use `Monitor.mu` for registration, fetch eligibility, decisions and removal. Hold only the broker and consume times for an early observation. Never keep a Kafka buffer. Windows use their own locks. A reader can inspect map membership and call `Stats.Len` on one safely published instance without taking the monitor lock.

## Behavior

### Eligible records

Ignore records with a foreign key, an invalid or overflowing timestamp, a stopped monitor or an invalid normal measurement index. A valid destination partition in mirror mode maps to zero irrespective of source count. Ignore a malformed record without manufacturing a fetch failure. Check the deadline of any active matching submission before accepting its observation.

| Matching timestamp | Action |
| --- | --- |
| Timestamp registered during the three-second warmup | Exclude even a delayed mirror copy. An acknowledgement can still count toward producer success and acknowledgement latency. |
| Pending and live | Hold the first observation only. Emit nothing until timely acknowledgement. |
| Submitted and expired with callback outstanding | Ignore copies. Keep the active identity until release. |
| Timely success with held observation | Publish that observation once with the original times. Remove the active identity. |
| Timely success before fetch | Remove the active identity. A later eligible copy follows the ordinary record path. |
| Producer error or expiry | Discard held observation and exclude subsequent copies, even after a late success. |
| Known failed timestamp or timestamp at or below the retirement cutoff | Ignore without another failure. |
| Other matching, well-formed record | Record consumption. Preserve acceptance of independently supplied local records and late fetches after timely acknowledgement. |

The five-second deadline governs delivery. A long mirror delay can still yield a valid observation. Do not add a fetch-age limit, a new acknowledgement ledger or a global record deduplication policy.

### Bounded failure history

On the first callback for a failed submitted attempt, store its wire timestamp in `failedProbeHistory`. This covers submission errors and expired submissions. A local rejection or expired queued attempt never sent needs no entry. Retain active expired submissions until their first callback or teardown.

Use a lazily allocated membership set and minimum heap ordered by send timestamp. Store the newest **8,192** failed timestamps per normal partition or **8,192 × P** in the one mirror history. Eviction advances a scalar cutoff to the largest retired timestamp. Ignore already excluded insertions. Older failures arriving out of order cannot displace recent ones. Preserve the cutoff on ordinary recovery and consumer-only renewal. Reset with a new monitor. The bounded design can conservatively suppress a very delayed success sent before retired failures. Keep this tradeoff in the README.

### Samples and exports

Use integer milliseconds. Zero duration is valid. Let send denote the encoded wire time for the three fetch latencies.

| Event | Counter delta | Window samples |
| --- | --- | --- |
| Produce rejection, expiry or callback error | `kmon_produce_message_failure_count` +1 and exactly one corresponding cause +1 | None |
| First timely acknowledgement | `kmon_produce_message_count` +1 | Acknowledgement decision minus actual send |
| One real Kafka fetch error | `kmon_consume_message_failure_count` +1 per occurrence | None |
| Eligible consumption | `kmon_consume_message_count` +1 | Producer to broker = broker minus send. Broker to consumer = consume minus broker. End to end = consume minus send. |
| Ignored record, poll cancellation, client closure, duplicate completion or late callback | None | None |

The four original counter vectors have only the `partition` label. A topic-level fetch error in ordinary mode can increment the failure counter at `partition="-1"` without creating any gauges.

Only `recordObservation` credits consume success and its three windows, including release of a held observation. The [poll path](fetch-recovery.md) counts errors separately. A mixed result can increase both counters for different events. Logging suppression and recovery coalescing never suppress a failure increment.

`internal/stats.Stats` keeps a mutex, an insertion-ordered ring, a running sum and a ranked red-black tree with multiplicities. Expire observations older than the window on insertion and access. The zero-based rank is the floor of (count - 1) × percentile / 100. Empty windows have no average or percentile.

### Produce failure causes

Item 5 preserves `ProduceMessageFailureCount` and every existing alert on `kmon_produce_message_failure_count{partition}`. Add one `promauto.NewCounterVec` in `metrics.go` named `kmon_produce_message_failures_by_cause_total` with labels in order `partition`, `cause`. Register once. Allow only the three values in the [publisher decisions](monitor.md#failure-classification).

| Cause | Operator interpretation |
| --- | --- |
| `local_rejection` | Admission was full. A skipped probe has no Kafka submission and contributes no latency sample. |
| `expiration` | An admitted probe reached its five-second deadline, possibly still in the queue. |
| `callback_error` | A timely callback reported a delivery error, which may also originate in the client. |

Use the same decimal `measurementPartition(target)` for both increments. Keep children lazy and cumulative across monitor replacement, recovery, shrinkage and window expiry. Bound the new series to three per measurement index ever failing, with only index zero in mirror mode. Never label by error, broker or timestamp. At a settled observation the original total for each label equals the sum of its causes since process start. A scrape can straddle two increments on distinct collectors. Test the equality at processing barriers.

Include both rates in the README, in failures per second. Compare local skips with failures after admission over the same interval.

```promql
sum by (job, instance, partition) (
  rate(kmon_produce_message_failures_by_cause_total{cause="local_rejection"}[5m])
)
```

```promql
sum by (job, instance, partition) (
  rate(kmon_produce_message_failures_by_cause_total{cause=~"expiration|callback_error"}[5m])
)
```

A never-seen cause can be absent. A rising local rate means scheduled observations are missing from the windows. An expiration alone cannot prove broker failure. Keep the legacy total as the alert for all failed attempts. Do not add that total to these rates.

### Consumption freshness

The monitor publishes two gauges per measurement index from startup through [retirement](monitor-lifecycle.md). Both have only the decimal `partition` label.

| Gauge | Value |
| --- | --- |
| `kmon_partition_active` | 1 throughout warmup, sampling and stalls. An absent label has no active owner. |
| `kmon_last_successful_consume_timestamp_seconds` | 0 before the first eligible record, then the greatest eligible local poll time in Unix seconds, including fractional seconds. |

`recordObservation` updates the timestamp alongside the consume counter under `Monitor.mu`. A held observation contributes its original poll time after timely acknowledgement. Reordered callbacks cannot move the gauge backwards. A rejected record, a failed fetch or an acknowledgement alone cannot advance it. No ticker or scrape is needed to record a success.

Window expiry leaves both gauges in place. With a new monitor, each timestamp starts at zero. A mirror consumer renewal keeps the existing value because the monitor continues. Any eligible destination record can advance the shared index zero. Item 3 also updates the [current monitor’s readiness maximum](process.md#readiness) from this same eligible event under the same lock. A local skip, expiration or rejected callback cannot confer readiness.

### Latency refresh and expiry

| Monitor window | Gauge vector | Metric | Sample in integer milliseconds |
| --- | --- | --- | --- |
| `producerAckStats` | `ProducerAckLatencyQuantile` | `kmon_producer_ack_quantile` | Timely acknowledgement decision minus actual send |
| `p2bStats` | `P2BMessageLatencyQuantile` | `kmon_p2b_message_latency_quantile` | Broker timestamp minus encoded send time |
| `b2cStats` | `B2CMessageLatencyQuantile` | `kmon_b2c_message_latency_quantile` | Poll time minus broker timestamp |
| `e2eStats` | `E2EMessageLatencyQuantile` | `kmon_e2e_message_latency_quantile` | Poll time minus encoded send time |

`monitorClock.quantileTicker` takes a duration and returns a receive-only time channel and a stop function. `newMonitorWithClients` supplies the production factory using `time.NewTicker`. In `pkg/kmon/measurements.go`, `updateQuantilesLoop(ctx)` requests one second, defers the stop function, calls `refreshQuantiles(ctx)` synchronously once per delivered tick and exits on cancellation.

`updateQuantiles` takes the monitor context, one `*stats.Stats`, its `*prometheus.GaugeVec` and the decimal partition label. It passes the ordered percentile values and availability to [guarded publication](monitor-lifecycle.md).

1. Read percentiles 50 and 99 together in that order. `Stats.Percentile` expires entries and reads both ranks under the window mutex. Use its availability result directly. A separate length read could observe a different window. Each zero-based rank is the floor of (count - 1) times the percentile divided by 100.
2. Commit through the monitor's ownership guard. For a populated result obtain both children with `WithLabelValues` and set the values as `float64`. Preserve signed results, equal ranks and zero. A single sample supplies both quantiles.
3. For an unavailable result, read no values. The owner removes both children with `DeleteLabelValues` for that exact partition, attempting both even when one is already absent. No creating accessor, substitute value, NaN, error or counter increment belongs on this path.
4. On the first populated refresh after expiry, acquire fresh children. In client_golang v1.23.2 a deleted child handle is detached from exposition. Keep no cached handle across deletion. Leave all vectors registered and never reset a whole vector.

The refresh iterates the immutable acknowledgement map keys. It computes the partition label once per key and visits every family independently. Acknowledgements can keep their pair current while consumption stalls and the other three pairs expire. A sample arriving after a window read participates in the next refresh. Scrapes, probe failures and incident notifications never trigger extra refreshes.

Sample age starts at insertion into the window, independently of the five-second delivery deadline from probe admission. The default `statsWindowSeconds` is 60. [`TestQuantileRefresh`](../../../../pkg/kmon/quantile_refresh_test.go) uses a five-second window and whole-second refreshes. The stalled partition's last samples at second 0 still count at second 5. All four pairs disappear at second 6. In the test, fresh samples arrive just in time for the refresh at second 8, which restores all four pairs.

On stop or confirmed withdrawal, immediately clear every pair the outgoing monitor still owns, including those for dropped partitions. Cleanup precedes replacement and does not wait for client shutdown. A late refresh from the old monitor cannot change the replacement's gauges. [`TestQuantileLifecycle`](../../../../pkg/kmon/quantile_lifecycle_test.go) covers this handoff even when the partition count shrinks. All four success and failure counters remain cumulative within the process across expiry and replacement, including for removed partitions.

### Broker attribution

Item 6 adds the ordinary-mode gauge `kmon_partition_broker_info{partition,broker_id}`. Use the actual sole replica of the [confirmed producer layout](topic-assignment.md), including an unavailable broker. Both values are decimal strings, including broker ID zero. The gauge value is 1. Omit unknown and multi-replica assignments and all mirror mappings. Preserve the latency and freshness labels. [Ownership and retirement](monitor-lifecycle.md#broker-mapping) limit the mapping to one current child per attributable partition.

Publish this PromQL example with the [existing stall alert](../../../../README.md#alerting-on-stalled-consumption). Keep its 30-second hold and original unjoined detection rule so changes of broker label do not restart the alert timer. This enrichment query returns the same stalled partitions and adds `broker_id` where known. The active-gauge fallback preserves unmapped and mirror stalls.

```promql
(
  (time() - kmon_last_successful_consume_timestamp_seconds > 30)
  and on (job, instance, partition) (kmon_partition_active == 1)
)
* on (job, instance, partition) group_left (broker_id)
(
  kmon_partition_broker_info
  or on (job, instance, partition) (kmon_partition_active == 1)
)
```

Match on any additional target identity labels in a federated setup. Use the mapping at the evaluation time when comparing history. A reassignment may go unnoticed until the next successful full metadata check (normally every 60 minutes), plus scrape delay. Errors can extend the gap. A rolling latency window can span two assignments. Check Kafka for the exact cutover when needed. Never attribute the aggregate mirror index to a single broker.

### Interpreting a scrape

A successful scrape may omit both quantiles before the first populated refresh, after expiry, during warmup or repair, or after partition removal. Scrapes can overlap updates. A gather started after a completed refresh or withdrawal reflects that change. Prometheus retains the stored history.

Use the [freshness alert](../../../../README.md#alerting-on-stalled-consumption) to detect a stalled partition independently of latency expiry. Compare the four counter rates over the same interval with healthy peers. If produce failures rise while both success counters flatten on partition 1 and partitions 0 and 2 advance, check for overload, producer errors and broker availability. Check [actual replica placement](topic-assignment.md) before attributing a stall to a broker. Mirror aggregation cannot isolate a stalled source.
