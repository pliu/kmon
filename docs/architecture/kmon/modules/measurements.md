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
| `metrics.go` | Process-wide Prometheus vectors with decimal `partition` labels. Gauges also carry `quantile` values `p50` and `p99`. No topic, error, UUID or broker label. |

## Interactions

The physical partition selects the queue, reservation and actual Kafka target. `measurementPartition` selects the counters, correlation history and windows. Use the source target for delivery and the destination record partition for consumption. They coincide in normal mode. Mirror mode always maps to zero, even for a different destination partition or a fetch error.

Register the attempt before calling Produce. Within a measurement index, `probeMeasurements.register` assigns the greater of wall-clock Unix nanoseconds and the next allowed timestamp, initially the minimum signed 64-bit value. Advance the minimum to the issued value plus one. Keep the monotonic send instant separately. This distinguishes simultaneous mirror sends and repeated wall times. Clock adjustments can still affect wall-time durations.

Use `Monitor.mu` for registration, fetch eligibility, decisions and removal. Hold only the broker and consume times for an early observation. Never keep a Kafka buffer. Windows use their own locks. A reader can inspect map membership and call `Stats.Len` on one safely published instance without taking the monitor lock.

## Behavior

### Eligible records

Ignore records with a foreign key, an invalid or overflowing timestamp, a stopped monitor or an invalid normal measurement index. A valid destination partition in mirror mode maps to zero irrespective of source count. Ignore a malformed record without manufacturing a fetch failure. Check the deadline of any active matching submission before accepting its observation.

| Matching timestamp | Action |
| --- | --- |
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
| Produce rejection, expiry or callback error | `kmon_produce_message_failure_count` +1 once | None |
| First timely acknowledgement | `kmon_produce_message_count` +1 | Acknowledgement decision minus actual send |
| One real Kafka fetch error | `kmon_consume_message_failure_count` +1 per occurrence | None |
| Eligible consumption | `kmon_consume_message_count` +1 | Producer to broker = broker minus send. Broker to consumer = consume minus broker. End to end = consume minus send. |
| Ignored record, poll cancellation, client closure, duplicate completion or late callback | None | None |

Only `recordObservation` credits consume success and its three windows, including release of a held observation. The [poll path](fetch-recovery.md) counts errors separately. A mixed result can increase both counters for different events. Logging suppression and recovery coalescing never suppress a failure increment.

`internal/stats.Stats` keeps a mutex, an insertion-ordered ring, a running sum and a ranked red-black tree with multiplicities. Expire observations older than the window on insertion and access. The zero-based rank is the floor of (count - 1) × percentile / 100. Empty windows have no average or percentile.

After warmup, refresh each family independently every second at each measurement index. Each gauge carries the decimal `partition` label and a `quantile` label of `p50` or `p99`.

| Latency family | Gauge |
| --- | --- |
| Acknowledgement | `kmon_producer_ack_quantile` |
| Producer-to-broker | `kmon_p2b_message_latency_quantile` |
| Broker-to-consumer | `kmon_b2c_message_latency_quantile` |
| End-to-end | `kmon_e2e_message_latency_quantile` |

The first refresh that finds an empty window removes both series for that family and partition. The first refresh with fresh samples publishes both again. With one observation, both quantiles equal that sample, including 0 ms. Timely acknowledgements can keep their pair current while consumption stalls and the other three pairs expire.

Sample age starts at insertion into the window, independently of the five-second delivery deadline from probe admission. The default `statsWindowSeconds` is 60. [`TestQuantileRefresh`](../../../../pkg/kmon/quantile_refresh_test.go) uses a five-second window and whole-second refreshes. The stalled partition's last samples at second 0 still count at second 5. All four pairs disappear at second 6. In the test, fresh samples arrive just in time for the refresh at second 8, which restores all four pairs.

On stop or confirmed withdrawal, immediately clear every pair the outgoing monitor still owns, including those for dropped partitions. Cleanup precedes replacement and does not wait for client shutdown. A late refresh from the old monitor cannot change the replacement's gauges. [`TestQuantileLifecycle`](../../../../pkg/kmon/quantile_lifecycle_test.go) covers this handoff even when the partition count shrinks. All four success and failure counters remain cumulative within the process across expiry and replacement, including for removed partitions.

### README guidance for operators

Explain that on a successful scrape a missing `p50` and `p99` pair means kmon exports no current quantile for that family and partition. A visible 0 ms is a valid measurement. A pair can be absent before the first populated refresh, after expiry, during a repair gap or warmup, or after partition removal. Scrapes can overlap a refresh or withdrawal, so operators may see the change on a later scrape. Removing gauges leaves Prometheus history intact.

Explain how rates of `kmon_consume_message_count` track eligible local observations and `kmon_consume_message_failure_count` tracks each surfaced Kafka fetch error, including repeats during one logged incident. Explain the error-only backoff, early producer identity check, adoption of a compatible replacement and automatic recreation after confirmed absence. Each replacement monitor starts with empty windows and a three-second warmup. Warmup probes can contribute acknowledgements, but their records contribute no consume counts or latency samples. Renewing only the consumer subscription for an externally restored mirror destination preserves the monitor and its windows.

Keep the stalled partition example. Compare rates or deltas for produce failures, acknowledgements, consumes and fetch failures over the same interval on the affected partition and healthy peers. Flat successes with rising produce failures on partition 1 while partitions 0 and 2 advance can indicate a stall. On recovery, successes resume and each expired pair returns on its first populated refresh. Missing quantiles alone cannot identify a failed broker. Overload and ordinary producer errors can also cause failures. Check the current Kafka assignment before identifying the broker. Mirror mode aggregates successes, failures and windows under `partition="0"`, so it cannot isolate the stalled source.
