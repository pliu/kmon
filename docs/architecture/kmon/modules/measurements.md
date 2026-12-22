# Measurements

## Responsibility

Correlate producer delivery with fetched records. A failed probe must never enter a new latency window through a late callback or Kafka copy. Keep current units, keys, aggregation, exports and monitor-local statistics.

## Interface

| Boundary | Contract |
| --- | --- |
| Kafka record | Producer topic, explicit physical partition, monitor UUID bytes as key and base-10 Unix nanosecond send timestamp as value. |
| Producer result | Use the captured source partition, actual send time, decision time and error. Decide the outcome before exposing a sample. |
| `handleConsumedRecord(record, consumeTime)` | Check UUID equality and parse a signed 64-bit timestamp. Ignore other UUIDs and malformed values. Take one local consume time per returned fetch batch. |
| `producerAckStats`, `p2bStats`, `b2cStats` and `e2eStats` | Separate maps of `*stats.Stats` allocated for each monitor. Normal mode has one entry per partition. Mirror mode has only key zero in each map. |
| `metrics.go` | Preserve process-wide Prometheus vectors with decimal `partition` labels. Gauges include a `quantile` label of `p50` or `p99`. |

## Interactions

The **physical partition** selects the worker, pending limit and reservation to return. The **measurement partition** selects the statistics, probe counters and correlation state. In normal mode these coincide. Mirror mode maps probe outcomes and valid fetched records to zero even if source and destination partitions differ.

In `probeMeasurements.register` allocate a wire timestamp unique within the measurement partition. Use the greater of the current Unix nanoseconds and the minimum next timestamp, initially the minimum signed 64-bit value. Advance the minimum to the issued value plus one. Keep the actual monotonic send instant separately for acknowledgement duration. This disambiguates simultaneous sends in mirror mode and repeated wall times. Wall-clock steps can still distort wall-time latency.

Install the active attempt before submission. Serialize registration, decisions, fetch eligibility and removal with `Monitor.mu`. For a pending observation retain just the broker and consumption times. Never retain a client-owned fetch buffer. Statistics map membership and UUID remain fixed after construction, so the [harness](integration-harness.md) can inspect a published instance using each `Stats.Len` under its own lock.

## Behavior

### Eligible fetches

| State after UUID and value checks | Action |
| --- | --- |
| Active pending attempt | Check deadline and shutdown. If still eligible, hold only the first fetch's times and emit nothing yet. |
| Expired attempt still holding a slot | Ignore the fetch. Retain identification until callback or shutdown. |
| Timely acknowledgement with held fetch | Publish the observation once using the original fetch times. Remove the active identity. |
| Timely acknowledgement before fetch | Remove the active identity. A later valid fetch follows the ordinary path. |
| Submission error or expiry | Discard the held observation. Exclude subsequent copies, even after a late success. |
| Timestamp in failed history or covered by its cutoff | Ignore the copy without a second failure. |
| Other valid matching record | Record consumption, including a timely success fetched more than five seconds after sending. |

The five-second limit governs producer delivery. Applying it to fetch age would censor valid high mirror latency and break direct handling of independently supplied matching records.

### Bounded history

After a submitted failure's first callback, store its timestamp in `failedProbeHistory` for that measurement partition. This includes client rejections and expired submissions. Rejected admissions and expired work never submitted need no history.

Use a lazily allocated membership set and minimum heap by timestamp. Keep the newest **8,192** failed timestamps per normal partition or **8,192 × P** in one mirror history. On overflow retire the smallest timestamp and advance a scalar cutoff to the largest retired timestamp. Exact matches and timestamps at or below that cutoff stay excluded. Ignore an insertion already covered. Preserve the cutoff across recovery and reset history only with the monitor lifetime.

This provides bounded storage, expected constant lookup time and no history growth on success. At 10 ms intervals 8,192 consecutive submitted failures span about 82 seconds per source. Ordering by send time protects recent failures from bursts of late callbacks. The conservative cutoff can also suppress extremely delayed valid records sent before retired failures. Keep this tradeoff documented in the README.

### Samples and exports

Use integer milliseconds. A zero duration is a legitimate sample.

| Event | Counter | Values added |
| --- | --- | --- |
| Local rejection, expiry or callback error | `kmon_produce_message_failure_count` once | None |
| First timely successful callback | `kmon_produce_message_count` once | Acknowledgement decision minus actual send |
| Eligible fetch | `kmon_consume_message_count` | Producer-to-broker is broker timestamp minus encoded send. Broker-to-consumer is consume minus broker timestamp. End-to-end is consume minus encoded send. |
| Ignored fetch, duplicate completion or late callback | None | None |

The existing `fetches.EachError` branch increments `ConsumeMessageCount` with the reported partition instead of `ConsumeMessageFailureCount`. Preserve that unrelated behavior. Integration readiness never depends on those shared counters.

`internal/stats.Stats` uses a mutex, an insertion-ordered ring, a running sum and a ranked red-black tree with multiplicities. Expire entries older than the configured window on access and insertion. Percentile rank is the floor of `(count - 1) × percentile / 100`. Empty windows have no average or percentile. Keep the one-second publishing loop for `kmon_producer_ack_quantile`, `kmon_e2e_message_latency_quantile`, `kmon_p2b_message_latency_quantile` and `kmon_b2c_message_latency_quantile`. Empty windows leave previous gauge values in place. Never synthesize error samples.

Retain the README guidance for a running monitor with stable topology. In normal mode a rising produce failure count and flat produce and consume counts on one partition alongside rising peer successes indicate a possible stall. Overload and producer errors can also contribute. Check assignment after reconciliation because a partition number does not identify a stable broker. Mirror aggregation cannot identify the stalled source.
