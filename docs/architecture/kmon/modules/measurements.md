# Measurements

## Responsibility

The monitor correlates producer outcomes with fetched records. Only a timely acknowledgement contributes to producer latency. A failed probe must never enter a new latency window through a late callback or a Kafka fetch. Keep current measurement units, keys, aggregation and exports.

## Interface

| Boundary | Contract |
| --- | --- |
| Kafka record | Existing producer topic, explicit source partition, monitor UUID bytes as key and a base-10 Unix nanosecond send timestamp as value. Preserve this format in both modes. |
| Producer result | Use the captured source partition, original send time, decision time and error. Store the delivery decision before exposing a sample. |
| `handleConsumedRecord(record, consumeTime)` | Check the UUID and parse the signed 64-bit timestamp as today. Ignore foreign keys and malformed values. The consumer takes one local time for a returned fetch batch. |
| Statistics | Keep `producerAckStats`, `p2bStats`, `b2cStats` and `e2eStats`. Normal mode uses a separate entry for each partition. Mirror mode has only index zero. |
| Prometheus | Keep the process-wide vectors in `pkg/kmon/metrics.go` and their decimal `partition` labels. Gauges also have a `quantile` label of `p50` or `p99`. |

## Interactions

**Physical partition** selects the worker, admission count and reservation to release. **Measurement partition** selects statistics, counters and the lookup for fetched probes. In normal mode these are the same. In mirror mode the measurement partition is always zero, including for produce failures. Mirror copies can land on a different destination partition.

Use the existing UUID and timestamp to match a fetch with the original attempt, scoped to the measurement partition. Make the wire timestamp unique within that scope. Under the monitor lock allocate the current Unix nanoseconds, advancing to one nanosecond past the previous issued value if the clock reading repeats or moves backward. Retain the actual monotonic send instant separately for acknowledgement duration. The correction preserves the decimal format and avoids ambiguity when two source partitions share a mirror label. A wall-clock step can still distort wall-time measurements.

Before calling Kafka, install the attempt under that timestamp. Finalize its outcome and remove or invalidate the lookup atomically with respect to fetches. The consumer only retains the two times needed for a pending observation, never a client-owned record or fetch buffer.

## Behavior

### Fetch eligibility

| State after UUID and timestamp checks | Action |
| --- | --- |
| Active attempt waiting for a callback | If the deadline has passed, settle expiry. Otherwise hold the first fetch's broker and consume times without changing any metric. |
| Expired attempt still holding a slot | Ignore the fetch. This lookup stays live until the first callback or shutdown. |
| Timely acknowledgement with a held fetch | Publish that observation once using the original fetch times. Remove the active lookup. |
| Timely acknowledgement before fetch | Remove the active lookup. A later ordinary matching fetch follows the existing measurement path. |
| Producer failure or expiry | Discard any held observation. Keep the failed identity excluded, including when a later callback reports success. |
| Failed identity already retired from the active set | Ignore any copy. Do not increment a second failure. |
| Other valid record for this instance | Preserve the current consume behavior, including records acknowledged promptly but consumed more than five seconds later. |

The deadline governs **producer delivery**. Applying an unconditional five-second age filter to fetches would erase valid high mirror latency. The existing direct consumer tests also supply valid matching records independently of a producer.

### Bounded memory for late copies

For each measurement partition keep the timestamps of **submitted failures** after their reservations are released. This includes client rejections and expired submissions. An attempt still awaiting a callback remains identifiable in the active set. Local rejections and expired work never submitted to Kafka need no history.

Use a lazily allocated membership set with a minimum heap ordered by send timestamp. Keep the newest **8,192 failed timestamps per source partition** in normal mode and **8,192 × P** in the single mirror set. Insertion beyond the bound retires the smallest timestamp and advances a scalar cutoff to the largest retired timestamp. Ignore records at or below that cutoff as well as exact matches. A late failure already covered by the cutoff needs no entry. Never clear the cutoff on recovery. Reset this state only with the UUID.

This limits history to actual failures and takes constant expected lookup time. At 10 ms sampling, 8,192 consecutive submitted failures span about 82 seconds per partition. Local drops during a stall cost no history. Ordering by send time prevents a burst of very late callbacks from evicting newer failures. The conservative cutoff can also suppress an extremely delayed successful record sent before discarded failure history in the same measurement partition. Document this tradeoff in the README. With no failed submissions there is no cutoff and no history growth.

### Metrics and values

| Event | Existing counter increment | Samples in integer milliseconds |
| --- | --- | --- |
| Rejection, expiry or callback error | `kmon_produce_message_failure_count` once for the attempt | None |
| First timely successful callback | `kmon_produce_message_count` once | Acknowledgement time minus actual send time |
| Eligible matching fetch | `kmon_consume_message_count` | End-to-end is consume minus encoded send time. Producer-to-broker is record timestamp minus encoded send time. Broker-to-consumer is consume minus record timestamp. |
| Ignored fetch, duplicate completion or late callback | None | None |

The producer and consumer success counters describe different events. The current `fetches.EachError` branch also increments `ConsumeMessageCount` instead of `ConsumeMessageFailureCount`. Leave this unrelated behavior as it is. Outage verification must count real records and inspect samples independently of that counter.

`internal/stats.Stats` is already mutex-protected. It stores insertion order in the ring and ranks in the red-black tree, expires values older than the configured window and uses the floor of `(count - 1) × percentile / 100`. Keep the one-second publishing loop, the `kmon_producer_ack_quantile` gauge and `kmon_e2e_message_latency_quantile`, `kmon_p2b_message_latency_quantile` and `kmon_b2c_message_latency_quantile` gauges. An empty window still leaves the previous gauge value. No synthetic high latency, zero or error sample is written for a failed probe.
