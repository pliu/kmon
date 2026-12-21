# kmon

A Kafka monitoring tool written in Go to provide insights into Kafka cluster performance and behavior.

## Properties

- **Static Partitions:** Each `Monitor` instance assumes that the set of partitions it finds for a topic at startup is static and will not change throughout its lifetime. The monitor does not currently handle dynamic partition changes.
- **Message Self-Processing:** Each `Monitor` instance only processes messages that it has created. This is verified by checking the UUID in the message key, which is unique to each `Monitor` instance.

## Recognizing a stalled partition

For an already running monitor with stable topology, reachable partitions can continue to make progress during a broker outage. In ordinary mode, compare changes over the same interval in `/metrics`.

- On partition 1, `kmon_produce_message_failure_count{partition="1"}` rises while `kmon_produce_message_count{partition="1"}` and `kmon_consume_message_count{partition="1"}` flatten.
- On healthy peers such as partitions 0 and 2, both `kmon_produce_message_count` and `kmon_consume_message_count` keep increasing.
- When partition 1 recovers, its produce and consume counts start increasing again. Its failure count levels off once failures stop. Old latency quantile gauges can retain their last value when the window empties.

Overload and producer errors also increase the failure counter. Fetch errors can increment the consume count, so check it alongside acknowledgements and latency samples. Check the current topic assignment to identify the broker because partition numbers can map to different brokers after reconciliation. Mirror mode aggregates all partitions under `partition="0"`, so these metrics cannot isolate the stalled source there.

### How capacity and recovery work

For `P` physical partitions (`P > 0`), the shared producer buffer holds `B = max(10000, P + 1)` records. Each partition can reserve up to `L = min(64, floor((B - 1) / P))` probes, including queued work, blocked submissions and records awaiting callbacks. The spare slot covers the time between a callback returning a reservation and Kafka freeing its buffer slot.

With three partitions, `B = 10000` and `L = 64`. At 10 ms intervals with no callbacks on partition 1, kmon rejects its 65th probe 640 ms after the first. Further probes for that partition fail immediately while the other partitions continue sampling.

Each probe has **five seconds from admission** to receive an acknowledgement, including time spent in the queue. A local rejection, producer error or expiry increments the produce failure count once. A submitted probe keeps its reservation until the first callback, even after expiry. A late callback cannot count as a success or add a second failure. As callbacks resume, ordinary sampling ticks reuse the freed slots automatically with the same monitor and UUID. No restart or replay of missed ticks is needed.

Failed probes add no latency samples. kmon ignores late copies while a failed submission is outstanding. After release, it filters copies using the newest 8,192 failed send timestamps per partition (8,192 × P in one mirror history). When the history overflows, kmon retires the oldest timestamp and ignores records at or below that cutoff, even after recovery. This can also suppress a very delayed valid record.

## Testing

```sh
# Sustained outage and five-slot recovery regressions (no Kafka required)
go test -count=1 -v -run '^(TestProbeOutage|TestFiveSlotOutage)$' ./pkg/kmon

# Unit tests (no Kafka required)
make unit_tests

# Full suite – requires Kafka
make all_tests
```

## Kafka Cluster Management

The project includes commands to start and stop a 3-node Kafka cluster using Docker Compose:

```sh
# Start a 3-node Kafka cluster
make start_kafka

# Stop the Kafka cluster
make stop_kafka
```
