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

Compare the rate of `kmon_consume_message_count` (eligible observations of this monitor's probes) with `kmon_consume_message_failure_count` (each Kafka fetch error, including repeats). A single poll can report errors and deliver healthy records. Only eligible records add consume successes and latency samples. In ordinary mode, fetch failures use the partition Kafka reports, including `partition="-1"` for a topic-level error.

Overload and producer errors can also raise the produce failure count. Check the current topic assignment to identify the broker because partition numbers can map to different brokers after reconciliation. Mirror mode aggregates successes, failures and latency samples under `partition="0"`, so these metrics cannot isolate the stalled source there.

### How capacity and recovery work

For `P` physical partitions (`P > 0`), the shared producer buffer holds `B = max(10000, P + 1)` records. Each partition can reserve up to `L = min(64, floor((B - 1) / P))` probes, including queued work, blocked submissions and records awaiting callbacks. The spare slot covers the time between a callback returning a reservation and Kafka freeing its buffer slot.

With three partitions, `B = 10000` and `L = 64`. At 10 ms intervals with no callbacks on partition 1, kmon rejects its 65th probe 640 ms after the first. Further probes for that partition fail immediately while the other partitions continue sampling.

Each probe has **five seconds from admission** to receive an acknowledgement, including time spent in the queue. A local rejection, producer error or expiry increments the produce failure count once. A submitted probe keeps its reservation until the first callback, even after expiry. A late callback cannot count as a success or add a second failure. As callbacks resume, ordinary sampling ticks reuse the freed slots automatically with the same monitor and UUID. No restart or replay of missed ticks is needed.

Failed probes add no latency samples. kmon ignores late copies while a failed submission is outstanding. After release, it filters copies using the newest 8,192 failed send timestamps per partition (8,192 × P in one mirror history). When the history overflows, kmon retires the oldest timestamp and ignores records at or below that cutoff, even after recovery. This can also suppress a very delayed valid record.

## Testing

Run these commands from the repository root in the same shell. Use the module's Go toolchain for both Go and Make.

```sh
export GOTOOLCHAIN=go1.23.8
```

### Everyday tests (no Kafka required)

```sh
# Sustained outage and five-slot recovery regressions (no Kafka required)
go test -count=1 -v -run '^(TestProbeOutage|TestFiveSlotOutage)$' ./pkg/kmon

# Unit tests (no Kafka required)
make unit_tests
```

### Full integration suite

**These tests create and delete real topics.** Use only a ready, exclusively owned three-broker `confluentinc/cp-kafka:7.8.0` cluster with reachable advertised listeners and topic creation and deletion enabled. Never use a shared listener or stop someone else's cluster.

For a dedicated repository Compose deployment, run `make start_kafka` before testing. Compose advertises `localhost:10000` through `localhost:10002`. Run `unset KMON_TEST_BROKERS` to use the default seed `localhost:10000`.

For another isolated cluster, set a comma-separated list of advertised `host:port` seeds. Use decimal ports from 1 to 65535 and bracket IPv6 addresses (for example, `[::1]:24000`). An explicitly empty value or malformed entry fails the test. The override affects only tests and requires no source or production configuration changes. A failed connection never falls back to the default.

```sh
# Only for an isolated cluster advertising these ports
export KMON_TEST_BROKERS=localhost:24000,localhost:24001,localhost:24002
```

Confirm responses from all three brokers and an elected controller before testing. For the owned Compose cluster, use the following commands. Use equivalent checks on any other deployment.

```sh
docker compose exec -T kafka1 kafka-broker-api-versions --bootstrap-server kafka1:9092
docker compose exec -T kafka1 kafka-metadata-quorum --bootstrap-server kafka1:9092 describe --status
```

`make all_tests` inherits the broker override and runs formatting, lint, compilation and the full tagged suite. Run it once as an untimed workflow check before measuring.

```sh
make all_tests
```

Each parallel case owns a fresh `kmon-it-<case>-<uuid>` topic per invocation. The mirror case uses its own topic for both clients. Cleanup stops the case's work before deleting its exact topic and checking absence. Never delete by prefix.

#### After every run

Confirm in the verbose output that all ordinary tests and the [five live cases](docs/architecture/kmon/modules/integration-tests.md) passed. Any skip, race report, panic, timeout or nonzero exit invalidates the run. Match each of the five distinct logged topic names to a cleanup confirmation and verify that none appear in a read-only listing on the same cluster.

```sh
# Owned Compose cluster only. Use the equivalent listing on other deployments.
docker compose exec -T kafka1 kafka-topics --bootstrap-server kafka1:9092 --list
```

### Full-binary acceptance

Keep the same cluster running throughout. Apply the [after-run checks](#after-every-run) to `make all_tests` and each binary invocation. Record the host, CPU, OS and architecture (reference platform `darwin/arm64`), Go and lint versions, parallelism, broker setup and readiness. Retain verbose output, exit statuses and cleanup results outside the checkout. Exclude cluster startup, compilation, external listings and teardown from timing.

Build once in a private temporary directory outside the checkout. Run the **timed line three times sequentially** as fresh processes with the same binary, flags and environment.

```sh
export TMPDIR="$(mktemp -d)"
go test -c -tags integration -cover -o "$TMPDIR/kmon.test" ./pkg/kmon

/usr/bin/time -p "$TMPDIR/kmon.test" -test.v -test.count=1 -test.parallel=5 -test.timeout=2m
```

Record all three `real` times in order, including setup, ordinary tests, waits and cleanup. Sort a copy and take the middle value. The **median must be at most 25 seconds**. Keep slow and failed attempts. Never filter tests, use cached results, add case durations or mix builds.

Build the race binary once, then run the **last line twice sequentially** as fresh processes. Record each result separately from the median.

```sh
go test -c -race -tags integration -o "$TMPDIR/kmon-race.test" ./pkg/kmon
"$TMPDIR/kmon-race.test" -test.v -test.count=1 -test.parallel=5 -test.timeout=2m
```

After all checks, use `make stop_kafka` only for a dedicated repository Compose cluster started for this run.

## Kafka Cluster Management

The project includes commands to start and stop a 3-node Kafka cluster using Docker Compose:

```sh
# Start a 3-node Kafka cluster
make start_kafka

# Stop the Kafka cluster
make stop_kafka
```
