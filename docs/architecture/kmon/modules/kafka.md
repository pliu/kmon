# Kafka clients

## Responsibility

`pkg/clients/kafka.go` builds the shared Kafka transport used by a monitor. Limit the amount of unfinished probe work admitted to this producer. Keep administrative requests and the separate mirror consumer on their existing settings.

## Interface

Keep `clients.KgoClient` unchanged. It exposes `Produce(ctx, record, callback)`, `PollFetches(ctx)` and `Close()`. A submission can block pending buffer space until its context ends. Its callback receives a `*kgo.Record` and an error. Allow inline completion, asynchronous completion and completion during close. The record belongs to the client until completion. A consumer poll must unblock on cancellation or close.

Keep `GetFranzGoClient(cfg, consumeTopics...)` for current general use. Factor out the common options and add a producer-specific factory in `pkg/clients` named `GetProbeClient`. It accepts a Kafka configuration, the shared record capacity as an integer, the delivery budget as a `time.Duration` and variadic consume topics. Both factories return a `*kgo.Client` and an error.

| Option | Use |
| --- | --- |
| `SeedBrokers`, `ManualPartitioner`, `ConsumeResetOffset` at end, optional `ConsumeTopics` | Both factories, unchanged |
| `MaxBufferedRecords` | Probe producer only, set to the capacity calculated below |
| `RecordDeliveryTimeout` and `ProduceRequestTimeout` | Probe producer only, both set to the monitor's five-second budget |
| Idempotence, acknowledgements, automatic flushing, retries and other settings | Retain franz-go defaults |

Keep a single definition of the production policy in `pkg/kmon`. Pass the calculated values to the factory and the same values to the publisher. Tests may supply a smaller shared capacity through a private construction helper.

## Interactions

| Mode | Producer | Consumer |
| --- | --- | --- |
| Normal | `GetProbeClient` with the producer monitoring topic in the consume list | Same client |
| Mirror | `GetProbeClient` with no consume topics | Separate `GetFranzGoClient` for the consumer cluster and topic |
| Topic management | General factory, no probe options | No monitor consumer |

Propagate construction errors unchanged. If the mirror consumer fails to initialize, close the producer before returning. A started monitor closes a shared client once, or closes both distinct clients once each.

## Behavior

### Capacity

For `P` physical partitions, use a shared record limit `B = max(10000, P + 1)`. For positive `P` the pending limit for each partition is **`L = min(64, floor((B - 1) / P))`**. A monitor with zero partitions has no workers or admissions. Skip the division in that case. A supplied test capacity must allow at least one slot per partition and one spare. Use the physical count in both modes.

| Physical partitions | Shared slots | Limit per partition | Maximum issued or queued across partitions |
| --- | ---: | ---: | ---: |
| 3 | 10,000 | 64 | 192 |
| 200 | 10,000 | 49 | 9,800 |
| 3 in the small fake | 5 | 1 | 3 |

The upper bound of 64 permits 640 ms of unanswered 10 ms ticks before rejecting the next probe. At the default 100 ms interval, the first five-second deadline comes before 64 admissions. Fast callbacks reuse their slots on subsequent ticks. The formula also keeps at least one slot per partition for large clusters.

The client is dedicated to this monitor's probes. At most `P × L` reservations exist, including records queued locally, calls in progress and outstanding callbacks. franz-go v1.19.5 serializes promises and decrements its buffered count **after** returning from each promise (`producer.go`, `finishRecordPromise`). The spare slot covers this overlap. Even if the local reservation is reused during that instant, the client needs at most `P × L + 1 ≤ B` slots. A partition with no callbacks holds at most `L`. An application timeout alone never releases a submitted record's reservation.

### Delivery semantics

The repository pins franz-go v1.19.5. Its `config.go` permits a nonzero record timeout of at least one second. Delivery timeout checks can wait for batch processing, retries and a safe point for idempotent writes. Some errors fail multiple buffered records of the same partition. Request timeout controls the broker request and network overhead can lengthen the wait. Neither setting alone ensures a failure is reported after five seconds.

The [monitor](monitor.md) enforces the deadline independently and passes a cancellable deadline context into `Produce`. Keep the existing callback API with one submitting worker per partition. Calls waiting for Kafka can hold up only their own worker. Use no global flush, abort, client reset or retry loop on timeout. An eventual callback for each submitted record returns its capacity, including during recovery. A transport that never resolves its old records will keep that partition bounded and rejecting. Restoration in the fake must resume transport completions just as a responding broker does.
