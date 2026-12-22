# Kafka clients

## Responsibility

`pkg/clients/kafka.go` constructs Kafka clients. `pkg/kmon/probe_policy.go` defines capacity and the delivery budget. Each monitor has its own producer shared across physical partitions. Topic administration and the separate mirror consumer retain their general settings.

## Interface

`clients.KgoClient` exposes `Produce(ctx, record, callback)`, `PollFetches(ctx)` and `Close()`. A submission can block for buffer space until its context ends. The callback receives a `*kgo.Record` and an error. It may run inline, asynchronously or during close. The client owns the record until completion. Polling must unblock on cancellation or close.

`GetFranzGoClient(cfg, consumeTopics...)` returns a general `*kgo.Client` or an error. `GetProbeClient(cfg, capacity, budget, consumeTopics...)` has the same result with integer capacity and `time.Duration` budget supplied by the monitor. Keep the same values in the producer and publisher.

| Option | Scope |
| --- | --- |
| `SeedBrokers`, `ManualPartitioner`, `ConsumeResetOffset` at end, optional `ConsumeTopics` | Common to both factories |
| `MaxBufferedRecords` | Probe producer only, using the calculated shared capacity |
| `RecordDeliveryTimeout` and `ProduceRequestTimeout` | Probe producer only, both five seconds |
| Idempotence, acknowledgements, automatic flushing, retries and other options | Retain franz-go defaults |

## Interactions

| Owner | Producer or admin | Consumer |
| --- | --- | --- |
| Normal monitor | `GetProbeClient` subscribed to the producer topic | Same client |
| Mirror monitor | `GetProbeClient` with no consume topics | Separate `GetFranzGoClient` subscribed to the configured consumer topic |
| Topic manager | General factory and `kadm.NewClient` | None |
| Integration fixture | Independent case-local general client and `kadm.NewClient` | None |

Propagate client construction errors. If mirror consumer creation fails, close the producer before returning. On shutdown a monitor closes a shared client once or closes both distinct clients once each. `kadm.Client.Close` closes its underlying client. Keep the test admin alive for cleanup even after the manager closes its own admin.

## Behavior

### Capacity

For `P` physical partitions, `B = max(10000, P + 1)` is the shared record capacity. For positive `P` the pending limit per partition is **`L = min(64, floor((B - 1) / P))`**. With zero partitions, skip the division and create no workers or admissions. The private test capacity override must exceed `P` or `newProbePolicy` panics. Use physical partition count even when aggregating mirror metrics.

| Physical partitions | Shared slots | Limit per partition | Maximum reservations |
| --- | ---: | ---: | ---: |
| 3 | 10,000 | 64 | 192 |
| 200 | 10,000 | 49 | 9,800 |
| 10,000 | 10,001 | 1 | 10,000 |
| 3 in the small fake | 5 | 1 | 3 |

At 10 ms intervals without callbacks a three-partition monitor rejects the affected partition's 65th probe 640 ms after the first. At the default 100 ms interval the first five-second deadline precedes the 65th probe. Each callback makes its reservation available for subsequent ticks.

The dedicated producer has at most `P × L` reservations across queues, blocked calls and outstanding callbacks. In pinned franz-go v1.19.5, `finishRecordPromise` in `pkg/kgo/producer.go` decrements the buffered count after a serialized callback returns. One extra slot covers immediate reuse during this overlap. Thus `P × L + 1 ≤ B`. A single stalled partition can tie up at most `L` reservations. A local deadline alone cannot release a submitted record's slot.

### Delivery

The pinned client accepts a nonzero record timeout of at least one second. Its checks can wait for batch processing, retries and a safe point for idempotent writes. Some errors fail multiple records on the affected partition. Request timeout controls the broker request and network overhead can add delay.

The [monitor](monitor.md) enforces its own absolute deadline and passes a cancellable context into `Produce`. Only the submitting partition's worker can block on that call. Do not globally flush, abort, reset the client or requeue a probe on timeout. Completions return capacity even during recovery. If the transport never resolves old records, the affected partition stays bounded and eventually rejects new attempts. When callbacks resume, fresh probes can succeed without restarting the monitor.
