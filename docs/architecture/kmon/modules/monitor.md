# Monitor

## Responsibility

`pkg/kmon.Monitor` owns one fixed set of physical partitions. Keep the ticker independent of Kafka, bound all pending work per partition and decide each probe's outcome once. Use private helpers in `pkg/kmon` for dispatch and delivery state. No service-wide queue or broker-specific client is needed.

## Interface

Preserve the exported constructors and `Start(ctx)`. `NewMonitorFromConfig(cfg, partitions)` selects clients and a UUID. `NewMonitorWithClients` continues to accept the producer, topic, consumer, UUID, partition count, sample period, statistics window and mirror flag. Both initialize the same policy and partition state. Injected clients must honor context cancellation and support the specified shared capacity. The small-buffer test uses the private capacity override described in [Kafka clients](kafka.md).

| Private operation | Contract |
| --- | --- |
| Start publishing with a context | Initialize the per-partition workers once before the first batch. Return a stop-and-join operation for the owner. Unit tests can run this lifecycle without real tickers. |
| `publishProbeBatch(ctx)` | Visit physical partitions `0` through `P - 1` once, unless cancelled. Return after admission decisions, without waiting for submission or acknowledgement. |
| `publishProbe(ctx, partition)` | Try to reserve one slot and enqueue one attempt. A full partition records a rejection immediately. |
| Worker for a physical partition | Take attempts in order. Submit eligible records to `Produce` and proceed when the call returns, without waiting for the callback. |
| Completion, deadline and consume handlers | Share the same synchronized attempt state. Each invocation can decide an outcome or observe an existing decision. |

Use an internal time source for current time and scheduling deadline notifications. Production uses Go time with its monotonic component, a child context with the absolute deadline and `context.AfterFunc`. A test time source must support synchronous virtual advance and controlled deadline notification. Keep the exported construction API unchanged.

## Interactions

```mermaid
flowchart TD
    T[Partition visit] -->|full| R[Reject once]
    T -->|reserve| Q[Queued]
    Q -->|still live| K[Submitted]
    Q -->|expired before call| U[Fail and release]
    K -->|timely callback| C[Decide and release]
    K -->|deadline| H[Fail and hold slot]
    H -->|late callback| L[Release only]
```

Each partition owns a FIFO channel with capacity `L` and a single worker. One reservation covers the attempt across all stages. The FIFO never adds another `L` slots to the bound. Count an attempt from reservation through its first callback, including time blocked inside `Produce`. An expired queued item still occupies its reservation until removed. There is no waiting list behind the FIFO.

A short monitor mutex protects admission counts, outstanding attempt identities, completion flags and the [consumer correlation state](measurements.md). Keep critical sections free of Kafka calls, blocking channel operations, waits, client closes and timer joins. Serialize metric decisions under the lock and use the existing thread-safe counters and `Stats` for their updates. Make shutdown wait for any committed updates before returning. Avoid per-probe waiting goroutines, polling scans of historical attempts and per-rejection logs.

## Behavior

### Starting and sampling

1. Initialize workers before warmup. A pre-cancelled context skips publication. Otherwise keep the initial batch and the existing three-second warmup, replacing the sleep with a timer selectable against cancellation. Deadlines operate during warmup.
2. After warmup start the consumer, one-second quantile loop and ordinary sample ticker. Keep the existing tick semantics. There is no catch-up for dropped ticks.
3. Check cancellation before each admission. At capacity, increment the affected failure counter once with no record allocation, timer or client call. Otherwise reserve a slot, set the deadline to admission time plus **five seconds**, register the attempt and its cancellation hook, then enqueue without waiting. Register before exposing work to another goroutine. A failed enqueue rolls back its reservation and notification and follows the rejection rule. A shutdown that prevents admission creates no attempt.
4. The worker checks the attempt again when dequeuing. Discard already cancelled or expired work without calling Kafka. For a live attempt capture the actual send time immediately before submission. Create the record and register its identity before entering `Produce`, which may complete inline. The original deadline still includes any queue delay. Never resubmit a failed or expired attempt.

### One decision, one release

An attempt carries its immutable target partition, admission deadline, child context and cancellation controls, optional send time and wire identity, optional early fetch timestamps, delivery outcome and a separate reservation flag. The callback captures the attempt itself. Never use a returned record's partition to choose the counter or release a slot. A pre-buffer failure in franz-go can replace it with zero.

| Event while running | Delivery decision | Reservation |
| --- | --- | --- |
| Admission rejected | Increment failure once immediately | None retained |
| Deadline reached before submission | Increment failure once and prevent submission | Release when removed from the FIFO |
| First callback has an error before deadline | Increment failure once | Release |
| First callback succeeds strictly before deadline | Increment produce success once and add one acknowledgement duration | Release |
| Submitted attempt reaches deadline with no callback | Increment failure once, invalidate its measurement and cancel its context | Retain through callback |
| First callback at or after deadline | Record expiry if undecided, even on a nil error | Release once |
| Repeated callback or notification after decision | No counter or sample change | Never release twice |

Use the same transition for every deadline observation, including a callback racing a delayed timer. Compare the current monotonic time with the absolute deadline at the decision point. Equality is expired. Do not match callbacks by a reusable slot number.

Every handler checks the monitor context as well as the stopping flag under the lock. The parent can be cancelled before the sampler sees it. If so, use the shutdown rule below even if a client error or child notification gets there first. An individual probe's deadline never cancels its parent. Stop its hook and cancel its child context after a terminal decision. A notification caused by cleanup cannot change a completed outcome. Track each hook before registration. If stopping the hook succeeds, retire that registration immediately. Otherwise the handler retires it on exit. Join registrations only after stopping admission.

A failed submission invalidates any early consumption. For an expired submission whose client callback has yet to arrive, leave its identity in the bounded outstanding set so a late fetch is ignored. Record the failed identity on removal as specified in [Measurements](measurements.md). As soon as Kafka starts completing old attempts, the freed slots are available on ordinary ticks. A late successful callback for a timed-out attempt only releases space.

### Stopping

The context belongs to one monitor. Cancellation during warmup, sampling, polling or a blocked submission follows the same teardown.

1. Stop admission and tickers, mark the monitor stopping under the state lock and cancel its child work. If a pending attempt has already reached its deadline, count it as expired once. Abandon other unfinished attempts as shutdown work without recording broker failures. Preserve all earlier decisions.
2. Workers and the consumer use the cancelled context to leave queue waits, `Produce` and `PollFetches`. Check cancellation before handling a dequeued item or a poll result. Stop the quantile loop. Join the workers and loops, discard remaining queued items, and stop or join deadline handlers. Keep locks free while waiting.
3. Close each distinct owned client once. Do not wait for withheld callbacks before closing. Closing can itself trigger callbacks. Guard the stopping state so such callbacks cannot publish metrics or operate on a reused reservation.
4. Clear residual bookkeeping for that monitor after close, including any attempt a fake never completed. Return from `Start` with no active monitor work. A callback invoked even later must be harmless. A new monitor has separate state and requires no cooperation from the previous one.
