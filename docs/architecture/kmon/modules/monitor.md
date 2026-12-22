# Monitor

## Responsibility

`pkg/kmon.Monitor` owns a fixed set of physical partitions, a UUID, clients, workers, pending probes, correlation history and statistics. Keep the sampler independent of Kafka calls. Limit unfinished work per partition and make one delivery decision for each admitted attempt.

## Interface

`NewMonitorFromConfig(cfg, partitions)` selects [clients](kafka.md), allocates a UUID with `uuid.NewString` and converts the configured interval and window to durations. `NewMonitorWithClients` accepts producer, topic, consumer, UUID, partition count, sample period, statistics window and mirror flag. Both initialize the same private state. `newMonitorWithClients` additionally accepts a test capacity. Injected clients must honor cancellation and the shared capacity contract.

| Operation | Contract |
| --- | --- |
| `Start(ctx)` | Single use. Run the initial batch, warmup and periodic work, then return after monitor teardown. |
| `startPublishing(parent)` | Initialize one worker per partition before the first batch. Return a stop-and-join operation. Kafka-free tests may use this lifecycle directly. |
| `publishProbeBatch(ctx)` | Visit each physical partition from zero through `P - 1` once unless cancelled. Return after admission decisions. |
| `publishProbe(ctx, partition)` | Reserve space and enqueue one attempt or count an immediate rejection. |
| `publishLoop` and `submitProbe` | Take attempts in order, submit live records to `Produce` and continue when the call returns. No wait for an asynchronous callback. |
| `checkProbeLocked`, `finishProbeLocked`, `completeProbe` and `releaseLocked` | Resolve expiry, cancellation, callback results and capacity independently for the original attempt. |

`monitorClock` supplies `now`, `warmupTimer` and `schedule`. Production uses Go time with its monotonic component, `time.NewTimer`, `context.WithDeadline` and `context.AfterFunc`. Controlled clocks are confined to the Kafka-free tests.

## Interactions

```mermaid
flowchart TD
    T[Partition visit] -->|full| R[Reject once]
    T -->|reserve| Q[Queued]
    Q -->|live| K[Submitted]
    Q -->|expired| U[Fail and release on removal]
    K -->|timely callback| C[Decide and release]
    K -->|deadline| H[Fail and hold slot]
    H -->|late callback| L[Release only]
```

Each `partitionPublisher` has one FIFO channel of capacity `L`, one worker and a pending set keyed by attempt pointer. One reservation spans queueing, submission and the first callback. An expired queued item occupies its reservation until removed. There is no extra waiting list.

`Monitor.mu` protects pending state, attempt transitions, stopping and [measurement correlation](measurements.md). Keep Kafka calls, blocking channel operations, client closes and joins outside it. Serialize sample and counter decisions inside it. Each statistics object has its own mutex. Publishing the monitor itself belongs to [KMon](service.md). The two synchronization boundaries serve different lifetimes.

## Behavior

### Start and sampling

1. Start the publishing lifecycle. On pre-cancellation skip publication and tear down. Otherwise issue the initial batch and wait on the **three-second warmup timer** or context cancellation. Deadline processing remains live throughout warmup.
2. After warmup start the consumer, one-second quantile loop and normal sample ticker. Do not replay missed ticks. Integration tests use these real timers.
3. Check cancellation before each admission. At capacity increment the affected failure counter once, with no record, timer or Kafka call. Otherwise reserve under the monitor lock, set the absolute deadline to admission plus **five seconds**, track the attempt and install its cancellation hook before exposing it to the worker. Enqueue without blocking. A failed enqueue records one failure and releases the reservation and notification.
4. Recheck at dequeue. Skip expired or abandoned work and release its reservation. For a live attempt record the actual send instant, register its wire identity under the lock and prepare the UUID key and decimal value before `Produce`. The original deadline includes queue delay. The callback captures the attempt itself and can run before `Produce` returns.

### One decision and one release

`probeAttempt` holds the original physical target, deadline, child context and stop controls, send time, wire timestamp, optional early fetch times, outcome and a distinct released flag. Use the captured target for attribution and release. A client error before buffering can change the returned partition to zero.

| Event | Decision | Reservation |
| --- | --- | --- |
| Local rejection | One produce failure | None retained |
| Expiry before submission | One failure, prevent submission | Release on removal |
| First callback error before deadline | One failure | Release |
| First success strictly before deadline | One produce success and acknowledgement duration | Release |
| Submitted probe expires without callback | One failure, discard any held observation and cancel its context | Hold until callback or teardown |
| First callback at or after deadline | Count expiry if still pending, even for a nil error | Release once |
| Duplicate callback or late notification | No additional sample or counter | No second release |

Check current time at the decision under the lock. Equality with the deadline is expiry even with a delayed handler. Check parent cancellation as well as stopping, since a callback can precede sampler teardown. Expiry already reached takes precedence. An individual child deadline never cancels the parent.

Stop the hook and cancel its child after a terminal decision. Register work before scheduling. If the hook stops before running, retire that work immediately. Otherwise the handler retires it on exit. Join only after admission stops. Avoid a waiting goroutine per attempt, historical scans and logging every rejection.

Failed submissions lose any held fetch. An expired submitted identity remains active until its first callback, then enters bounded [failed history](measurements.md). A late success can only free space. Subsequent ticks reuse it under the same monitor UUID.

### Stop

1. Stop admission and tickers, set stopping under the lock and resolve pending attempts. Count any already due expiry once. Mark other unfinished attempts abandoned without fabricating broker failures. Preserve earlier decisions.
2. Cancel child work. Workers and the consumer use cancelled contexts to leave queue waits, `Produce` and `PollFetches`. Check cancellation before submitting a dequeued item or handling a poll. Join workers, deadline handlers, consumer and quantile loop without holding the state lock.
3. Close each distinct owned client once, without waiting for withheld callbacks first. A close can itself invoke callbacks. Stopping prevents these from adding measurements or releasing reused slots.
4. Clear residual publishers, queues, measurements and parent bookkeeping under the lock. The UUID and statistics maps remain immutable in structure. A callback arriving after return is harmless. A replacement owns entirely separate state.
