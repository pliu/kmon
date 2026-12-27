# Monitor

## Responsibility

A `pkg/kmon.Monitor` owns one UUID, a fixed number of physical partitions, its clients, workers, correlation history and statistic windows. It admits probes without waiting for Kafka and resolves delivery separately for each attempt. It also reports how long its oldest reservation has waited (item 1) and how many scheduled batches it missed (item 2). Topic identity changes are handled by the [service](service.md) and [consumer](fetch-recovery.md).

## Interface

`NewMonitorFromConfig(cfg, partitions)` first validates the [configuration](process.md#configuration-contract), including the source topic even in mirror mode. It builds the [clients](kafka.md), chooses a UUID with `uuid.NewString` and converts the sampling period and statistics window to durations. `NewMonitorWithClients` accepts producer, producer topic, consumer, UUID, physical count, period, window and mirror flag. The private `newMonitorWithClients` also accepts the capacity override. Keep the public signatures. Supply private recovery dependencies before launch. An injected client need only honor the existing cancellation and capacity contract.

| Operation | Contract |
| --- | --- |
| `Start(ctx)` | Single use. Own startup, sampling, consumption, quantile updates and teardown. |
| `startPublishing(parent)` | Initialize [freshness gauges](measurements.md#consumption-freshness) per measurement index before launching one worker per physical partition. Return the stop and join operation also used by deterministic tests. |
| `publishProbeBatch(ctx)` | Visit 0 through P - 1 once each while live, including a partition confirmed offline at installation. Return when admission decisions are complete. |
| `publishProbe(ctx, partition)` | Reserve and enqueue one attempt or reject it immediately. |
| `publishLoop`, `submitProbe` | Dequeue in order. Submit live records and continue as soon as the call returns. |
| `checkProbeLocked`, `finishProbeLocked`, `completeProbe`, `releaseLocked` | Decide cancellation, deadline and completion and independently return the original reservation. |
| `consumeLoop`, `updateQuantilesLoop` | One consumer and one one-second export loop, both joined before the final client close. |
| `probeAgeLoop(ctx)`, `oldestProbeAges() []time.Duration` | New in `publisher.go`. Refresh the [oldest outstanding age](#oldest-outstanding-probe) once a second, one value per measurement index. |
| `sampleSchedule.observe(tick time.Time) int64` | New in `sampling.go`. Return the batches missed since the previous tick. See the [sampling schedule](#sampling-schedule). |

Keep the `monitorClock` operations for current time, warmup timer, quantile ticker and deadline scheduling. Add `ageTicker` and `sampleTicker` with the same signature as `quantileTicker`, `func(time.Duration) (<-chan time.Time, func())`. All three default to one shared helper around `time.NewTicker`. They stay separate fields so a test can control each loop alone. Production uses monotonic Go time, `time.NewTimer`, `context.WithDeadline` and `context.AfterFunc`. Use a separate cancellable wait for poll backoff. Tests can control each without changing production durations.

## Interactions

```mermaid
flowchart TD
    V[Partition visit] -->|full| F[Reject once]
    V -->|reserve| Q[Queued]
    Q -->|live| S[Submitted]
    Q -->|expired| E[Fail and release on removal]
    S -->|first timely callback| C[Decide and release]
    S -->|expiry| H[Fail and hold slot]
    H -->|first late callback| R[Release only]
```

The age refresh reads the same reservations without changing them. It counts all four waiting states above: queued, blocked in Produce, submitted and expired but still held.

Each `partitionPublisher` has a FIFO channel of capacity L, a pending set keyed by attempt pointer and a single worker. One reservation covers the queue, time blocked in Produce and the first callback. Expired queued work retains its slot until removed.

`Monitor.mu` protects stopping, reservations, decisions and [correlation](measurements.md). Each statistic has its own lock. Keep Kafka calls, waits, joins, logging and client closes outside the monitor lock. The consumer alone manages polling, backoff and any replacement of a separate mirror client. The UUID, partition count, mode, producer and map membership stay immutable.

## Behavior

### Startup and periodic publication

1. Start publishing. For a pre-cancelled parent skip the batch and proceed to teardown. Otherwise register `probeAgeLoop` with `work` and launch it, issue one initial batch, then wait for the **three-second warmup** or cancellation. Deadline processing continues during warmup. Check cancellation again before starting loops.
2. Launch the consumer, quantile loop and sample ticker. Publish a new batch on every observed tick and account for skipped ones with the [sampling schedule](#sampling-schedule). Never replay missed ticks. A consumer pause or early manager check does not hold the sampler.
3. Check cancellation at each admission. At capacity count one produce failure and allocate no record, timer or submission. Otherwise reserve under the lock, record `admittedAt` and a deadline of admission plus **five seconds** from the same clock read, track the attempt and install its cancellation hook before making it available. Enqueue without blocking. A failed enqueue counts one failure and releases the slot and hook.
4. Recheck eligibility at dequeue. Skip expired or abandoned work and return its reservation. For live work register the actual send instant and unique wire timestamp under the lock, then submit the UUID key and decimal value using the attempt context. Queue time counts toward the deadline. The callback captures the attempt and may run before Produce returns.

### Oldest outstanding probe

Item 1 measures age from admission to now for every attempt still in a partition's `pending` set. An attempt leaves that set only in `releaseLocked`, so an expired submission keeps aging until its first callback. A locally rejected probe never holds a reservation and has no age.

1. Add an immutable `admittedAt time.Time` to `probeAttempt`. Set it once in `publishProbe`.
2. On each tick, visit the physical partitions in order. For each one take `Monitor.mu`, read the clock, scan its `pending` set for the largest age and release the lock. Clamp a negative age to zero.
3. Merge the results by `measurementPartition`, keeping the maximum. Ordinary mode has one value per partition. Mirror mode has one value at index zero, covering every source partition. Size the result from the immutable `producerAckStats` map.
4. If the monitor is stopping, discard the pass. Otherwise hand all values to the [guarded commit](monitor-lifecycle.md#outstanding-age).

A partition holds at most 64 reservations and the whole monitor fewer than `B`, so a pass is bounded and holds the lock for one partition at a time. Scanning adds no work to admission or callbacks. Do not add an ordered list, heap or per-probe metric to avoid it. The pass makes no Kafka call.

Refresh once a second from startup, independently of the quantile loop, which starts only after warmup. A held probe therefore shows over 1 s by the third second and over 10 s by the twelfth. When capacity drains, the next complete refresh reports the next oldest reservation, or zero.

### Sampling schedule

Item 2 counts batches the local sampler could not start. These units appear in the metrics and the README.

| Term | Meaning |
| --- | --- |
| Batch interval | One period of the sample ticker, `sampleFrequencyMs` long |
| Delivered batch | A tick whose batch finished admission for all P physical partitions |
| Missed batch | An interval that got no batch. Its P probes were never attempted. |
| Probe | One admission attempt on one partition. A batch contains P of them, each admitted or counted as `local_rejection`. |

Go's ticker drops ticks that nobody receives, but it keeps to its original grid and delivers each tick with its scheduled time. Compare those times, which carry monotonic readings. Do not use the time the loop woke up: two late ticks handled together would look like a gap.

`sampleSchedule` belongs to the sampling goroutine and holds the period, the first tick as `origin` and `accounted`, the number of the last interval covered.

1. The first tick sets `origin`, leaves `accounted` at 0 and returns 0.
2. For each later tick, `slot` is `(tick - origin) / period` rounded to the nearest whole interval. Round with the remainder so a very long period cannot overflow.
3. Return `max(0, slot - accounted - 1)`, then set `accounted` to `max(slot, accounted + 1)`.

For a 100 ms period, a tick 2.1 s after the previous one has slot 21 and returns 20. Rounding absorbs jitter below half a period. Counting from `accounted` keeps delivered plus missed equal to the elapsed intervals even if a tick is stamped late.

In `Start`, handle a tick in this order. If the context is done, continue to the shutdown case without counting. Add the missed count when it is above zero. Run `publishProbeBatch`. If the context is still live, add one delivered batch.

The initial batch is unscheduled and counts as neither. The schedule begins with the first tick after warmup and ends with the last tick observed, so warmup, shutdown and the gap before a replacement add nothing. Each monitor has its own schedule. A full partition or rejected enqueue still belongs to a delivered batch and keeps its existing cause.

A paused process or an overloaded scheduler shows up as missed batches. Host suspend may not, because the monotonic clock can stop with the host.

### Failure classification

The accounting lives at the existing decisions in `publisher.go`. Pass a private, fixed cause alongside the failed outcome to `finishProbeLocked` and on to `recordProduceFailure(target, cause)`. The reservation check calls the same recorder directly. Require exactly one valid cause for failure and none for success or abandonment. Keep `probeFailed` as the outcome so `unregister` and failed history keep working. Do not infer cause from the callback error string or the state at release.

* A full reservation set or rejected nonblocking enqueue is `local_rejection`. Neither reaches Produce. Preserve the enqueue cleanup and the allocation-free capacity decision with respect to probe state.
* A due deadline detected by the hook, dequeue, fetch, callback or stop is `expiration`. A late callback reporting an error still loses to expiry. A pending attempt cancelled before it is due is abandoned.
* A first non-nil callback error while live and strictly before the deadline is `callback_error`, including an inline rejection from the Kafka client or a client-reported timeout. Preserve the captured target regardless of returned record contents.

The [two counter increments](measurements.md#produce-failure-causes) belong to the original terminal decision under `Monitor.mu`. Keep the hook, release, failed history and duplicate suppression separate from counting. The [capacity policy](kafka.md#producer-limits) and time budget do not change.

### One decision and one release

A `probeAttempt` stores its original target, admission time, deadline, child context, cancel and hook controls, actual send time, wire timestamp, optional early fetch times, outcome and separate released flag. Use the captured physical target even if a rejected record returns with partition zero.

| Event | Measurement decision | Reservation |
| --- | --- | --- |
| Local rejection | One produce failure | None retained |
| Expired before submission | One failure and no Kafka call | Release on removal |
| Callback error before deadline | One failure | Release |
| Success strictly before deadline | One success and an acknowledgement sample. Accept any eligible held fetch. | Release |
| Submitted attempt expires | One failure. Discard held observation and cancel the attempt. | Hold through first callback or teardown |
| First callback at or after deadline | Count expiry if still pending, including a nil callback error | Release once |
| Duplicate callback or late notification | Preserve earlier decision | No further release |

Read time under the lock. Equality is expiry even if the timer handler ran late. An already due deadline takes precedence over shutdown. Check both parent cancellation and stopping because callbacks can beat sampler teardown. Individual child deadlines never cancel the parent.

Stop the hook and cancel its child on a terminal decision. Register work before scheduling. A successfully stopped hook retires its registration immediately. A running handler retires its own on return. Avoid an extra waiting goroutine per attempt. Keep an expired submission's active identity until its first callback, then retain its timestamp in failed history. Subsequent ticks reuse freed slots under the same UUID.

### Stop

Stop admission and tickers, mark stopping under the lock and settle all pending work. Count already due expirations once and abandon other unfinished attempts without fabricating failures. Cancel child work and [retire all owned gauges](monitor-lifecycle.md) before waiting for workers. Workers leave waits and blocked calls through their contexts. Consumer cancellation interrupts polling and backoff. Join workers, deadline handlers, consumer, quantile loop and age loop without the state lock.

Close the producer once and any distinct remaining consumer once after the join. Do not wait for withheld callbacks before close. A callback during close or after return sees stopping and cannot change measurements or release reused slots. Clear publishers, queues, correlations and parent bookkeeping under the lock. Retain the immutable identity and statistics map structure for safe observation. A replacement has its own state.
