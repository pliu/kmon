# Monitor tests

## Responsibility

Prove progress, bounded work, failure accounting and recovery in the default Kafka-free suite. Test the real batch publisher, workers, deadline handling, callbacks and consume path. Live integration tests supplement this proof. They depend on Kafka topology and wall time and cannot substitute for exact round counts.

## Interface

Keep the tests in package `kmon` alongside `monitor_test.go`. Extend the existing mock or add a separate test-only `clients.KgoClient` implementation. Use `testify/require` in the test goroutine. Report worker observations through synchronized snapshots or channels. Avoid parallel tests that share global Prometheus labels. Take counter baselines and compare deltas, without resetting the registry. Read counters using their metric snapshot interface.

| Test control | Required behavior |
| --- | --- |
| Time | Start at a known instant, advance virtual time explicitly and run due deadline handlers. Allow a notification to be paused to exercise deadline races. Use a lock-safe manual clock. Avoid a sleep per round, including the scheduler sleep in `benbjohnson/clock.Mock.Add`. |
| Shared producer | Enforce one capacity across all partitions. A call at capacity waits for space or context cancellation and records that it blocked. Track accepted records, outstanding counts, maximum occupancy and callback invocations by physical partition. |
| Delivery | Capture immutable record copies and callbacks. Support inline success, error, withholding, blocking inside `Produce`, and explicit late completion. Withholding returns from the call but keeps its buffer slot even after context expiry. Serialize callbacks as franz-go does, outside the fake's state lock. Release the fake's slot once after the first callback. |
| Consumer | Queue real `kgo.Fetches` with copied records and broker timestamps. `PollFetches` waits for data or cancellation. Track processing through an explicit drain barrier, such as entry into the next poll after a known batch. Inject no fetch errors in progress tests. |
| Lifecycle | Expose entered, released, closed and joined signals. Count closes separately on distinct clients. Use bounded real-time watchdogs for deadlock detection only. Register cleanup before starting work. |

## Interactions

Start the publishing helper and consumer loop under a cancellable test context. Drive `publishProbeBatch` directly for deterministic rounds. Exclude warmup from the outage totals. Exercise the full `Start` path separately for warmup and shutdown. Simulate submitted completions before advancing the next round and wait for the healthy fetch batch to be handled. Never wait for the stalled partition's acknowledgement to complete a round.

Keep the existing single-batch tests and adapt their setup to start workers, synchronize record capture and wait for delivery before inspection. Preserve their content checks without assuming partition order. For exact sample counts use a statistics window covering the entire run, such as five minutes. Do not rely on a sliding-window length as the only evidence of progress.

## Behavior

### Sustained outage and recovery

1. Use three physical partitions in normal mode, `B = 10000`, `L = 64`, the production five-second deadline and 10 ms virtual intervals. Withhold every callback for partition **1** from the start. Partitions **0** and **2** receive timely successful callbacks and matching fetches. A block on the middle partition must not prevent the later one being visited.
2. Run exactly **12,000** batches. For the first 64 rounds observe partition 1 entering the fake, then withhold those completions across all deadlines. Check each later local rejection with the admission results. Drive healthy callbacks and fetches in every round. Give healthy records distinct, known durations, for example a broker timestamp at send plus 1 ms, acknowledgement at plus 2 ms and fetch at plus 3 ms.
3. At each multiple of 1,000 through **12,000** compare each healthy partition independently with its preceding snapshot. Require **1,000 new successful sends and 1,000 processed matching records per partition per block** with this deterministic fake. Verify corresponding produce and consume counter deltas, acknowledgement and end-to-end samples, and zero new failures. Check all twelve blocks including rounds 11,001 through 12,000. Cumulative totals alone cannot detect a late stall.
4. Measure maximum reservations including queued, blocked and unacknowledged attempts, plus independent fake occupancy throughout. Partition 1 peaks at 64 in both measurements. Combined client occupancy stays below 10,000 and there are zero waits for shared capacity. Partition 1 has zero successes and zero samples in all four families. Its final failure delta is exactly **11,936 local rejections + 64 expirations = 12,000**. Its 64 physical reservations remain occupied until the client completes them.
5. Restore delivery on the same fake, monitor, context and UUID. Return the old callbacks, mixing late success, errors and a duplicate callback. Feed copies of expired records both before and after these callbacks. Check that no counter or sample changes and all old reservations are freed once. Run another 100 responsive batches. Require exactly 100 fresh acknowledgements and matching consumes for each partition, unchanged failure totals and only expected fresh values for partition 1. Replay an old copy after fresh traffic and recheck.
6. Repeat the capacity regression with **five shared slots**, three partitions and the derived limit of one. Hold the first partition-1 callback and run another 25 rounds before its deadline. The healthy partitions each complete 26 sends and consumes. Verify one held slot, 25 rejections and no full-buffer wait. Advance through the deadline and require one more failure. Complete late and check a new batch succeeds.

### Focused cases

| Case | Evidence required |
| --- | --- |
| Healthy operation | Across repeated batches, verify one record for each partition, topic, UUID, decimal timestamp, counts and all four durations. Keep the existing direct consume and foreign UUID tests. Check malformed timestamps. |
| Deadline boundary | Just before the cutoff succeeds. Equality and later fail even with a paused deadline handler. Test expiry with no callback or subsequent tick. Exercise both orders of timer and callback, repeated callbacks, error and nil recovery callbacks, and permit reuse without corrupting a newer attempt. |
| Rejection and attribution | Use a full local limit and a callback error such as `kgo.ErrMaxBuffered` with the returned partition changed to zero. Check exactly one failure under the original partition per attempt and no success or acknowledgement sample. |
| Early and late records | Fetch before acknowledgement, then succeed or expire. A success uses the saved fetch time. A failure adds nothing. Consume a timely success more than five seconds late. Force failed-history eviction with a small private test bound, insert out of order, then replay retired failures. |
| Mirror | Interleave identical clock readings across sources, reorder callbacks and change destination partitions. Confirm independent physical limits and progress despite one stall. Only label/index zero accumulates successes, failures and latency. A failed mirror copy cannot appear in the aggregate. |
| Blocked submission | Hold a worker inside `Produce` until its context expires. Keep the other partitions progressing. In a separate case pause a worker before dequeue, advance past queued deadlines and resume. Verify one failure each and no submission of expired queued work. |
| Client configuration | Without contacting a cluster, inspect the pinned client's `OptValue` settings for both monitor modes. Verify buffer size, record and request timeouts, shared versus distinct clients, and unchanged general factory defaults. Close constructed clients. |

### Cancellation and race detection

Test cancellation before start, during the three-second warmup, while polling, while a submission is blocked and while timers and callbacks contend. Synchronize on entry to the blocked operations before cancelling. Use context-aware fakes that unblock even if Kafka never replies. Verify `Start` returns promptly without waiting for warmup or the five-second deadline, all workers and loops finish, pending state and timer registrations reach zero, and each owned client closes once in normal and mirror mode. Invoke a saved callback after return and verify no new measurements. Check ordinary shutdown does not manufacture outage failures.

Run `go test -count=1 ./...` and `go test -race -count=1 ./...`. Repeat the focused cancellation and boundary tests under `-race` with `-count=20`. The [overview](../overview.md) lists the other checks and the constraints on the tagged integration suite. Keep the existing live normal, mirror and reconciliation tests intact.
