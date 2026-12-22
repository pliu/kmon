# Monitor lifecycle and gauge ownership

## Responsibility

Revoke a monitor's ability to set or delete latency gauges before completing withdrawal. Clear its published pairs even if no successor starts. Apply the same cleanup to a standalone `Monitor.Start` and to root cancellation, which can stop a monitor without a change callback. Keep the manager free to install the next monitor while the old clients close.

## Interface

Keep `KMon.currentMonitor()`, both reconciliation callback signatures, monitor constructors and `Monitor.Start(ctx)` unchanged. Introduce the following private state and operations in `pkg/kmon`.

| Element | Contract |
| --- | --- |
| Gauge ownership in `metrics.go` | One mutex beside the process-wide vectors protects a map from (gauge vector pointer, decimal partition) to the `*Monitor` that last published that pair. One entry covers both quantiles. |
| `Monitor.quantilesRetired` in `monitor.go` | Initially false, protected by the same mutex. Retirement is permanent for this single-use object. Construction, startup and ticker creation never claim labels or clear this flag. |
| `commitQuantiles` on the monitor | Take context, vector, label, ordered percentile values and availability. Serialize eligibility, any pair mutation and owner bookkeeping together. |
| `retireQuantiles()` on the monitor | Synchronously disable all future gauge mutations by this monitor and remove its remaining pairs. Safe to repeat and safe before the first refresh. |

Use pointer identity internally. A partition number, Kafka topic ID, UUID string or child context alone cannot provide mutual exclusion. There is no new Prometheus label. A missing owner means kmon has no published pair to remove.

## Interactions

```mermaid
sequenceDiagram
    participant A as Old monitor
    participant K as KMon
    participant G as Gauge owner map
    participant B as New monitor
    A->>G: Publish pairs
    K->>G: Retire A and delete its pairs
    G-->>K: Cleanup complete
    K->>A: Withdraw pointer and cancel
    K->>B: Install and launch
    B->>G: Publish fresh pairs after warmup
    A->>G: Late refresh or stop ignored
```

**Managed withdrawal.** `TopicManager.reconcileMu` already serializes the callbacks. In `KMon.changeDetectedCallback` load the outgoing pointer while it is still available. If present, call its retirement operation before storing nil in the atomic pointer. Then cancel the old child if present and clear `monitorCancelFunc` as today. No successor can install during this callback. A reader observing the withdrawal to nil can rely on cleanup having completed. Initial provisioning with no old monitor is harmless. No client join or Kafka operation is part of retirement.

**Installation.** Preserve `doneReconcilingCallback` construction and fatal error handling, incident wiring, child context, wait group registration, prelaunch observer, atomic publication and asynchronous `Start` on the captured pointer. A monitor withdrawn before its goroutine starts stays retired. There is no initial clearing pass that could erase another instance's values.

**Stop without withdrawal.** `Monitor.Start` already defers the stop closure returned by `startPublishing` in `publisher.go`. Call `retireQuantiles` there after dropping `Monitor.mu` and cancelling child work, before `m.work.Wait()` and client close. This covers early exits, active polling and root shutdown. Preserve deadline settlement, joins, single close per distinct client and final clearing of correlations. Leave the existing service pointer semantics on root cancellation intact.

## Behavior

### Order of mutations

- Compute percentiles outside the gauge mutex. At commit, hold it across the final check of the retirement flag and `ctx.Err()`, both vector operations and the map change. If retired or cancelled, discard the result, including an empty result. No check followed by an unlocked write is sufficient.
- For a live, populated result set both children and record the monitor as owner. For an empty result delete both children and forget the entry only if the owner is still this monitor. Use the same pair deletion operation for retirement. Independent live monitors in one process already share labels. Preserve last-writer behavior for populated results and prevent an empty window or stop from deleting someone else's publication.
- Under that same mutex, retirement marks the monitor retired, visits the ownership map and removes every pair still owned by this pointer. Release the mutex only after cleanup. Repeated retirement returns without mutating any vector. The map contains only published pairs, with no history of retired instances. Cleanup never reads `m.measurements`, which becomes nil on stop, or relies on the next partition count.

A commit that wins the lock first finishes before retirement removes its output. A computation that finishes later sees the permanent flag and cannot set or delete anything, even when cancellation is delayed. This also covers a tick selected concurrently with cancellation. Metric collection can proceed using the Prometheus client's own synchronization.

### Boundaries

Keep the gauge mutex off probe, fetch, counter and deadline paths. Hold it for one pair per refresh operation or one ownership scan on retirement. Never acquire `Monitor.mu`, a statistics lock or `reconcileMu` from inside it. Never wait for a goroutine, call a Kafka client or cancel a context under it. The manager can enter retirement under `reconcileMu`. Neither refresh nor monitor teardown needs the manager lock.

No-op reconciliations, uncertain metadata, temporary broker loss and mirror consumer renewal preserve the monitor and its windows. A failed repair after confirmed withdrawal leaves the old gauges absent throughout retries. Neither expiry nor retirement deletes, resets or preinitializes `ProduceMessageCount`, `ConsumeMessageCount`, `ProduceMessageFailureCount` or `ConsumeMessageFailureCount`, even for a removed partition.
