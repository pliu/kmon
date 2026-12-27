# Monitor lifecycle and gauge ownership

## Responsibility

A confirmed withdrawal removes all latency, freshness, outstanding-age and broker information gauges still owned by the outgoing monitor before the service exposes a nil pointer. Standalone stop and root cancellation also retire gauges. A successor can start while earlier clients are still closing, even if the partition count shrinks.

## Interface

Keep `KMon.currentMonitor()`, the two lifecycle callback signatures, monitor constructors and `Monitor.Start(ctx)` unchanged. The guard in `pkg/kmon/metrics.go` owns every per-partition gauge. Item 1 extends it to the outstanding age.

| Element | Contract |
| --- | --- |
| `quantilePair` in `metrics.go` | A gauge vector pointer and a decimal partition label identify both quantile children. |
| `gaugesMu` and `quantileOwners` | One mutex protects pair mutations and the map from each published pair to its last publishing `*Monitor`. An absent entry means there is no owned pair to remove. |
| `Monitor.gaugesRetired` in `monitor.go` | Protected by the same mutex. Initially false, permanently true after retirement. An earlier withdrawal prevents startup from claiming labels. |
| `startFreshness` and `freshnessOwners` | Before launching workers, claim both freshness gauges and the outstanding-age gauge for every measurement label under `gaugesMu`. The latest monitor to start owns each label. |
| `commitProbeAges(ctx, ages)` (item 1) | Publish one complete refresh under a single `gaugesMu` acquisition, only to labels this monitor still owns. |
| `commitQuantiles` | Accept context, vector, partition label, ordered values and availability. Serialize eligibility, both child operations and ownership together. |
| `deleteQuantilesLocked` | With the mutex held, delete both children and forget the entry only when the receiver still owns the pair. |
| Presence owner | A private monitor pointer under `gaugesMu` identifies the publisher of the process gauge. A standalone monitor does not claim it. |
| Placement owners | Track the current owner and decimal broker label per physical partition under `gaugesMu`. Use one `GaugeVec` for [assignment information](measurements.md#broker-attribution). |
| `retireGauges()` | Synchronously disable this monitor's future commits and clear its remaining gauges, including presence and placement. Safe to repeat and safe before the first refresh. |

Ownership uses monitor pointer identity. Even when the same broker always receives a particular partition, successive monitors still have separate lifetimes and samples.

## Interactions

```mermaid
sequenceDiagram
    participant A as Old monitor
    participant K as KMon
    participant G as Gauge owners
    participant B as New monitor
    A->>G: Publish pairs
    K->>G: Retire A and remove its gauges
    G-->>K: Cleanup complete
    K->>K: Clear current pointer
    K->>A: Cancel child
    K->>B: Install after confirmation
    B->>G: Publish active partitions, zero timestamps and zero ages
    B->>G: Publish latency pairs after warmup
    A->>G: Late commit or stop has no effect
```

**Managed withdrawal.** `TopicManager.reconcileMu` serializes callbacks. `KMon.changeDetectedCallback` loads the outgoing pointer, retires it if present and stores nil in the atomic pointer. It then cancels the child if present and clears `monitorCancelFunc`. Initial provisioning with no monitor is harmless. No client join or Kafka operation occurs inside retirement.

**Installation.** `doneReconcilingCallback(count)` constructs the monitor from the configuration snapshot, preserving fatal error handling. It wires the incident wake, creates a child context, registers `monitorWG`, calls the optional prelaunch observer, publishes the pointer and launches `Start` asynchronously on the captured instance. As part of pointer publication and before launching, claim presence and set it to 1 under `gaugesMu` for a live, non-retired owner. A monitor withdrawn before its goroutine runs stays retired. The new UUID and windows are independent of broker placement.

**Stop without withdrawal.** `Monitor.Start` defers the stop closure from `startPublishing` in `publisher.go`. Under `Monitor.mu`, mark stopping and settle pending attempts using existing deadline rules. Release the mutex, cancel child work and retire gauges before `m.work.Wait()`. Join workers, close each distinct client once and clear correlation and publisher state. This covers early returns, warmup, active polling and root shutdown. Root cancellation alone need not clear the service pointer. Also retire the last published owner when `KMon.Start` returns, after callbacks have stopped. This is idempotent with the worker stop and covers cancellation before launch.

## Behavior

### Freshness

At startup each measurement index gets an active gauge of 1 and a fresh timestamp child initialized to zero. The monitor detaches any previous timestamp child for that label before caching its own handle. Under `Monitor.mu`, eligible [observations](measurements.md#consumption-freshness) update that handle directly. Delayed work on a detached handle cannot republish the series or change a successor's timestamp. The same monitor keeps its handles through window expiry and mirror subscription renewal. Its [readiness maximum](process.md#readiness) is private to that instance and starts unset. A late update on a retired instance cannot make a successor ready.

### Outstanding age

`startFreshness` sets `kmon_oldest_outstanding_probe_age_seconds` to 0 next to the active gauge, in the same critical section. The age shares `freshnessOwners`, so all three gauges appear and disappear together. No separate owner map or cached handle is needed.

`commitProbeAges` receives values already computed [under the monitor lock](monitor.md#oldest-outstanding-probe) and never takes that lock itself. Build the labels first. With `gaugesMu` held, return if the monitor is retired or its context is done. Then skip any label whose `freshnessOwners` entry is another monitor and set the rest. A refresh that was computed before a handoff therefore cannot overwrite the successor's value or bring back a removed partition.

`retireGauges` deletes the age child in its existing loop over `freshnessOwners`. Renewing a mirror consumer leaves it alone.

The three sampling metrics of item 2 have no owner. The period is fixed for the process, and both counters accumulate across monitors like the message counters.

### Quantiles

Compute percentiles outside `gaugesMu`. At commit, hold it across the retirement and `ctx.Err()` checks, vector mutations and ownership change. A retired or cancelled writer discards both populated and empty results. A live populated result sets both children and takes ownership. A live empty result can delete only the receiver's pair. Independent live monitors that share a label preserve the last populated writer's values until another live writer publishes or the owner clears them.

### Broker mapping

On a [confirmed placement notification](service.md#monitor-handoff-and-shutdown), KMon captures its current monitor. Build the desired map from the immutable snapshot outside the gauge lock. Require the expected physical count. A normal partition with one valid replica contributes its actual broker ID. Index zero is an ordinary physical target in normal mode. A mirror, a standalone monitor with no confirmed layout and a multi-replica partition have no attributable broker.

With `gaugesMu` held, check that the root is live and the same current owner is published and unretired. Discard a late notification. Delete old children by both label values before exposing changed ones. Remove any of this owner's entries missing from the desired map, including those that became ambiguous. For each confirmed pair set the gauge to 1 and record ownership. Equal pairs need no churn. Use fresh handles after deletion. A delayed old retirement may remove only entries it owns. Never call a creating accessor to test existence.

The manager serializes notifications and withdrawal. Computation is linear in the layout and owned entries, only on confirmation. No locks or lookups are added to polling, acknowledgements or probe admission. A failed or identity-only check does not partially publish a new mapping. A later full check can change the mapping under the same UUID without disturbing samples or freshness.

### Retirement

Retirement holds the same mutex while marking the monitor retired and scanning the ownership maps. Clear the process presence gauge to 0 only if this monitor owns it. Drop the owner pointer and keep the collector registered. Remove only vector entries still owned by that monitor, including partitions absent from the successor. A commit that finishes first is covered by cleanup. A later commit sees the permanent flag, even if cancellation is delayed. Repeated retirement has no effect. The scan needs neither the successor's count nor `m.measurements`, which becomes nil during teardown.

Keep the mutex off probe, fetch, counter and deadline paths. In addition to quantile and age commits, initialization and retirement, use this lock for presence, placement changes and the short readiness retirement check. The manager can enter retirement under `reconcileMu`. While holding `gaugesMu`, never acquire `Monitor.mu`, a statistics lock or `reconcileMu`, wait for workers, cancel contexts or call Kafka. Prometheus uses its own synchronization for collection.

An unchanged reconciliation, uncertain metadata before withdrawal, temporary broker outage or mirror consumer renewal keeps the current monitor. A failed repair after withdrawal leaves the outgoing gauges absent across retries. Expiry and retirement leave the message, failure cause and sample batch counters cumulative, including removed partition labels. They also preserve process reconciliation history.
