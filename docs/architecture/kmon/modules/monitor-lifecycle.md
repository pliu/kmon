# Monitor lifecycle and gauge ownership

## Responsibility

A confirmed withdrawal removes all latency and freshness gauges still owned by the outgoing monitor before the service exposes a nil pointer. Standalone stop and root cancellation also retire gauges. A successor can start while earlier clients are still closing, even if the partition count shrinks.

## Interface

Keep `KMon.currentMonitor()`, the reconciliation callbacks, monitor constructors and `Monitor.Start(ctx)` unchanged. The following private state and operations already exist in `pkg/kmon`.

| Element | Contract |
| --- | --- |
| `quantilePair` in `metrics.go` | A gauge vector pointer and a decimal partition label identify both quantile children. |
| `gaugesMu` and `quantileOwners` | One mutex protects pair mutations and the map from each published pair to its last publishing `*Monitor`. An absent entry means there is no owned pair to remove. |
| `Monitor.gaugesRetired` in `monitor.go` | Protected by the same mutex. Initially false, permanently true after retirement. An earlier withdrawal prevents startup from claiming labels. |
| `startFreshness` and `freshnessOwners` | Before launching workers, claim both freshness gauges for every measurement label under `gaugesMu`. The latest monitor to start owns each label. |
| `commitQuantiles` | Accept context, vector, partition label, ordered values and availability. Serialize eligibility, both child operations and ownership together. |
| `deleteQuantilesLocked` | With the mutex held, delete both children and forget the entry only when the receiver still owns the pair. |
| `retireGauges()` | Synchronously disable this monitor's future commits and clear its remaining latency and freshness gauges. Safe to repeat and safe before the first refresh. |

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
    B->>G: Publish active partitions and zero timestamps
    B->>G: Publish latency pairs after warmup
    A->>G: Late commit or stop has no effect
```

**Managed withdrawal.** `TopicManager.reconcileMu` serializes callbacks. `KMon.changeDetectedCallback` loads the outgoing pointer, retires it if present and stores nil in the atomic pointer. It then cancels the child if present and clears `monitorCancelFunc`. Initial provisioning with no monitor is harmless. No client join or Kafka operation occurs inside retirement.

**Installation.** `doneReconcilingCallback(count)` constructs the monitor from the configuration snapshot, preserving fatal error handling. It wires the incident wake, creates a child context, registers `monitorWG`, calls the optional prelaunch observer, publishes the pointer and launches `Start` asynchronously on the captured instance. A monitor withdrawn before its goroutine runs stays retired. The new UUID and windows are independent of broker placement.

**Stop without withdrawal.** `Monitor.Start` defers the stop closure from `startPublishing` in `publisher.go`. Under `Monitor.mu`, mark stopping and settle pending attempts using existing deadline rules. Release the mutex, cancel child work and retire gauges before `m.work.Wait()`. Join workers, close each distinct client once and clear correlation and publisher state. This covers early returns, warmup, active polling and root shutdown. Root cancellation alone need not clear the service pointer.

## Behavior

### Freshness

At startup each measurement index gets an active gauge of 1 and a fresh timestamp child initialized to zero. The monitor detaches any previous timestamp child for that label before caching its own handle. Under `Monitor.mu`, eligible [observations](measurements.md#consumption-freshness) update that handle directly. Delayed work on a detached handle cannot republish the series or change a successor's timestamp. The same monitor keeps its handles through window expiry and mirror subscription renewal.

### Quantiles

Compute percentiles outside `gaugesMu`. At commit, hold it across the retirement and `ctx.Err()` checks, vector mutations and ownership change. A retired or cancelled writer discards both populated and empty results. A live populated result sets both children and takes ownership. A live empty result can delete only the receiver's pair. Independent live monitors that share a label preserve the last populated writer's values until another live writer publishes or the owner clears them.

### Retirement

Retirement holds the same mutex while marking the monitor retired and scanning both ownership maps. It removes only entries still owned by that pointer, including partitions absent from the successor. A commit that finishes first is covered by cleanup. A later commit sees the permanent flag, even if cancellation is delayed. Repeated retirement has no effect. The scan needs neither the successor's count nor `m.measurements`, which becomes nil during teardown.

Keep the mutex off probe, fetch, counter and deadline paths. Only freshness initialization, quantile commits and retirement need this lock. The manager can enter retirement under `reconcileMu`. While holding `gaugesMu`, never acquire `Monitor.mu`, a statistics lock or `reconcileMu`, wait for workers, cancel contexts or call Kafka. Prometheus uses its own synchronization for collection.

An unchanged reconciliation, uncertain metadata before withdrawal, temporary broker outage or mirror consumer renewal keeps the current monitor. A failed repair after withdrawal leaves the outgoing gauges absent across retries. Neither expiry nor retirement deletes, resets or preinitializes any of the four counter vectors, including labels for removed partitions.
