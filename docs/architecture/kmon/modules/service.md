# Service and topic lifecycle

## Responsibility

`TopicManager` alone administers the producer topic within kmon. It reconciles on startup, on the configured ticker and on an early wake from the active normal consumer. `KMon` translates a confirmed change into one monitor handoff. A mirror destination has its own [consumer recovery path](fetch-recovery.md).

## Interface

| Entry or state | Contract |
| --- | --- |
| `main.go` | Follow the [process contract](process.md) for flags, listener ownership, logging, signals and endpoints. Start Kafka only after bind. |
| `config.GetKMonConfigFromBytes` | Decode exactly one JSON object with unknown fields rejected. The configured constructors enforce local semantics independently of struct tags. |
| `NewKMonFromConfig(cfg, ctx)`, `KMon.Start()` | Return manager construction errors. Install change, completion and active-incident callbacks before running the manager synchronously under the root context. |
| `NewTopicManagerFromConfig(cfg)`, `TopicManager.Start(ctx)` | Construct the producer-cluster client, its admin and a one-slot wake channel. Close the admin on loop exit. A direct caller of `maybeReconcileTopic(ctx) error` owns the close. |
| `currentMonitor() *Monitor` | One load of `atomic.Pointer[Monitor]`. Nil during initial setup and withdrawal. Treat a returned pointer as a snapshot. |
| `reconcileMu` | Serialize each complete pass, including callbacks, decisions, writes and publication of the new baseline. Test fault setup can acquire it externally. Never copy a running manager or service. |
| Topic observation | Retain comparable `topicObservation` for presence, `kadm.TopicID` and physical count. Pair it with an immutable layout from the same response in a private `topicSnapshot`. Keep `getTopicNumPartitions(ctx)` as a one-read projection. |
| Applied state | Remember whether a monitor has been installed, its producer topic ID, partition count and the accepted broker ID set. Keep the last applied identity through errors. Track unfinished repair separately from the last successful installation. |
| Pass result | `reconcileLocked` is the single completion point for [reconciliation metrics](process.md#reconciliation-and-presence). A successful install changes presence even before eligible data. |
| Placement notification | Item 6 adds a private `placementConfirmed` callback to a manager with a no-op default. KMon binds it before Start. Deliver the full confirmed layout on installation and on successful full checks of the current monitor. |
| Early wake | A nonblocking signal asks the loop to inspect the current incident. KMon supplies a reader of the current monitor and its immutable incident descriptor. The manager never uses a fetch topic string as an admin target. |

`producerKafkaConfig.seedBrokers` and `producerMonitoringTopic` select the managed source. A non-nil `consumerKafkaConfig` selects the separate subscription to `consumerMonitoringTopic`. Zero-valued `sampleFrequencyMs`, `statsWindowSeconds` and `topicReconciliationFrequencyMin` default to 100 ms, 60 seconds and 60 minutes. The broker override belongs to tests.

## Interactions

```mermaid
flowchart TD
    R[Read named topic and broker set] --> V{Reliable state}
    V -->|no| E[Retry without new mutations]
    V -->|yes| D{Decision}
    D -->|same| S[Keep current monitor]
    D -->|compatible start or new ID| A[Adopt intact]
    D -->|missing| C[Create if absent]
    D -->|unsafe correction| E
    D -->|confirmed safe correction| X[Remove confirmed log]
    X --> C
    A --> M[Install once and remember ID]
    C -->|visible and compatible| M
```

1. Create the normal ticker and run a pass immediately. After success select on root cancellation, the original ticker, the one-slot wake and any single pending incident retry. Keep one goroutine responsible for all passes. Do not reset the normal ticker after an early check. Coalesce simultaneously due reasons into one pass with scheduled work taking precedence. A queued tick after a successful early pass can safely read the same ID.
2. Check the root before entry and again after locking. Release the mutex on every exit. Bound the pass by a one-minute child context capped by the caller. For a wake, revalidate the active normal monitor and incident after acquiring the lock. Ignore stale signals and expired retry tokens. Calls from a ticker or direct test require no signal.
3. Read the topic through the [metadata contract](kafka.md). For every scheduled or direct check get the current broker IDs, even if the count matches. Use the existing union of `ListBrokers` IDs and replica IDs from `ListTopics` via `internal/set`. Include replicas on unavailable brokers. A failed or incomplete discovery, an empty set or transient loss of a leader gives no basis for destructive resizing. Retain the extra complete discovery when the initial one was incomplete. An early check that sees the applied ID and count and no pending repair can return after the named read. This is an identity check only. It leaves placement at the last corroborated value. Otherwise use the same decision procedure as a scheduled check.
4. Perform confirmation and any repair under the mutex. Check context again before withdrawal, writes and installation. The fetch path, publisher, statistic readers and cancellation never wait for this mutex. A failed pass with a live root logs its operational error and waits **five seconds** via `waitForDelay` before retrying. A queued duplicate wake cannot bypass the delay. A child timeout with a live parent follows this rule. Keep cancellation selectable in every wait and stop timers on exit.
5. A first check can hit a broker still reporting the old ID. After a successful no-op with the same unresolved incident, schedule one recheck after one second, then two, four, eight, sixteen, thirty-two and at most sixty seconds apart. The timer belongs to the loop and retains the incident identity. Recheck it against the current pointer before doing any I/O. A resolved incident, withdrawal or shutdown invalidates the timer. New incidents wake immediately. A scheduled pass covering the incident also satisfies its pending check. Use the normal failure delay for request errors, never a second parallel retry loop. After recovery the configured ticker alone remains.

## Behavior

### Startup and degraded operation

**Item 1 changes the first pass.** Today `Set.Equals(nil)` is false, so the absence of `appliedBrokers` requests removal. Restrict the membership-change test to a previously installed baseline. Do not change the generic set. Use an explicit initial decision while `applied.present` is false and no repair is pending. Repeat that decision after read failures until there is an installation or a confirmed repair. Read [the startup compatibility rules](topic-assignment.md#startup-compatibility) before treating an existing log as managed.

1. Get the [named snapshot and discovery](kafka.md#managed-layout-validation). Retain the actual IDs of offline replicas. Use the full union for the expected count. A new process needs at least one usable leader and consistent identity, count and assignments. A confirmed gap in availability is a property of that layout. It does not imply absence or a smaller cluster.
2. For a present startup candidate, confirm five matching named sightings with the existing pacing and corroborate with the full listings. For a structurally matching topic, read its three effective settings inside that sequence and again before accepting a settings mismatch for deletion. A topology mismatch must itself stay confirmed. Bracket configuration evidence with matching metadata because the read addresses a name. Use the final discovery after the settings read to confirm the same identity, membership and assignment. Re-evaluate changed evidence before any side effect.
3. On a startup match call `installTopic` directly with the full physical count and accepted set. Do not enter repair, withdraw a nonexistent monitor, delete, create, reorder partitions, change settings or discard records. Save the baseline exactly as after successful provisioning. A compatible degraded check counts as success. A later check after restoration sees the same membership and keeps the same monitor.
4. A healthy, confirmed mismatch goes through the existing guarded correction path. During degradation, an incompatible or uncertain observation fails the pass **before withdrawal**. Keep any running monitor, last successful baseline and published placement. If already withdrawn keep pending repair and its intended set. Do not delete, narrow the set, install fewer partitions or create a smaller replacement based on live brokers. Recheck on the existing retry schedule. Preserve full-size creation for confirmed absence. There is no promise that a missing topic can be created on a fenced broker.
5. Block destructive action for the entire pass if any read shows degradation. Track unavailable leaders, offline replicas and assigned brokers absent from the live list across both managed paths, including intermediate sightings, final revalidation and an extra candidate or legacy check. Never let a later healthy read in that pass erase such evidence. Require a fresh healthy pass before correction. A missing or contradictory managed entry cannot confirm a present topic. A listing containing it cannot confirm absence. Preserve handling of unrelated topics with incomplete metadata. Make the same checks on retries and while finishing repair. Before a smaller create or installation compare against the applied, previous and pending counts as well as the observed layout.

Continue the full [publisher schedule](monitor.md) on the original indices. An offline partition still has a worker and a five-second deadline. Its active gauge and zero timestamp are real monitor state. Only the existing admission, delivery and consumption rules drive measurements. Neither a synthetic failure nor a placeholder latency is needed. Recovery uses the existing Kafka client metadata refresh, with no need to wait for the 60-minute manager tick. Mirror mode still aggregates at zero.

### Decisions for a stable observation

Decide from confirmed metadata and the phase of the repair. Compatibility for a running service means the expected physical count on the same broker set. Keep the existing count and membership policy for deciding whether to correct a layout. After installation, replica ordering, leadership, extra records and topic settings alone do not trigger correction. The stricter initial suitability check applies to a log found on cold start.

| Condition | Action |
| --- | --- |
| Indeterminate metadata | Keep the current instance and applied state. Retry reads within their budget or return an error for retry. Never interpret an error as a count of zero. |
| Confirmed absence | Create the managed topic with [ordered replica assignments](topic-assignment.md). There is no delete by name in this path. |
| Compatible topic at startup | Install once on the observed log, healthy or degraded. |
| Confirmed incompatible topic at startup | Correct only under healthy, complete and revalidated discovery. Preserve exclusive ownership and ID fencing. |
| Running monitor with a confirmed wrong count or a genuine broker-set change | Confirm the incompatible state, withdraw, remove only the observed incarnation, then create the intended layout. |
| Compatible, known nonzero ID differs from the applied nonzero ID | Adopt it in place. Issue no delete, create, partition alteration or configuration write. Withdraw and launch once with the observed count. |
| Same ID, count and set with a current monitor | Keep the UUID, clients and windows. A full successful check refreshes placement without invoking either lifecycle callback. |
| Compatible visible result of an unfinished repair with no installed monitor | Complete installation against this observed log. The pending flag by itself never authorizes another delete. |

For older clusters consistently returning all-zero IDs, preserve count and broker reconciliation. Zero alone never establishes a replacement or absence. Learn a first available nonzero ID for an already running compatible topic without churning the monitor. Once a nonzero baseline exists, an unexpected zero on a present topic is inconclusive. Preserve that baseline and retry. On the reference cluster require nonzero IDs. A partial-leader layout requires a consistent nonzero ID, preserving the existing inconclusive legacy leader-loss case. Healthy legacy startup may reuse a confirmed matching topic.

### Confirmation, writes and retries

* For startup, repair and potential changes while running, require five matching named observations paced at the existing **200 ms** delay. Match absence or the same present ID and count. Count the first usable read. A different valid observation restarts confirmation for that state. Discard stale discovery and settings on candidate change and repeat discovery against the new snapshot. Preserve the check against changing target membership during a repair. Within one candidate, compare placement independently at every sighting and recheck. A placement conflict during confirmation restarts corroboration without a lifecycle action. A return to the applied ID, count and broker set with a live monitor ends the pass without a lifecycle change after a consistent discovery. Failed reads never count. Revalidate the broker set before destructive correction. A fluctuating result defers the decision. Keep the old monitor running while the evidence is inconclusive.
* For an absent name, the five confirmations also serve as the pre-create absence wait. For a confirmed incompatible log, target the specific observed ID as described in [Kafka clients](kafka.md). Preserve the ordered wait for five observations of absence after the manager's own deletion. If a different log appears during a wait, stop waiting for an absence that may already be over. Confirm the new state and evaluate compatibility before doing anything else. Never delete that new ID on the strength of the previous observation.
* On entering repair, initialize `pendingRepair` and remember the intended broker set and any incompatible ID selected for removal. Withdraw at most once. While withdrawn, a retry first discovers what exists. Evaluate it against the pending target set, refreshed from valid discovery. The old applied set cannot trigger a second correction by itself. A still-visible incompatible original can be retried after confirmation. For a startup mismatch, retain the targeted ID and the startup reason in pending state. If still removing that original, re-evaluate current placement and settings before retrying, even if size still matches. A now compatible original can be installed intact. Clear this reason with the target on deletion, replacement or an ambiguous legacy delete. A different compatible incarnation or an already successful create is adopted. If still missing, continue with creation. An ambiguous response or visibility timeout cannot turn the next pass into an unconditional delete. Retain the existing count and broker-set rules for a different winner during repair. Never apply a previous configuration mismatch to the winner.
* Use the existing create request and `handleCreateResponse` validation. Retain `previousBrokerSet` on accepted creation as covered by the existing response tests. Keep the pending flag until visibility and installation succeed. For adoption, record the accepted set at installation. Treat `TopicAlreadyExists` as a reason to verify the existing topic, including when another creator wins the gap. Confirm five matching visible observations of the intended count and ID with the same pacing. Re-evaluate a confirmed different layout. Exclude a just-deleted nonzero ID from successful creation evidence. Use the **observed post-write ID**, never a pre-delete ID or a zero placeholder, for the new baseline on ID-capable brokers.
* Carry the immutable snapshot through `confirmTopicState` and `nextTopicObservation` for both presence and absence checks. Compare identity by value, separately from availability and replica assignment. Keep stale-candidate rechecks after discovery and legacy revalidation immediately before a name delete. Check cancellation before requests, on errors and in the 200 ms waits. A permanent error returns with topic and operation context. The test observer has a different contract because it does not control automatic recreation.

### Monitor handoff and shutdown

`changeDetectedCallback` [retires the outgoing gauges](monitor-lifecycle.md) before it atomically withdraws the pointer, cancels the previous child if present and clears its cancel function. Only serialized callbacks own that function. The handoff does not wait for a retiring monitor to finish closing. After successful confirmation, `doneReconcilingCallback(count)` builds a new monitor with fresh clients, UUID, correlation state and statistic maps. Preserve fatal handling of a construction error here. Wire its [incident path](fetch-recovery.md) before publication. Capture a new child context, register `monitorWG`, atomically store the fully initialized monitor and run `Start` on the local pointer with deferred completion. Commit the matching applied state and clear `pending` before releasing the mutex.

**Publishing placement.** Keep `doneReconcilingCallback(count)` intact. Deliver the confirmed snapshot synchronously through `placementConfirmed` after installation has published the pointer and committed the baseline, or from the full `isCurrent` path after all consistency checks. Pass the intended monitor pointer into the guarded publication at notification time. The manager mutex excludes another handoff. Publish only for a live root and current non-retired ordinary owner. Do not read metadata from the callback. Repeated same-ID passes can refresh placement without changing the atomic monitor pointer.

Between reconciliations, expired probes, producer failures, temporary fetch failures and full partitions have no authority to change lifecycle state. Reachable peers can continue during a stall and a confirmed compatible topic can now start degraded.

Interrupt, SIGTERM or unexpected serving failure cancel the root and every child. Keep the [five-second HTTP shutdown](process.md#listener-lifecycle) independent of Kafka. Retire owned gauges and clear presence on service exit even if the last monitor pointer remains available for inspection. Production keeps asynchronous handoff. In tests join `monitorWG` only after the manager has returned and can no longer register work. Include every retired instance, even if a launch raced cancellation.
