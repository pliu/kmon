# Service and topic lifecycle

## Responsibility

`TopicManager` alone administers the producer topic within kmon. It reconciles on startup, on the configured ticker and on an early wake from the active normal consumer. `KMon` translates a confirmed change into one monitor handoff. A mirror destination has its own [consumer recovery path](fetch-recovery.md).

## Interface

| Entry or state | Contract |
| --- | --- |
| `main.go` | Preserve `-config.path` default `config.yaml`, `-metrics.port` default 2112, `-debug` default false, phuslu logging, config reporting and the default Prometheus registry at `/metrics`. |
| `config.GetKMonConfigFromBytes` | Unmarshal JSON despite the default suffix. Propagate parse errors. Keep the current unenforced struct validation tags. |
| `NewKMonFromConfig(cfg, ctx)`, `KMon.Start()` | Return manager construction errors. Install change, completion and active-incident callbacks before running the manager synchronously under the root context. |
| `NewTopicManagerFromConfig(cfg)`, `TopicManager.Start(ctx)` | Construct the producer-cluster client, its admin and a one-slot wake channel. Close the admin on loop exit. A direct caller of `maybeReconcileTopic(ctx) error` owns the close. |
| `currentMonitor() *Monitor` | One load of `atomic.Pointer[Monitor]`. Nil during initial setup and withdrawal. Treat a returned pointer as a snapshot. |
| `reconcileMu` | Serialize each complete pass, including callbacks, decisions, writes and publication of the new baseline. Test fault setup can acquire it externally. Never copy a running manager or service. |
| Topic observation | An internal read by exact name returns presence, `kadm.TopicID` and partition count together, or an error. Keep `getTopicNumPartitions(ctx)` as a projection for the existing direct checks. |
| Applied state | Remember whether a monitor has been installed, its producer topic ID, partition count and the accepted broker ID set. Keep the last applied identity through errors. Track unfinished repair separately from the last successful installation. |
| Early wake | A nonblocking signal asks the loop to inspect the current incident. KMon supplies a reader of the current monitor and its immutable incident descriptor. The manager never uses a fetch topic string as an admin target. |

`producerKafkaConfig.seedBrokers` and `producerMonitoringTopic` select the managed source. A non-nil `consumerKafkaConfig` selects the separate subscription to `consumerMonitoringTopic`. Zero-valued `sampleFrequencyMs`, `statsWindowSeconds` and `topicReconciliationFrequencyMin` default to 100 ms, 60 seconds and 60 minutes. The broker override belongs to tests.

## Interactions

```mermaid
flowchart TD
    R[Read named topic and broker set] --> V{Reliable state}
    V -->|no| E[Retry without new mutations]
    V -->|yes| D{Decision}
    D -->|same| S[Keep current monitor]
    D -->|compatible new ID| A[Adopt intact]
    D -->|missing| C[Create if absent]
    D -->|wrong topology| X[Remove confirmed log]
    X --> C
    A --> M[Install once and remember ID]
    C -->|visible and compatible| M
```

1. Create the normal ticker and run a pass immediately. After success select on root cancellation, the original ticker, the one-slot wake and any single pending incident retry. Keep one goroutine responsible for all passes. Do not reset the normal ticker after an early check. Coalesce simultaneously due reasons into one pass with scheduled work taking precedence. A queued tick after a successful early pass can safely read the same ID.
2. Check the root before entry and again after locking. Release the mutex on every exit. Bound the pass by a one-minute child context capped by the caller. For a wake, revalidate the active normal monitor and incident after acquiring the lock. Ignore stale signals and expired retry tokens. Calls from a ticker or direct test require no signal.
3. Read the topic through the [metadata contract](kafka.md). For every scheduled or direct check get the current broker IDs, even if the count matches. Use the existing union of `ListBrokers` IDs and replica IDs from `ListTopics` via `internal/set`. Include replicas on unavailable brokers. A failed or incomplete discovery, an empty set or transient loss of a leader gives no basis for destructive resizing. An early check that sees the applied ID and count and no pending repair can return after the named read. Otherwise use the same decision procedure as a scheduled check.
4. Perform confirmation and any repair under the mutex. Check context again before withdrawal, writes and installation. The fetch path, publisher, statistic readers and cancellation never wait for this mutex. A failed pass with a live root logs its operational error and waits **five seconds** via `waitForDelay` before retrying. A queued duplicate wake cannot bypass the delay. A child timeout with a live parent follows this rule. Keep cancellation selectable in every wait and stop timers on exit.
5. A first check can hit a broker still reporting the old ID. After a successful no-op with the same unresolved incident, schedule one recheck after one second, then two, four, eight, sixteen, thirty-two and at most sixty seconds apart. The timer belongs to the loop and retains the incident identity. Recheck it against the current pointer before doing any I/O. A resolved incident, withdrawal or shutdown invalidates the timer. New incidents wake immediately. A scheduled pass covering the incident also satisfies its pending check. Use the normal failure delay for request errors, never a second parallel retry loop. After recovery the configured ticker alone remains.

## Behavior

### Decisions for a stable observation

Decide from confirmed metadata and the phase of the repair. Compatibility for a running service means the expected physical count on the same broker set. Keep the existing count and membership policy for deciding whether to correct a layout. Replica ordering, leadership, extra records and topic settings alone do not trigger correction.

| Condition | Action |
| --- | --- |
| Indeterminate metadata | Keep the current instance and applied state. Retry reads within their budget or return an error for retry. Never interpret an error as a count of zero. |
| Confirmed absence | Create the managed topic with [ordered replica assignments](topic-assignment.md). There is no delete by name in this path. |
| First pass with a pre-existing topic and no applied state or pending repair | Preserve initial managed provisioning. With a nil previous broker set, confirm the existing ID, delete that incarnation and recreate with managed assignments and settings. In-place adoption of a compatible replacement applies once the service has an established baseline or is finishing a repair. |
| Running monitor with a confirmed wrong count or a genuine broker-set change | Confirm the incompatible state, withdraw, remove only the observed incarnation, then create the intended layout. |
| Compatible, known nonzero ID differs from the applied nonzero ID | Adopt it in place. Issue no delete, create, partition alteration or configuration write. Withdraw and launch once with the observed count. |
| Same ID, count and set with a current monitor | No callback, cancellation, monitor allocation or UUID change. This covers repeated same-ID checks after adoption. |
| Compatible visible result of an unfinished repair with no installed monitor | Complete installation against this observed log. The pending flag by itself never authorizes another delete. |

For older clusters consistently returning all-zero IDs, preserve count and broker reconciliation. Zero alone never establishes a replacement or absence. Learn a first available nonzero ID for an already running compatible topic without churning the monitor. Once a nonzero baseline exists, an unexpected zero on a present topic is inconclusive. Preserve that baseline and retry. On the reference cluster require nonzero IDs.

### Confirmation, writes and retries

* For a potential change while running, require five matching named observations paced at the existing **200 ms** delay. Match absence or the same present ID and count. Count the first usable read. A different valid observation restarts confirmation for that state. A return to the applied ID, count and broker set with a live monitor ends the pass without a change. Failed reads never count. Revalidate the broker set before destructive correction. A fluctuating result defers the decision. Keep the old monitor running while the evidence is inconclusive.
* For an absent name, the five confirmations also serve as the pre-create absence wait. For a confirmed incompatible log, target the specific observed ID as described in [Kafka clients](kafka.md). Preserve the ordered wait for five observations of absence after the manager's own deletion. If a different log appears during a wait, stop waiting for an absence that may already be over. Confirm the new state and evaluate compatibility before doing anything else. Never delete that new ID on the strength of the previous observation.
* On entering repair, initialize `pendingRepair` and remember the intended broker set and any incompatible ID selected for removal. Withdraw at most once. While withdrawn, a retry first discovers what exists. Evaluate it against the pending target set, refreshed from valid discovery. The old applied set cannot trigger a second correction by itself. A still-visible incompatible original can be retried after confirmation. A different compatible incarnation or an already successful create is adopted. If still missing, continue with creation. An ambiguous response or visibility timeout cannot turn the next pass into an unconditional delete.
* Use the existing create request and `handleCreateResponse` validation. Retain `previousBrokerSet` on accepted creation as covered by the existing response tests. Keep the pending flag until visibility and installation succeed. For adoption, record the accepted set at installation. Treat `TopicAlreadyExists` as a reason to verify the existing topic, including when another creator wins the gap. Confirm five matching visible observations of the intended count and ID with the same pacing. Re-evaluate a confirmed different layout. Exclude a just-deleted nonzero ID from successful creation evidence. Use the **observed post-write ID**, never a pre-delete ID or a zero placeholder, for the new baseline on ID-capable brokers.
* Use `confirmTopicState` and `nextTopicObservation` for both presence and absence checks. Check cancellation before requests, on errors and in the 200 ms waits. A permanent error returns with topic and operation context. The test observer has a different contract because it does not control automatic recreation.

### Monitor handoff and shutdown

`changeDetectedCallback` [retires the outgoing gauges](monitor-lifecycle.md) before it atomically withdraws the pointer, cancels the previous child if present and clears its cancel function. Only serialized callbacks own that function. The handoff does not wait for a retiring monitor to finish closing. After successful confirmation, `doneReconcilingCallback(count)` builds a new monitor with fresh clients, UUID, correlation state and statistic maps. Preserve fatal handling of a construction error here. Wire its [incident path](fetch-recovery.md) before publication. Capture a new child context, register `monitorWG`, atomically store the fully initialized monitor and run `Start` on the local pointer with deferred completion. Commit the matching applied state and clear `pending` before releasing the mutex.

Between reconciliations, expired probes, producer failures, temporary fetch failures and full partitions have no authority to change lifecycle state. A single broker stall can delay initial provisioning. The continuity guarantee applies to an established monitor on stable topology.

Interrupt and SIGTERM cancel the root, its manager and all monitor contexts. Preserve the independent five-second HTTP shutdown context and existing server error handling. Production keeps the asynchronous handoff. In tests join `monitorWG` only after the manager has returned and can no longer register work. Include every retired instance, even if a launch raced cancellation.
