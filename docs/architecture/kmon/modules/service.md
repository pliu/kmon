# Service and topic lifecycle

## Responsibility

The service reads configuration, serves Prometheus metrics and manages the producer topic. `TopicManager` detects topology changes. `KMon` ties each fixed partition set to a monitor lifetime. The service must publish each fully initialized monitor safely to concurrent observers, and the integration case must be able to finish all its work before cleanup.

## Interface

| Entry point or state | Contract |
| --- | --- |
| `main.go` | Keep `-config.path` defaulting to `config.yaml`, `-metrics.port` to 2112 and `-debug` to false. Use `phuslu/log` and the default Prometheus registry at `/metrics`. |
| `config.GetKMonConfigFromBytes` | Unmarshal JSON despite the default file suffix. Preserve parse errors and current validation behavior. Struct validation tags are not enforced. |
| `NewKMonFromConfig(cfg, ctx)` and `Start()` | Construct the manager or return its error. Install both callbacks before running `TopicManager.Start` synchronously with the root context. |
| `NewTopicManagerFromConfig(cfg)` and `Start(ctx)` | Create a producer-cluster client and its `kadm` wrapper. The running manager owns the wrapper and closes it on exit. A caller using only `maybeReconcileTopic(ctx)` owns that close. |
| `KMon.monitor` and `currentMonitor() *Monitor` | Use a private `atomic.Pointer[Monitor]` and an accessor that loads once. Nil means no installed monitor. The pointer returned is a snapshot, whose UUID, mode, partition count and statistics map membership stay immutable. |
| `KMon.monitorWG` | Private `sync.WaitGroup` covering all launched `Monitor.Start` calls, including superseded instances. Register before launch and finish on return. Only join after the manager has returned and can no longer register work. |
| `TopicManager.reconcileMu` | Private zero-value `sync.Mutex` serializing complete `maybeReconcileTopic` passes with the [four-partition fault](integration-tests.md). Never copy a running manager or KMon. |

`producerKafkaConfig.seedBrokers` and `producerMonitoringTopic` select the managed topic. Supplying `consumerKafkaConfig` selects mirror mode and `consumerMonitoringTopic`. The getters default zero values of `sampleFrequencyMs`, `statsWindowSeconds` and `topicReconciliationFrequencyMin` to 100 ms, 60 seconds and 60 minutes respectively. The broker environment override belongs exclusively to tagged test setup.

## Interactions

1. Start the ticker at the configured reconciliation interval. Attempt reconciliation immediately, then on ticks following success. Take `reconcileMu` at entry to each pass and release on every return, including errors. Check cancellation before attempting work and again after acquiring the lock. Each pass retains its one-minute child timeout, capped by its parent.
2. `getTopicNumPartitions` returns the partition count for the configured topic or zero for a missing topic or `UnknownTopicOrPartition`. Propagate other request and topic errors. `getAllBrokers` unions broker IDs from `ListBrokers` and replica IDs from listed topic metadata via `internal/set`.
3. Reconcile if a previous pass is incomplete, the count differs from the set size, or the set differs from `previousBrokerSet`. A nil previous set differs on the first pass. With an unchanged set and count after success, leave the current monitor alone.
4. Set `reconciling` and invoke `changeDetectedCallback`. Withdraw the current pointer atomically, cancel its child context if present and clear the saved cancel function. Only the serial manager callbacks touch `monitorCancelFunc`. Keep the cancellation-only handoff. A retiring monitor can still be closing while the manager works.
5. Delete the configured producer topic, wait for absence, create it with the current broker assignments, then wait for visibility. On success invoke `doneReconcilingCallback` with the set size and clear `reconciling`. Failures after starting reconciliation leave that flag set for retry. Do not provision a mirror destination.
6. `doneReconcilingCallback` constructs a new monitor with `NewMonitorFromConfig`. Preserve fatal handling of construction errors here. Derive its child context, save the cancellation function, register the goroutine, atomically store the new monitor and launch `Start` using the **local pointer**. Each new monitor has a fresh UUID and statistics. Callbacks and tests never dereference an unsynchronized shared field.

## Behavior

### Topic policy and timing

Keep the manager's single-replica assignment per broker with `LogAppendTime`, `min.insync.replicas=1` and `retention.ms=1800000`. The `kmsg` create request uses explicit assignments and leaves both count fields at -1. Broker set iteration has no stable partition order. Preserve acceptance of a missing topic on manager deletion and `TopicAlreadyExists` on manager creation. Check request errors, response cardinality and the topic error code. Report errors even when Kafka supplies no detail string. Record the broker set on accepted creation.

The production `waitUntilTopicNoLongerExists` and `waitUntilTopicExists` protect the manager's **own ordered writes**. They retain five qualifying metadata results and the current 200 ms pacing. The manager controls when creation follows deletion here. The [test observer](integration-harness.md) uses separate checks because it cannot control how long an externally deleted name stays absent during automatic recovery.

Keep the normal five-second retry delay on a failed pass while the root remains live. Make the retry delay and both internal metadata delays selectable against their contexts. Each metadata loop checks `ctx.Err()` before requests and on errors, returns promptly on cancellation or expiry and never counts a failed request as a sighting. Preserve the existing consistency policy for live contexts. In `Start`, exit on root cancellation even if the last pass failed or a tick is due. A child timeout with a live root still follows the ordinary retry policy. Stop timers and the ticker on exit. This closes the path where a cancelled metadata call could loop indefinitely or lead to endless retries.

### Concurrency boundaries

The reconciliation mutex protects a complete check and any resulting topic mutations. Only the test takes it externally, with bounded `TryLock` polling and guaranteed release, to keep the manager from interpreting the second fault's setup gap as another deletion. The manager's interval, ticker, Kafka requests and callbacks still drive both repairs. Never wait for a replacement while holding this mutex. No monitor worker, statistic reader or cancellation path needs it.

Atomic publication protects the pointer and construction visibility. Read the immutable maps through a single loaded monitor and use the `Stats` methods for their contents. Recheck identity before accepting a result. Avoid reading `reconciling`, `previousBrokerSet`, publisher internals or a cancel function from an observer. A non-nil pointer alone conveys no sample readiness.

On interrupt or SIGTERM, root cancellation reaches the manager and all monitors. Keep the service's independent five-second HTTP shutdown context. Production does not join an old monitor on replacement or require the HTTP server to await all monitors. In the integration case, the wrapper around `KMon.Start` waits for `monitorWG` after `Start` returns, then signals completion. This covers monitors that retired before the last snapshot. It also covers a start racing root cancellation, since a pre-cancelled monitor closes its clients.

### Unchanged outage boundary

A producer failure, full partition or expired probe between reconciliations never invokes lifecycle callbacks. With stable topology the same monitor recovers on ordinary ticks. The initial destructive reconciliation can still prevent startup during a broker outage. The integration environment must be ready and isolated.
