# Kafka integration cases

## Responsibility

Keep all five real Kafka cases enabled by `integration`. Use [the shared harness](integration-harness.md) to make each top-level case independently runnable, parallel-safe and bounded. Verify the running service repairs two distinct faults, both monitor modes generate latency samples, and the manager handles missing and incorrectly sized topics when invoked directly.

## Interface

Keep the existing test names, files and package `kmon`. Each case gets a separate generated topic and calls `t.Parallel()`. The states in a single row run in order.

| Test | File | Required observations |
| --- | --- | --- |
| `TestKMonIntegration` | `kmon_integration_test.go` | Absent, managed three with samples, explicit deletion, restored three with new UUID, confirmed four, corrected three with another UUID and fresh samples |
| `TestMonitorIntegration` | `monitor_integration_test.go` | Three partitions with replication factor three, four populated families at each of 0, 1 and 2 |
| `TestMonitorIntegrationMirrored` | `monitor_integration_test.go` | Separate three-partition topic with replication factor three, four populated families at index 0 only |
| `TestTopicManagerMaybeReconcileTopicNoTopic` | `topic_manager_integration_test.go` | Confirmed absent, direct reconciliation, three partitions |
| `TestTopicManagerMaybeReconcileTopicIncorrectTopic` | `topic_manager_integration_test.go` | Confirmed one partition, direct reconciliation, three partitions |

The managed topic and direct manager outputs have replication factor one. The two standalone monitor cases exercise replication factor three. Preserve their average and percentile checks. Use one shared helper for the two monitor cases and one for the direct manager setup. Remove duplicate sleeps, pre-deletions of unused names, ignored waits and redundant unchecked teardown.

## Interactions

The service path uses a single `KMon.Start` for the entire case. The test supplies faults through its own admin. Only the manager creates the correct three-partition topic and launches replacement monitors.

```mermaid
flowchart TD
    A[Name absent] -->|initial reconcile| B[Three partitions and UUID A]
    B -->|all samples then delete| C[Deletion accepted]
    C -->|automatic recovery| D[Three partitions and UUID B]
    D -->|isolate and recreate| E[Four partitions confirmed]
    E -->|release to manager| F[Three partitions and UUID C]
    F --> G[All samples from C]
```

The automatic deletion repair may finish between two observer polls. The checked delete acknowledgement, a different Kafka topic ID and a different monitor UUID bind recovery to that fault. For the four-partition fault the key evidence is **actual metadata showing four while the manager is still on the second monitor**. Neither a successful create request alone nor an eventual three-partition state proves that precondition.

## Behavior

### Running service

1. **Start from absence.** Use the case's producer seeds and topic, a 200 ms sample period, the default 60-second statistics window and the existing one-minute test configuration value. Preserve the JSON config path through `GetKMonConfigFromBytes`, encoding the dynamic values with `encoding/json` and checking both errors. Create `NewKMonFromConfig` with the case work context. Before launching it set only this manager's `reconciliationInterval` to three seconds. Start it once under the joined wrapper. Keep the real ticker, metadata checks, callbacks, clients, initial batch and warmup.
2. **Establish startup.** Within the startup deadline require three ready partitions, a non-nil normal monitor with a nonempty UUID **A** and positive lengths in all 12 partition-family combinations. Record the successful topic ID **T1** and monitor pointer. Take a consistent observation by bracketing the metadata and statistics reads with the synchronized monitor loads.
3. **Exercise an explicit deletion.** Delete that existing name through the fixture admin and require success. Start no competing creator and do not call either manager wait helper. Wait directly for the same name with three ready partitions, a new topic ID **T2** distinct from T1, and a new current monitor with UUID **B** distinct from A. Require a different pointer and the normal three-partition structure. An old three-partition metadata reply or a temporarily nil monitor is pending. Record B and T2. This intermediate stage requires a replacement, with no extra full warmup or sample gate before fault injection.
4. **Prove the wrong topology.** Under the eight-second fault deadline, acquire `topicManager.reconcileMu` with the bounded polling helper and `TryLock`. Use a small scoped operation with deferred unlock on every exit, including failure. Recheck that B is current and the ready topic is T2. Delete it explicitly and require success. Recreate the **same name** with four partitions, replication factor one and `min.insync.replicas=1`. The controller can briefly retain the old name. Retry only that name conflict as specified by the harness. There is no need to sample the gap. Require a successful creation, then fresh metadata showing a distinct topic ID **T4**, exactly partitions 0 through 3 with one replica each, and B still current. Record the ID and layout. Fail if this was never observed. Never issue a test-side correction.
5. **Observe automatic correction.** Release the guard before waiting. The next due pass sees the size mismatch on the three-broker cluster and performs the usual cancel, delete, recreate and start sequence. Within the final recovery deadline require three ready partitions, a topic ID distinct from the earlier IDs, a new monitor pointer and nonempty UUID **C** distinct from A and B. Require fresh acknowledgement, producer-to-broker, broker-to-consumer and end-to-end samples on each of the three partitions of **C**. Revalidate identity after sampling. Neither B's warmup acknowledgements nor A's still-populated statistics can satisfy this check.
6. **Finish.** Log phase elapsed times with the observed topic IDs, partition counts and monitor UUIDs. Cancel, join and remove only the owned topic using fixture cleanup. No additional delay follows a successful observation.

The guard excludes an in-flight manager pass as well as future passes during the controlled mutation. A due tick can run as soon as it is released. This preserves the original delete-and-recreate fault without depending on the operation finishing between two ticks. Never hold the guard across the wait for B or C, the monitor join or final cleanup.

### Standalone normal and mirror monitors

Create a unique topic per case with three partitions, **replication factor three** and default topic settings. Require creation success and ready metadata for all three partitions before constructing the monitor. Configure `NewMonitorFromConfig` for three physical partitions, 50 ms sampling and a ten-second statistics window. Start immediately with a cancellable context and the real three-second warmup.

* In the normal case leave `ConsumerKafkaConfig` nil. Require normal mode with the producer also consuming the producer topic. Each of the four maps must have exactly keys 0, 1 and 2. Wait for all twelve positive lengths.
* In the mirror case provide `ConsumerKafkaConfig` with the case seeds and set `ConsumerMonitoringTopic` to this same case's producer topic. Use distinct producer and consumer clients. This exercises mirror aggregation on one real cluster without an external replication service. Require mirror mode and exactly one entry at key zero in **each** of the four maps. Wait for all four positive lengths. Extra or missing keys fail the structure check.

For each expected measurement index require `e2eStats[index].Average()` to succeed and `Percentile` for 50 and 99 to succeed with two values. Retain sample count, mean, median and p99 diagnostics. Do not require the measured durations to be positive or prescribe exact live counts. Cancel and join at readiness, then clean up.

### Direct topic manager

Construct a separate `NewTopicManagerFromConfig` per case. Supply non-nil no-op change and done callbacks as in the existing setup. Call `maybeReconcileTopic` synchronously once with a bounded context and require a nil error. Do not start a manager loop or any monitor. Keep the direct manager's admin open through its assertions and close it exactly once.

* **NoTopic** starts with confirmed absence of its unique name. Make no preliminary delete or create call. After the direct pass require fresh metadata with exactly three ready partitions and one replica per partition.
* **IncorrectTopic** creates its own topic with one partition and replication factor one. Check the result and observe exactly partition 0 before the direct pass. After the pass require a replacement topic with exactly three ready partitions and one replica each. This still tests the manager's first reconciliation. The running service case separately proves detection after the broker set is already established.

Retain the manager's `getTopicNumPartitions` check in both cases after reconciliation, under the same deadline, requiring no error and a count of three. Use fixture cleanup for each name. Run all five cases together under the [acceptance procedure](../overview.md).
