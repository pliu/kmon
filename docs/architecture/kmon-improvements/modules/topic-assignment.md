# Managed topic assignment

## Responsibility

Give each partition the same sole replica whenever kmon creates a producer topic from the same set of broker IDs. Make the decision locally in `TopicManager.generatePartitionAssignment`. This is the one place where an unordered set becomes an ordered list of physical targets.

## Interface

Keep the private interfaces in `pkg/kmon/topic_manager.go` and the existing `topicAdmin` abstraction.

| Operation | Contract |
| --- | --- |
| `getAllBrokers` in `topic_metadata.go` | Discover a set of distinct `int32` IDs from the live broker list and usable topic replicas, including replicas absent from the live list. Keep the existing discovery flags and validation. |
| `generatePartitionAssignment(brokerIDs *set.Set[int32])` | Return `[]kmsg.CreateTopicsRequestTopicReplicaAssignment` ordered by partition. The input is the non-nil set selected for this create. There is no error return or retained ordering state. |
| `createTopic(ctx, brokerIDs) error` | Use the generated slice as the single requested topic's `ReplicaAssignment`. Send the request through `tm.admin` and pass the original set to `handleCreateResponse`. |
| `installTopic` in `topic_reconciliation.go` | Use the confirmed visible ID and partition count, remember the accepted set and clear pending repair. The completion callback still receives only the count. |

## Interactions

1. The manager serializes startup, scheduled, direct and incident-driven checks with `reconcileMu`. An ordinary `UNKNOWN_TOPIC_ID` can prompt an early check. A mirror destination incident renews only its consumer. The producer cluster supplies all IDs for managed creation.
2. Reconciliation works with observations of presence, topic ID and partition count, plus unordered broker membership. Keep `Set.Equals`, `isCurrent`, the applied state and pending removal rules independent of the order in which addresses or IDs arrive. An early check of an unchanged installed log can still finish after the named read.
3. For a potential change, keep five matching named observations, the 200 ms pacing, broker revalidation and existing extra checks for stale candidates, inconsistent listings and legacy metadata. Withdraw once upon entering repair. Only the confirmed absence path calls `createTopic` with `tm.pending.brokers`. This includes absence after a confirmed deletion. If another incarnation appears, evaluate that observation first.
4. Set `Topic` to `tm.topicName`, both `NumPartitions` and `ReplicationFactor` to -1 for explicit assignments, and keep `message.timestamp.type=LogAppendTime`, `min.insync.replicas=1` and `retention.ms=1800000`. Configuration entries remain unordered. The order guarantee covers the assignment slice.
5. After a write, confirm what Kafka exposes before installation. The [monitor](monitor-lifecycle.md) continues to send explicitly partitioned probes through the manual partitioner. No assignment lookup runs during sampling, fetching, quantile refresh or a scrape.

## Behavior

### Building each request

Obtain `brokerIDs.Items()` once. It returns a fresh slice, so use the already imported standard library `slices.Sort` to order the `int32` IDs in place by ascending numeric value. Do not change the generic set, mutate Kafka metadata, sort string labels or persist a mapping between passes.

Walk the sorted IDs once. For each zero-based index, use the existing `kmsg.NewCreateTopicsRequestTopicReplicaAssignment` constructor, set `Partition` to the index as an `int32` and set `Replicas` to a one-element slice containing that ID. Append in index order. For N distinct IDs this gives exactly N entries, partitions 0 through N - 1 without gaps, one replica per partition and one partition per broker. Keeping a single replica preserves the ability to observe a stalled broker without automatic failover to a second replica.

| Partition | Replicas for IDs inserted as 11, 2, 7 | Replicas after broker 5 joins |
| ---: | --- | --- |
| 0 | `[2]` | `[2]` |
| 1 | `[7]` | `[5]` |
| 2 | `[11]` | `[7]` |
| 3 | Absent | `[11]` |

A singleton, including ID zero, gets partition 0. A non-nil empty set still yields an empty slice at the helper boundary. Normal discovery rejects an empty broker list, negative node IDs and duplicate live IDs. Preserve validation of replicas and the existing checks against shrinking on incomplete information or deleting while a target is offline. Sorting adds O(N log N) work only when constructing a create request and uses the existing O(N) snapshot and output.

### When a topic can change

| Confirmed state | Existing action to preserve |
| --- | --- |
| Existing topic on the first pass, with no applied baseline and no pending repair | Retain cold provisioning. It can remove an existing topic even with the right count and sorted assignment. Keep the exclusive-name warning. |
| Same installed ID, count and set with no pending repair | Keep the monitor, UUID and windows. Discovery order, valid leader changes and replica placement alone have no effect. |
| New compatible ID after installation, same set and expected count | Adopt in place. Withdraw and install once with a fresh monitor. Preserve records, settings and actual replicas, including a valid unsorted or replicated layout. |
| Confirmed wrong count or genuine membership change | Retain existing correction and pending-repair rules, including ID-fenced deletion where available. Only a subsequent managed create applies the new order. |
| A compatible replacement wins a create race or appears during repair | Confirm it and finish installation. Never force the proposed assignment onto the winner. |
| Uncertain metadata or failed confirmation | Retain the last applied state and retry under existing rules. If already withdrawn, stay withdrawn until successful installation. |

Never compare an existing layout to the generated assignment as a condition of compatibility. Add no reorder pass, deletion, reassignment, configuration write, callback or restart on that basis. Preserve the existing all-zero legacy ID handling, ID retirement and safeguards against deleting a replacement by name.

### Errors and retries

Retain context checks before sending and on return. A transport failure, nil reply, wrong result count or name, or Kafka error other than `TopicAlreadyExists` still fails the create with the existing error wrapping. Keep the numeric error code, optional message and Kafka error identity. Success and `TopicAlreadyExists` both update `previousBrokerSet` and record ID support if the returned ID is nonzero. Only actual create success retires predecessor IDs here. Neither response alone installs a monitor.

Preserve fresh discovery after ambiguous writes, the one-minute pass budget, cancellable five-second failure retry and separate incident retry schedule. Every subsequent create derives its order from the set selected for that request. Repeating a create on an equal set reproduces the exact assignments.

### Operator and repository documentation

During implementation update **Topic ownership and recovery** and **Recognizing a stalled partition** in `README.md`. In **Topic reads and managed writes** in `docs/architecture/kmon/modules/kafka.md`, replace the statement about unstable broker order with the ordering step and its scope. Keep the adoption rules in the service contract and the [measurement guidance](measurements.md) consistent.

Explain the 2, 7, 11 example and that partition history is comparable across kmon creations using this rule with identical broker IDs. Warn that the first new creation after an upgrade can differ from an older layout. Adding, removing or substituting IDs can change the mapping even at equal counts, and external assignment, reassignment or adoption can do so on an unchanged set. Check the actual Kafka assignment before attributing history to a broker. Preserve the startup warning and mirror limitation. Operators need no migration or manual recreation to enable the rule on future creates.
