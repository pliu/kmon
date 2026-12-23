# Managed topic assignment

## Responsibility

Give each partition the same sole replica whenever kmon creates a producer topic from the same set of broker IDs. Make the decision locally in `TopicManager.generatePartitionAssignment`. This is the one place where an unordered set becomes an ordered list of physical targets. Item 1 also verifies whether an existing topic is suitable on startup. Item 6 publishes the observed assignment for ordinary monitors.

## Interface

Keep the private creation interfaces in `pkg/kmon/topic_manager.go` and extend `topicAdmin` only for the [startup settings read](kafka.md#startup-configuration-read).

| Operation | Contract |
| --- | --- |
| `getAllBrokers` in `topic_metadata.go` | Discover a set of distinct `int32` IDs from the live broker list and usable topic replicas, including replicas absent from the live list. Carry separate live membership, degradation and the validated managed layout alongside the existing discovery flags. |
| `generatePartitionAssignment(brokerIDs *set.Set[int32])` | Return `[]kmsg.CreateTopicsRequestTopicReplicaAssignment` ordered by partition. The input is the non-nil set selected for this create. There is no error return or retained ordering state. |
| `createTopic(ctx, brokerIDs) error` | Use the generated slice as the single requested topic's `ReplicaAssignment`. Send the request through `tm.admin` and pass the original set to `handleCreateResponse`. |
| `installTopic` in `topic_reconciliation.go` | Use the confirmed visible ID and partition count, remember the accepted set and clear pending repair. The completion callback still receives only the count. Item 6 sends confirmed placement separately, also when a full pass keeps the monitor. |

## Interactions

1. The manager serializes startup, scheduled, direct and incident-driven checks with `reconcileMu`. An ordinary `UNKNOWN_TOPIC_ID` can prompt an early check. A mirror destination incident renews only its consumer. The producer cluster supplies all IDs for managed creation.
2. Reconciliation works with observations of presence, topic ID and partition count, plus unordered broker membership. Keep `Set.Equals`, `isCurrent`, the applied state and pending removal rules independent of the order in which addresses or IDs arrive. An early check of an unchanged installed log can still finish after the named read.
3. For a potential change, keep five matching named observations, the 200 ms pacing, broker revalidation and existing extra checks for stale candidates, inconsistent listings and legacy metadata. Withdraw once upon entering repair. Only the confirmed absence path calls `createTopic` with `tm.pending.brokers`. This includes absence after a confirmed deletion. If another incarnation appears, evaluate that observation first.
4. Set `Topic` to `tm.topicName`, both `NumPartitions` and `ReplicationFactor` to -1 for explicit assignments, and keep `message.timestamp.type=LogAppendTime`, `min.insync.replicas=1` and `retention.ms=1800000`. Configuration entries remain unordered. The order guarantee covers the assignment slice.
5. After a write, confirm what Kafka exposes before installation. The [monitor](monitor-lifecycle.md) continues to send explicitly partitioned probes through the manual partitioner. No assignment lookup runs during sampling, fetching, quantile refresh or a scrape.

## Behavior

### Building each request

Obtain `brokerIDs.Items()` once. It returns a fresh slice, so use the already imported standard library `slices.Sort` to order the `int32` IDs in place by ascending numeric value. Do not change the generic set, mutate Kafka metadata or sort string labels. Never use a previously exported assignment to generate a create request.

Walk the sorted IDs once. For each zero-based index, use the existing `kmsg.NewCreateTopicsRequestTopicReplicaAssignment` constructor, set `Partition` to the index as an `int32` and set `Replicas` to a one-element slice containing that ID. Append in index order. For N distinct IDs this gives exactly N entries, partitions 0 through N - 1 without gaps, one replica per partition and one partition per broker. Keeping a single replica preserves the ability to observe a stalled broker without automatic failover to a second replica.

| Partition | Replicas for IDs inserted as 11, 2, 7 | Replicas after broker 5 joins |
| ---: | --- | --- |
| 0 | `[2]` | `[2]` |
| 1 | `[7]` | `[5]` |
| 2 | `[11]` | `[7]` |
| 3 | Absent | `[11]` |

A singleton, including ID zero, gets partition 0. A non-nil empty set still yields an empty slice at the helper boundary. Normal discovery rejects an empty broker list, negative node IDs and duplicate live IDs. Preserve validation of replicas and the existing checks against shrinking on incomplete information or deleting while a target is offline. Sorting adds O(N log N) work only when constructing a create request and uses the existing O(N) snapshot and output.

### Startup compatibility

Reuse on **healthy restarts and degraded starts** requires the settings and physical coverage of a managed create. Keep its actual order, including an older unsorted assignment. This check applies to the producer cluster in either mode.

| Evidence | Required for startup reuse |
| --- | --- |
| Identity and visibility | Confirm a nonempty exact-name layout and stable identity under the [manager rules](service.md#startup-and-degraded-operation). At least one partition has usable leadership. Preserve the guarded healthy legacy path. |
| Coverage | Exactly as many contiguous physical partitions as discovered broker IDs. Every partition has one sole replica. Taken together those replicas cover each discovered ID exactly once, including known offline IDs. Compare sets, never ranks. |
| Effective settings | `message.timestamp.type=LogAppendTime`, `min.insync.replicas=1` and `retention.ms=1800000`. Use the same constants as creation. Other settings and existing data do not matter. |

An empty, malformed or contradictory assignment is inconclusive. A well-formed, stable multi-replica layout, repeated sole broker across partitions, wrong count or proven different managed setting is a mismatch for **initial provisioning**. Correct only after the [healthy revalidation and deletion checks](service.md#confirmation-writes-and-retries). During an outage leave an unsuitable topic untouched. Unknown values or denied reads must never authorize deletion.

The running replacement policy remains more permissive. Once installed, a monitor can keep running through a reassignment, or adopt a compatible external replacement with different settings or replication. A subsequent fresh process checks suitability again. Document this distinction and the exclusive topic requirement in the README.

### When a topic can change

| Confirmed state | Manager action |
| --- | --- |
| Compatible existing topic on the first pass | Adopt in place and record the full broker set. Never correct merely because the prior set is nil. |
| Same installed ID, count and set with no pending repair | Keep the monitor, UUID and windows. Discovery order, valid leader changes and replica placement alone have no lifecycle effect. Update confirmed broker labels. |
| New compatible ID after installation, same set and expected count | Adopt in place. Withdraw and install once with a fresh monitor. Preserve records, settings and actual replicas, including a valid unsorted or replicated layout. |
| Confirmed wrong count or genuine membership change | Under healthy conditions retain correction and pending-repair rules, including ID-fenced deletion where available. Only a subsequent managed create applies the new order. |
| A compatible replacement wins a create race or appears during repair | Confirm it and finish installation. Never force the proposed assignment onto the winner. |
| Uncertain metadata or failed confirmation | Retain the last applied state and retry under existing rules. If already withdrawn, stay withdrawn until successful installation. |

Never compare an existing layout to the sorted sequence as a condition of compatibility. Add no reorder pass, deletion, reassignment, configuration write, lifecycle callback or restart on that basis. Preserve the existing all-zero legacy ID handling, ID retirement and safeguards against deleting a replacement by name.

### Errors and retries

Retain context checks before sending and on return. A transport failure, nil reply, wrong result count or name, or Kafka error other than `TopicAlreadyExists` still fails the create with the existing error wrapping. Keep the numeric error code, optional message and Kafka error identity. Success and `TopicAlreadyExists` both update `previousBrokerSet` and record ID support if the returned ID is nonzero. Only actual create success retires predecessor IDs here. Neither response alone installs a monitor.

Preserve fresh discovery after ambiguous writes, the one-minute pass budget, cancellable five-second failure retry and separate incident retry schedule. Every subsequent create derives its order from the set selected for that request. Repeating a create on an equal set reproduces the exact assignments.

### Comparing measurements

The first create after an upgrade can differ from an earlier layout produced by map iteration. The numeric ordering rule applies automatically on future creates. A broker's rank can change when IDs change, even at the same count. External placement, reassignment or adoption can change it on an unchanged set. Use the [information gauge](measurements.md#broker-attribution) at each time, or check actual assignments for both periods before comparing a partition's [measurements](measurements.md) for a broker. In mirror mode the rule covers the producer topic only and the aggregate label zero cannot identify a broker.

See [Kafka clients](kafka.md#topic-reads-and-managed-writes) for request validation and [verification](verification.md#assignment-and-adoption-regressions) for the ordering and adoption cases.
