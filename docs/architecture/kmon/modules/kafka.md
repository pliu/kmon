# Kafka clients

## Responsibility

`pkg/clients/kafka.go` constructs the general and probe clients. `pkg/clients/security.go` adds [TLS and SASL](connection-security.md) to both (item 3). `pkg/kmon/probe_policy.go` supplies capacity and delivery limits. Topic administration uses the producer cluster. A configured mirror consumer always resolves its own destination on the consumer cluster.

## Interface

Keep `clients.KgoClient` limited to `Produce(ctx, record, callback)`, `PollFetches(ctx)` and `Close()`. Produce can block until space or cancellation. The client owns the record through completion. The callback can run inline, asynchronously or during close. A poll must unblock on context cancellation or client close. Tests can supply the existing fakes without implementing admin methods.

| Factory | Settings |
| --- | --- |
| `GetFranzGoClient(cfg, consumeTopics...)` | Return `*kgo.Client` or construction error. Use configured seeds, the config's TLS and SASL settings, manual partitioning, reset at end and optional named subscriptions. |
| `GetProbeClient(cfg, capacity, budget, consumeTopics...)` | Use the common options plus `MaxBufferedRecords` at capacity and both `RecordDeliveryTimeout` and `ProduceRequestTimeout` at the supplied budget, five seconds in production. |

Preserve franz-go v1.19.5 defaults for acknowledgements, idempotence, retries and flushing. Leave automatic topic creation disabled for subscriptions and metadata lookups. Subscribed clients already disable incremental fetch sessions, keep retryable fetch errors and install the `pkg/fetchready.Signal` hook and context. Preserve the [buffered-record wakeup](fetch-recovery.md) for healthy peers. Keep `kadm` v1.16.1 and `kmsg` v1.11.2. Apply security only in the shared `clientOptions`, so no caller can build an unprotected client from a secured config. Both factory signatures stay the same.

## Interactions

| Owner | Clients and lifetime |
| --- | --- |
| Normal monitor | One probe client subscribed to the producer topic, shared by the consumer and all publishers. Close once at teardown. An ID change requires a fresh monitor. |
| Mirror monitor | One unsubscribed probe producer and a separate general consumer subscribed to the destination. Retain a private factory capturing the destination name and consumer seeds to renew just this subscription. The factory captures the loaded consumer settings and reads no secret again. Close the producer if initial consumer construction fails. Each superseded consumer closes once. |
| Topic manager | General client on the producer cluster and `kadm.NewClient` over it. Use the underlying client for explicit `kmsg` operations and the embedded admin for metadata and configuration reads. Closing the wrapper closes the client. Legacy name deletion has a dedicated short-lived client with `RequestRetries(0)`, built from the admin's own options and therefore with the same TLS and SASL. |
| Integration fixture | Independent `kgo` admin transport with case seeds and `RequestRetries(0)`, wrapped by `kadm`. Keep it open through cleanup. Separate bounded clients handle test data. |

Do not put a destination name into producer-side provisioning, even when the two clusters have matching broker numbers or the topic strings coincide. Data clients never issue admin writes. The fixture disables retries on its admin to prevent an ambiguous first create from looking like a definite name collision on a resend. Production limits this special retry policy to legacy name deletion.

## Behavior

### Managed layout validation

Both `readTopic` and the managed entry of `getAllBrokers` call `validateTopic`, a shared validator returning a private snapshot or an error. The same rules apply to both paths, every confirmation sighting and any last-minute recheck.

* Preserve the exact-name, topic error and absence checks below. Keep tracking ID support even from error-bearing replies and remember candidate IDs before validating the partitions as today. Standalone count reads never touch candidate maps.
* Retain `topicObservation` as the comparable identity tuple. In the paired layout index a fresh, immutable copy of the replicas, leader and availability by physical number. Verify nonempty partitions, keys exactly 0 through N − 1, matching embedded names and numbers and nonempty replica lists of distinct, nonnegative IDs. A nonnegative leader must belong to the replicas. Reject invalid offline replica IDs and a purportedly usable leader marked offline.
* A usable leader has no partition error and a valid nonnegative assigned leader. Allow leader −1 without an error, or a partition error matching `kerr.LeaderNotAvailable` through `errors.Is`, as unavailable with a retained assignment. An error wins over a stale assigned leader. Reject other negative sentinels, other partition errors and any topic-level error. A partially available topic needs a nonzero ID and at least one usable leader. If either is missing during leader loss, return an inconclusive result with a wrapped leader error. Include the topic, affected partition and underlying cause where available.
* Preserve validation of unique nonnegative live brokers, replica discovery on other topics, `incomplete`, `presenceConflict`, `offline` and safeguards against downsizing. Include every valid managed replica in the union even if missing from the live list. Keep the live set separately to confirm that a leader is actually available on a listed broker. A missing live target, missing managed leader or reported offline managed replica prevents destructive correction even if the union has the expected size. Unrelated partial metadata still contributes usable IDs and cannot justify shrinkage.
* On full checks require the managed named and listed evidence to agree on presence, ID, count and per-partition replica membership before using an assignment. Compare replica sets ignoring order. Leadership can recover or change within the same assignment. Verify at least one common usable partition backed by live leadership when accepting degraded evidence. Treat a changed assignment during confirmation as a new candidate for placement, without inferring a topic replacement. On contradiction retry with fresh evidence. A partial read never replaces a confirmed layout. Preserve the existing paced propagation checks on a presence conflict.
* Do not put a slice, map, pointer equality or a degradation flag into the identity comparisons used by `confirmTopicState`, the early return, retired-ID suppression, `isCurrent` or the legacy post-delete wait. A change of leadership alone cannot trigger a restart. Keep discovery and unconfirmed snapshots private to the serialized pass. Placement publication consumes only the [confirmed layout](service.md#monitor-handoff-and-shutdown).

### Startup configuration read

The private `topicAdmin` includes `DescribeTopicConfigs(context.Context, ...string) (kadm.ResourceConfigs, error)` from the pinned `kadm.Client`. Use the existing producer admin and the remaining pass context, for exactly the configured source name. The principal needs `DescribeConfigs` access to this topic. The operator guide documents that prerequisite and the retry behavior, along with the other [permissions](connection-security.md#permissions). Never log returned configuration contents.

Read effective top-level values for [the three managed keys](topic-assignment.md#startup-compatibility) only when deciding suitability of a structurally matching startup candidate or retrying that original mismatch. A value inherited from a default counts. Ignore synonyms and other keys. Require a successful request, exactly one matching resource with no resource error and one readable, nonsensitive value per required key. Parse the two integer values as signed decimal and compare numerically. Treat overflow, a minimum in-sync count below one or retention below −1 as malformed. Compare the timestamp type with the emitted Kafka name. A recognized different type such as `CreateTime` or a different valid number is a mismatch. Missing, duplicate, nil, malformed or unknown values, authorization errors, partial shard failures and timeouts are inconclusive. A settings lookup cannot establish absence.

Take the first reading after initial discovery. For a settings mismatch require the same mismatch after the fifth sighting, before final discovery. A different result invalidates the decision. Revalidate consistent identity and layout after the read. Configuration is name-based, so this sequence reduces races but cannot atomically fence a concurrent settings change. Keep exclusive management. No configuration reads on ordinary current checks, compatible running replacements, the normal post-create path, probes, HTTP or the mirror destination.

### Topic reads and managed writes

* Use fresh `ListTopics(ctx, configuredName)`. Check the request, exact named entry and topic error. Only the named `kerr.UnknownTopicOrPartition` with a zero topic ID and no partitions indicates absence. A missing entry, permission failure, request-level unknown error, empty successful layout, unaccepted partition error or malformed response is inconclusive. For a usable present observation apply the managed layout checks above. Return count and the 16-byte `kadm.TopicID` from that same response. Compare IDs by value. String forms are for diagnostics.
* Discover the broker set as in [Service](service.md). Keep unavailable replica IDs in the union. A failed discovery does not shrink the intended layout.
* For each [managed create](topic-assignment.md), sort a fresh copy of the selected broker IDs in ascending numeric order. Use each ID as the sole replica of the partition at its zero-based index. For IDs 11, 2 and 7, partitions 0, 1 and 2 get replica lists `[2]`, `[7]` and `[11]` respectively. Set both creation count fields to -1. Set `message.timestamp.type=LogAppendTime`, `min.insync.replicas=1` and `retention.ms=1800000`.
* The mapping repeats across kmon creates under this rule with identical broker IDs. The first create after an upgrade can differ from older layouts. Adding, removing or substituting IDs can change the mapping even at the same count. External assignments and reassignments can differ on the same broker set. A running manager adopts a compatible replacement with its actual placement. Placement alone never triggers a write or monitor replacement. Compare the [confirmed broker mapping](measurements.md#broker-attribution) with Kafka if placement may have changed recently.
* On ID-capable clusters use `kmsg.DeleteTopicsRequest` v6 for a confirmed destructive correction. Supply one entry in `Topics` with the observed nonzero `TopicID`, a nil name and no legacy name list. Check transport, negotiated response version, cardinality, returned identity and error code. A missing target ID or unknown topic requires a fresh lookup by the configured name. It cannot prove that name is still absent. A rejected or downgraded ID operation must never be retried as a name deletion against an identified log. For legacy metadata with no IDs, retain the checked single-name `kadm.DeleteTopic` only for the confirmed provisioning or incompatible-layout path after revalidation. Accept an already missing target and verify state again.
* For `kmsg.CreateTopicsRequest`, check transport failure, nil response, exactly one result and its code. Preserve Kafka error identity for wrapping and include the numeric code even if the message is nil or the code is unknown. Accept success or `TopicAlreadyExists` subject to the visibility and layout checks in the manager. Never treat a transport timeout as evidence that a mutation did or did not commit.
* Neither changing a compatible ID nor discovering confirmed absence requires a deletion. Keep fixture fault operations separate from these production decisions.

### Producer limits

The existing manual partitioner requires consistency. In the pinned producer this selects the complete partition list, including errored entries, so partition 2 stays partition 2 when 1 is offline. Preserve the real client routing, retry and metadata refresh behavior. Do not create one client per broker or filter the target list.

For `P` physical partitions the shared capacity is **B = max(10000, P + 1)**. For positive P the per-partition reservation limit is **L = min(64, floor((B - 1) / P))**. A zero-partition monitor skips division and starts no workers. The private capacity override must exceed P or `probePartitionLimit` panics. Mirror aggregation has no effect on these limits.

| P | B | L | Maximum reservations |
| ---: | ---: | ---: | ---: |
| 3 | 10,000 | 64 | 192 |
| 200 | 10,000 | 49 | 9,800 |
| 10,000 | 10,001 | 1 | 10,000 |
| 3 in the small fake | 5 | 1 | 3 |

In the pinned producer, `finishRecordPromise` decrements the buffered count after the serialized callback returns. One spare slot covers reuse while the callback finishes. Thus P × L + 1 fits in B. Queued, blocked and submitted attempts all occupy reservations. With three partitions at 10 ms, a stalled partition rejects its 65th attempt 640 ms after its first. At the default 100 ms the five-second deadline arrives earlier.

Kafka's delivery timeout can depend on batch progress, retries and safe points for idempotent writes. The broker request timeout also allows network overhead. The [monitor](monitor.md) enforces the absolute application deadline from admission. A local timeout alone cannot free a submitted record's slot. Keep the client running and let callbacks return capacity. Avoid global flushes, aborts, requeues or client resets for ordinary delivery errors.
