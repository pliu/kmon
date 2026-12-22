# Kafka clients

## Responsibility

`pkg/clients/kafka.go` constructs the general and probe clients. `pkg/kmon/probe_policy.go` supplies capacity and delivery limits. Topic administration uses the producer cluster. A configured mirror consumer always resolves its own destination on the consumer cluster.

## Interface

Keep `clients.KgoClient` limited to `Produce(ctx, record, callback)`, `PollFetches(ctx)` and `Close()`. Produce can block until space or cancellation. The client owns the record through completion. The callback can run inline, asynchronously or during close. A poll must unblock on context cancellation or client close. Tests can supply the existing fakes without implementing admin methods.

| Factory | Settings |
| --- | --- |
| `GetFranzGoClient(cfg, consumeTopics...)` | Return `*kgo.Client` or construction error. Use configured seeds, manual partitioning, reset at end and optional named subscriptions. |
| `GetProbeClient(cfg, capacity, budget, consumeTopics...)` | Use the common options plus `MaxBufferedRecords` at capacity and both `RecordDeliveryTimeout` and `ProduceRequestTimeout` at the supplied budget, five seconds in production. |

Preserve franz-go v1.19.5 defaults for acknowledgements, idempotence, retries and flushing. Leave automatic topic creation disabled for subscriptions and metadata lookups. Keep `kadm` v1.16.1 and `kmsg` v1.11.2.

## Interactions

| Owner | Clients and lifetime |
| --- | --- |
| Normal monitor | One probe client subscribed to the producer topic, shared by the consumer and all publishers. Close once at teardown. An ID change requires a fresh monitor. |
| Mirror monitor | One unsubscribed probe producer and a separate general consumer subscribed to the destination. Retain a private factory capturing the destination name and consumer seeds to renew just this subscription. Close the producer if initial consumer construction fails. Each superseded consumer closes once. |
| Topic manager | General client on the producer cluster and `kadm.NewClient` over it. Use the underlying client for explicit `kmsg` operations. Closing the wrapper closes the client. |
| Integration fixture | Independent `kgo` admin transport with case seeds and `RequestRetries(0)`, wrapped by `kadm`. Keep it open through cleanup. Separate bounded clients handle test data. |

Do not put a destination name into producer-side provisioning, even when the two clusters have matching broker numbers or the topic strings coincide. Data clients never issue admin writes. The fixture's disabled admin retries prevent an ambiguous first create from looking like a definite name collision on a resend. This is a test-only setting.

## Behavior

### Topic reads and managed writes

* Use fresh `ListTopics(ctx, configuredName)`. Check the request, exact named entry and topic error. Only the named `kerr.UnknownTopicOrPartition` without contradictory partition data indicates absence. A missing entry, permission failure, request-level unknown error, empty successful layout, partition error or malformed response is inconclusive. For a usable present observation validate contiguous partition numbers, topic and partition identities, leaders and replica information. Return count and the 16-byte `kadm.TopicID` from that same response. Compare IDs by value. String forms are for diagnostics.
* Discover the broker set as in [Service](service.md). Keep unavailable replica IDs in the union. A failed discovery does not shrink the intended layout.
* For each [managed create](topic-assignment.md), sort a fresh copy of the selected broker IDs in ascending numeric order. Use each ID as the sole replica of the partition at its zero-based index. For IDs 11, 2 and 7, partitions 0, 1 and 2 get replica lists `[2]`, `[7]` and `[11]` respectively. Set both creation count fields to -1. Set `message.timestamp.type=LogAppendTime`, `min.insync.replicas=1` and `retention.ms=1800000`.
* The mapping repeats across kmon creates under this rule with identical broker IDs. The first create after an upgrade can differ from older layouts. Adding, removing or substituting IDs can change the mapping even at the same count. External assignments and reassignments can differ on the same broker set. A running manager adopts a compatible replacement with its actual placement. Placement alone never triggers a write or monitor replacement. Check Kafka placement before attributing partition history to a broker.
* On ID-capable clusters use `kmsg.DeleteTopicsRequest` v6 for a confirmed destructive correction. Supply one entry in `Topics` with the observed nonzero `TopicID`, a nil name and no legacy name list. Check transport, negotiated response version, cardinality, returned identity and error code. A missing target ID or unknown topic requires a fresh lookup by the configured name. It cannot prove that name is still absent. A rejected or downgraded ID operation must never be retried as a name deletion against an identified log. For legacy metadata with no IDs, retain the checked single-name `kadm.DeleteTopic` only for the confirmed provisioning or incompatible-layout path after revalidation. Accept an already missing target and verify state again.
* For `kmsg.CreateTopicsRequest`, check transport failure, nil response, exactly one result and its code. Preserve Kafka error identity for wrapping and include the numeric code even if the message is nil or the code is unknown. Accept success or `TopicAlreadyExists` subject to the visibility and layout checks in the manager. Never treat a transport timeout as evidence that a mutation did or did not commit.
* Neither changing a compatible ID nor discovering confirmed absence requires a deletion. Keep fixture fault operations separate from these production decisions.

### Producer limits

For `P` physical partitions the shared capacity is **B = max(10000, P + 1)**. For positive P the per-partition reservation limit is **L = min(64, floor((B - 1) / P))**. A zero-partition monitor skips division and starts no workers. The private capacity override must exceed P or `probePartitionLimit` panics. Mirror aggregation has no effect on these limits.

| P | B | L | Maximum reservations |
| ---: | ---: | ---: | ---: |
| 3 | 10,000 | 64 | 192 |
| 200 | 10,000 | 49 | 9,800 |
| 10,000 | 10,001 | 1 | 10,000 |
| 3 in the small fake | 5 | 1 | 3 |

In the pinned producer, `finishRecordPromise` decrements the buffered count after the serialized callback returns. One spare slot covers reuse while the callback finishes. Thus P × L + 1 fits in B. Queued, blocked and submitted attempts all occupy reservations. With three partitions at 10 ms, a stalled partition rejects its 65th attempt 640 ms after its first. At the default 100 ms the five-second deadline arrives earlier.

Kafka's delivery timeout can depend on batch progress, retries and safe points for idempotent writes. The broker request timeout also allows network overhead. The [monitor](monitor.md) enforces the absolute application deadline from admission. A local timeout alone cannot free a submitted record's slot. Keep the client running and let callbacks return capacity. Avoid global flushes, aborts, requeues or client resets for ordinary delivery errors.
