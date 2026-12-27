# Fetch errors and recovery

## Responsibility

`Monitor.consumeLoop` must account for each surfaced error, keep healthy records flowing and limit work when Kafka repeatedly rejects an old topic ID. Keep one consumer goroutine. The normal consumer wakes the [producer topic manager](service.md). The mirror consumer can renew its own subscription without touching the producer.

## Interface

| Private boundary | Contract |
| --- | --- |
| Poll | Call `consumerClient.PollFetches(ctx)` with the monitor context. The batch belongs to this loop. |
| Batch handling | Use one observation time for the poll, visit all errors and all records, and return a summary with the number of real errors, presence of records, terminal status and first stale error for the subscription, including its reported topic and partition. Keep no record buffers. |
| Incident | The loop keeps a private set of affected physical partitions for the one subscribed topic. No other goroutine reads this set. Publish an immutable descriptor containing monitor UUID, consumed topic, first partition, first error and first observation time through a private atomic pointer. Nil means clear. Each new incident gets a distinct descriptor. |
| Normal notification | KMon attaches a private nonblocking wake callback before publishing the monitor. The callback signals the manager's buffered channel of capacity one. The manager reads the current descriptor through the current monitor. |
| Mirror renewal | `NewMonitorFromConfig` retains a private factory returning a fresh `clients.KgoClient` or error for the configured consumer seeds, topic and [loaded TLS and SASL settings](connection-security.md#interactions). Only the consumer goroutine invokes it. |
| Timing and observation | Default the private delay function to the context-aware `waitForDelay`. Use `monitorClock.now` for batch and retry times. Allow a per-instance incident observer installed before start for deterministic tests. Production emits a structured warning with `phuslu/log`. |

The monitored name in normal mode is `producerMonitoringTopic`. In mirror mode it is `consumerMonitoringTopic`, potentially on an unrelated cluster. Prefer the reported fetch topic in the warning and fall back to the configured subscription for an empty topic. Unexpected topics still contribute reported failures. Only the configured subscription can request recovery. A producer layout accepted with an unavailable broker uses the same subscription and physical indices throughout recovery. For injected clients lacking configuration use the reported topic for diagnostics. If an injected mirror has no configured destination name, the first reported stale topic identifies the incident. Nil recovery hooks are safe. Standalone injected consumers still classify, count, log and pace errors. KMon owns managed provisioning.

## Interactions

```mermaid
flowchart TD
    P[Poll while live] --> T{Shutdown result}
    T -->|yes| X[Return]
    T -->|no| E[Count each real error]
    E --> R[Handle every record]
    R --> I[Update incident and signal once]
    I --> B{Errors without records}
    B -->|yes| W[Wait or cancel]
    B -->|no| N[Continue if live]
    W -->|elapsed| N
    N --> P
```

1. Check the context before polling and immediately after return. Stop on cancellation, context expiry or `Fetches.IsClientClosed()`. In franz-go the synthetic terminal response normally has one partition. Use `errors.Is` for wrapped `context.Canceled`, `context.DeadlineExceeded` and `kgo.ErrClientClosed`. These are control results. If a fake mixes one into an otherwise live batch, ignore that entry, finish real entries and exit without another poll. A cancelled parent takes precedence over a returned batch.
2. Capture the local poll time before logging, signaling or waiting. Use `EachError` once, or an equivalent single traversal of partition errors. For **every** nonterminal occurrence increment `ConsumeMessageFailureCount` once with `partitionLabel(measurementPartition(int(reportedPartition)))`. Preserve the reported decimal number in normal mode, even for a topic-level negative value. Errors require no statistic lookup. Mirror mode always maps to `"0"`. A broker `kerr.RequestTimedOut` is a real fetch error. Never use a batch's first error as the whole count.
3. Recognize `errors.Is(err, kerr.UnknownTopicID)` as the stale-ID signal. Save the first affected topic, error and poll time even when several partitions fail. Other fetch errors only affect failure accounting and error-only pacing. In particular, an ordinary leader outage and `UnknownTopicOrPartition` from a fetch are insufficient evidence to recreate a topic.
4. Visit `EachRecord` independently of errors, even if records and errors share a fetch. Pass each record to [the existing eligibility and correlation path](measurements.md) with that same poll time. Track whether Kafka supplied records before filtering. Never return early on the first Kafka error or let an early wake cancel processing of its accompanying records. If shutdown wins, stop new work.
5. Publish any newly opened incident, warn once and route recovery. After **an error-only poll** request a 200 ms delay before polling again. Double consecutive waits to 400 ms, 800 ms and a one-second cap. Use a stopped-on-exit timer selectable on context cancellation. Preserve `waitAfterErrors` and the existing `pkg/fetchready` hook. During ordinary errors a buffered record cancels only the delay, including a record buffered before arming. This keeps an unavailable partition from delaying its healthy peers. Stale-ID polls and clients without the hook wait the full delay. Recheck the parent context on wake. A poll with records or no real errors resets the delay. A mixed batch has no backoff, including when a record is ultimately filtered. Empty successful polls add nothing. Ordinary blocking polls, sample ticks, producer callbacks and deadline processing keep their own timing.

## Behavior

### One incident, independent counts

The incident starts with the first live `UNKNOWN_TOPIC_ID` on the subscription. Log the **actual affected topic and Kafka error**, including the symbolic error name, with UUID and first physical partition for diagnosis. Do this once across repeated polls, partitions and mixed batches. Every occurrence still contributes a failure. Keep the descriptor's original time for the whole incident. A repeated error neither replaces the descriptor nor calls the wake callback again. Avoid per-poll logging, synchronous admin work and spawning goroutines from the error callback.

For the same subscription, remember partitions reporting a stale ID. A later poll free of stale errors with records from an affected partition clears that partition's outstanding indication. A topic-level indication can clear on any subsequent clean data for that topic. Clear the descriptor once all affected partitions have progressed. Empty polls, retry timers, unrelated healthy peers and data in a stale batch cannot rearm logging. On a renewed mirror subscription, clean data from the new subscription resolves the old incident even if the replacement has fewer partitions. Retirement ends the monitor's incident. A subsequent independent stale ID after recovery warns and wakes again.

### Managed subscription

Store the descriptor before signaling. Nonblocking send to a full channel succeeds logically because the pending wake reads the latest active state. The service loads the current pointer, its descriptor and the pointer again to obtain a coherent pair. Ignore an obsolete pointer, a cleared incident or a mirror notification. Never close the shared wake channel while retiring monitors can still signal. No signal carries a delete instruction. A stale observation only accelerates the same named metadata check that the scheduled loop performs.

The manager serializes pending and in-flight work and owns a single paced retry for a still-open incident when propagation lags. A delayed signal from a retired monitor cannot cause an extra replacement. Once the new monitor is active, its first incident can wake the manager even if a previous wake was buffered. A normal monitor must never close or swap its own shared producer in response to a fetch error.

### Mirror subscription

A destination ID failure has no bearing on the producer broker set or producer topic ID. On opening an incident, request one renewal locally. Finish the whole batch first. Observe any required error-only delay, then renew before the next poll. With a mixed batch process all records and proceed directly. Build a new general consumer subscribed **by name** at the normal reset-at-end offset. A new subscription gets fresh destination metadata without the old client's topic ID. Leave auto-creation off. Reuse the TLS and SASL material loaded at startup. If the name is absent, keep the new subscription waiting for its operator to create it. No destination admin writer, source reconciliation request or second producer is involved.

The consumer loop alone swaps its dedicated client between polls. Construct before replacing. On failure retain the old client and report the construction error once for the incident, separately from the stale-ID warning. On cancellation during construction close any unused new client and exit. On success assign the new client and close the retired client once outside the monitor lock. Teardown reads the remaining client only after joining this loop. Keep the producer, UUID, pending probes, history, statistic windows and aggregation key zero. Do not rerun producer warmup. A fresh subscription can miss records sent during the gap. New probes carried to the recreated destination demonstrate resumed measurement.

Coalesce errors across mirror partitions into one renewal. If construction failed or a renewed client itself continues to report a stale ID during propagation, retry only on continuing stale evidence with cooldowns of one, two, four, eight, sixteen, thirty-two and then sixty seconds, measured from the preceding attempt. Check eligibility between polls without sleeping on mixed batches. No queue of clients or timer per partition. A new client's clean data ends the cooldown. Do not renew repeatedly on unknown name, ordinary fetch failure or empty polls. Configured mirror monitors have this behavior even when started outside KMon.

A consumer that cannot authenticate or verify the destination is not a fetch error. franz-go retries its metadata request internally and `PollFetches` keeps waiting, so there is no failure count, incident, warning or renewal. Readiness stays at 503. The README documents [this symptom](connection-security.md#failure-at-runtime).
