# Kafka-free tests

## Responsibility

Exercise real polling, measurements, incident routing, manager decisions and bounded publishing without Kafka or elapsed recovery sleeps. Include these tests in both ordinary and tagged binaries. Keep all [real Kafka cases](integration-tests.md).

## Interface

Use package `kmon`, Go testing and **testify/require** in the test goroutine. Send worker observations over channels or read locked snapshots. Register cancellation and joins before launching work. Use the existing bounded `await` and `runPromptly` watchdogs for hangs. Never reset global metrics or logging while other tests run.

| Support | Contract |
| --- | --- |
| `manualClock` | Set a known time, advance it, expire due children and pause notifications independently of callbacks. Keep real parent cancellation and hook-stop behavior. |
| `probeClient` | Copy records, support blocking, inline errors or success, withheld and repeated callbacks, and count close and active calls. Serialize callbacks outside the state lock. |
| Poll script | Send arbitrary `kgo.Fetches` through the fake. Expose every poll entry. Use the next entry as a processing barrier only when a repoll is expected. Signal wait entry, duration, release, cancellation and loop exit separately. |
| Counter snapshots | Extend `readMeasurementCounts` checks to accept explicit consume failure deltas. Preserve zero expectations elsewhere. Snapshot Prometheus counters with `Write` before and after, including each label under test. Run these cases sequentially. |
| Incident and manager controls | Use a per-monitor warning sink capturing the actual topic and error, a counted wake and a scripted admin behind private read, delete and create operations. Inspect call order, identities, callbacks and cancellations. Gate waits and ticks with controlled signals. |
| `outageClient` | Enforce the shared buffer and record waits, submissions, acknowledgements, callbacks, current and peak occupancy per partition and in total. Release only after the first callback exits. |

## Interactions

Drive `consumeLoop` with `startTestConsumer` and raw batches. Its existing `deliver` helper awaits the next poll and would deadlock a test holding backoff. Keep it for clean records. For held probes coordinate sender callbacks, fake time, the poll barrier and repeated copies. For lifecycle tests drive `Start` and its actual three-second timer request separately from direct admission rounds.

Consolidate the four redundant `TestHandleConsumedRecord`, `TestHandleConsumedRecordMirrored`, `TestPublishProbeBatch` and `TestPublishProbeBatchMirrored` cases into `TestProbeMeasurements` and the new mixed-poll cases. Remove their duplicate traffic loops and wrappers after transferring any unique checks. Retain the `MockKgoClient` needed by policy and tagged observation tests. Preserve both modes, three healthy rounds on all partitions, delivery topic, physical target, UUID, decimal send time, acknowledgement counts, foreign-key rejection and closure counts. Use exact clock-based wire values including mirror uniqueness. Keep a production-clock timestamp check on an existing real-clock submission. Never assume cross-partition submission order.

## Behavior

### Fetch regression matrix

Run both modes through the real loop. For accounting and pacing, inject clients without automatic mirror renewal. In normal mode attach a counted manager wake. In mirror mode require zero producer wakes and test the configured renewal path separately. Use fresh monitors and counter baselines. Check **all four** window families, counter differences and unchanged labels after each processing barrier.

1. **Error only.** Deliver three errors across multiple fetches, including two occurrences on partition 2 and one on partition 1. Mix a wrapped `kerr.UnknownTopicID`, another stale ID and a real non-stale Kafka error. Expect normal failure deltas [0, 1, 2] and mirror [3, 0, 0], no consumes, no producer deltas and no samples. Cover a reported partition outside the maps, including -1, separately. Check it as reported in normal mode and exclusively at zero in mirror mode.
2. **Repeated stale IDs.** Block the injected delay when the first batch has been accounted for. Require exactly one poll, a 200 ms requested delay and no second poll entry before release. Queue a result and release the wait. Drive repeated errors through 400 ms, 800 ms and the one-second cap. Require one warning containing the consumed name and actual error and, in normal mode, one wake for the unresolved incident. Count every failure even with the wake slot full or reconciliation blocked. Use the real delay helper with a long budget and an entry barrier to verify prompt cancellation. Cancel during a held delay without releasing it and require exit, no repoll, no additional failure and one close per client.
3. **Mixed.** Return a healthy acknowledged local record on partition 0, stale and ordinary errors on 1 and 2, another eligible record on 2, a foreign key, malformed value and a known failed timestamp. Include records and an error in the same fetch. Relative to the prepared baseline, expect two consume successes and two failures, normal successes [1, 0, 1] and failures [0, 1, 1], or both [2, 0, 0] in mirror mode. Only the two eligible records add the three fetch samples. Acknowledgement windows remain unchanged. Verify the next poll arrives without a wait and can process more healthy traffic while recovery is pending.
4. **Incident boundaries.** Other healthy partitions, empty polls and mixed stale polls cannot generate repeated warnings. Deliver clean records for affected partitions, then another stale event. Require a second warning and, in normal mode, a second wake, with the initial delay restored. Verify an ordinary fetch error alone has no recovery effect. Exercise a poll with only cancellation, deadline expiry or client closure, wrapped control results and cancellation concurrent with a poll return. Require clean exit and zero synthetic failures.
5. **Mirror renewal.** Script a separate producer and old and new consumers with different destination and source names. Force a construction failure, a stale retry during cooldown, then successful renewal and local data on another partition. Check bounded factory calls, label zero, unchanged source producer and UUID, no producer wake or provisioning and one close per created client. Cover cancellation during renewal and old consumer shutdown. Prove that an error and healthy records in one poll are processed before renewal.

### Identity and lifecycle

Run a successful initial installation and supply subsequent metadata without Kafka. Drive the normal scheduled path **without** an incident and also drive a blocked early check with a burst of stale responses. Verify the early signal arrives before any ticker event. A fake timer can exercise first-read-old followed by visible replacement and repeated no-op checks without waiting a production interval.

| Script | Required evidence |
| --- | --- |
| Applied ID A, unchanged count and brokers, then confirmed B and two additional passes seeing B | Exactly one withdrawal and fresh installation for B, zero writes, stable pointer and UUID on repeat. Include concurrent ticker and early wake and a late signal from A. |
| Short absence or stale metadata followed by A | No withdrawal, provisioning or UUID change. A confirmed missing name calls create without delete, installs the visible ID once and stays stable. |
| External B appears during absence checks, after an ambiguous write or via `TopicAlreadyExists` | Reobserve and adopt compatible B intact, including on retry with `reconciling` set. Never delete B using stale evidence about A. |
| Wrong count or real broker-set change | Correct the observed incarnation only. Exercise ID-specific delete, missing target and replacement during the write. Recheck layout and post-create ID before commit. |
| Request errors, malformed replies, missing named entry, partition errors, unexpected zero ID or leader loss | Keep known identity and live monitor. No destructive decision. Cover legacy all-zero metadata and a broker absent from the live list but present in replicas. |
| Shutdown and retry | Pre-cancelled waits and checks exit before locking or Kafka. Cancel during retry, incident timer and metadata pacing. Check unlock on errors, admin close, no late work or duplicate callback. |

Keep `TestTopicManagerCreateResponse` transport, cardinality, error identity, missing detail and accepted-set checks. Keep `TestKMonLifecycle` concurrent pointer snapshots, nil transitions, distinct UUIDs, disjoint statistic maps and joining all launches after registration finishes. Cover a wake racing withdrawal and root cancellation.

### Existing delivery and outage guarantees

* Preserve option and capacity checks for zero, small, invalid and large topologies, mirror and normal settings, general client defaults and invalid seeds. Inspect options offline and close all clients.
* Exercise blocking inside Produce, a withheld callback, queue expiry without a send and `ErrMaxBuffered` returning a changed partition. Attribute to the captured target once. Verify success just before expiry, failure at equality or later with a delayed handler, expiry without a later tick, either notification order, duplicate callbacks and reservation reuse.
* Keep held fetch before success, error or expiry, valid fetch over five seconds later, original observation times, malformed timestamps, concurrent deliveries, reordered mirror callbacks and equal or regressing clocks. Check history capacity, eviction, cutoff, out-of-order insertions and replay.
* Cancel before startup, at warmup, during polling, blocked submission and concurrent deadlines and callbacks in both modes. Join all work, verify no pending reservations or registrations and one close per distinct client. Late callbacks during and after close remain harmless.
* In `TestProbeOutage` use a five-minute virtual window and 12,000 batches at 10 ms with three physical partitions, B = 10,000, L = 64 and the five-second deadline. Withhold partition 1 callbacks. Complete and drain 0 and 2 every round. Each 1,000-round block, including the last, adds exactly 1,000 acknowledgements, produce and consume successes and samples in **each** family for each healthy partition, with no failures. Require acknowledgement, producer-to-broker, broker-to-consumer and end-to-end values 2, 1, 2 and 3 ms.
* Require 64 stalled reservations and occupied slots, 66 total peak occupancy, zero waits, no stalled successes or samples and exactly 11,936 rejections plus 64 expirations. Replay expired copies before and after late callbacks, including a duplicate, with no measurements and one release per attempt. Run 100 recovered batches on the same monitor, UUID, client and context. Require 100 new successes and all four sample families per partition, no new failures, empty outstanding work and continued rejection of expired copies.
* Keep `TestFiveSlotOutage` with L = 1 and five shared slots. Over 26 rounds each peer completes 26 probes. The middle holds one, rejects 25 and expires once without a shared wait. Complete late and require the next fresh batch to succeed.

In addition to the [full verification](../overview.md), run `go test -race -count=20 -run '^(TestMonitorCancellation|TestProbeDeadline|TestProbeDeadlineCancellation|TestFetchRecovery|TestTopicIdentity)$' ./pkg/kmon`. Use `TestFetchRecovery` and `TestTopicIdentity` as the new parent tests so this command includes the new concurrency paths.
