# Kafka-free tests

## Responsibility

Exercise real polling, measurements, incident routing, manager decisions and bounded publishing without Kafka or elapsed recovery sleeps. Include these tests in both ordinary and tagged binaries. Keep all [real Kafka cases](integration-tests.md).

## Interface

Use package `kmon`, Go testing and **testify/require** in the test goroutine. Send worker observations over channels or read locked snapshots. Register cancellation and joins before launching work. Use the existing bounded `await` and `runPromptly` watchdogs for hangs. Never reset global metrics or logging while other tests run.

| Support | Contract |
| --- | --- |
| `manualClock` | Set a known time, advance it, expire due children and pause notifications independently of callbacks. Keep real parent cancellation and hook-stop behavior. |
| `probeClient` | Copy records, support blocking, inline errors or success, withheld and repeated callbacks, and count close and active calls. Serialize callbacks outside the state lock. |
| Controlled tickers | Follow `controlQuantileTicker` for the new `ageTicker` and `sampleTicker`: capture the requested period, deliver ticks by hand and observe the stop. Sample ticks carry explicit times. |
| Poll script | Send arbitrary `kgo.Fetches` through the fake. Expose every poll entry. Use the next entry as a processing barrier only when a repoll is expected. Signal wait entry, duration, release, cancellation and loop exit separately. |
| Counter snapshots | Keep `readMeasurementCounts` checks for explicit consume failure deltas. Preserve zero expectations elsewhere. Snapshot Prometheus counters with `Write` before and after, including each label under test. Run these cases sequentially. |
| Incident and manager controls | Use a per-monitor warning sink capturing the actual topic and error, a counted wake and a scripted admin behind private read, delete and create operations. Inspect call order, identities, callbacks and cancellations. Gate waits and ticks with controlled signals. |
| `outageClient` | Enforce the shared buffer and record waits, submissions, acknowledgements, callbacks, current and peak occupancy per partition and in total. Release only after the first callback exits. |

## Interactions

Drive `consumeLoop` with `startTestConsumer` and raw batches. Its existing `deliver` helper awaits the next poll and would deadlock a test holding backoff. Keep it for clean records. For held probes coordinate sender callbacks, fake time, the poll barrier and repeated copies. For lifecycle tests drive `Start` and its actual three-second timer request separately from direct admission rounds.

Retain the consolidated `TestProbeMeasurements`, mixed-poll cases and `MockKgoClient` needed by policy and tagged observation tests. Preserve both modes, three healthy rounds on all partitions, delivery topic, physical target, UUID, decimal send time, acknowledgement counts, foreign-key rejection and closure counts. Use exact clock-based wire values including mirror uniqueness. Keep a production-clock timestamp check on an existing real-clock submission. Never assume cross-partition submission order.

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
| External B appears during absence checks, after an ambiguous write or via `TopicAlreadyExists` | Reobserve and adopt compatible B intact, including on retry with `pending` set. Never delete B using stale evidence about A. |
| Wrong count or real broker-set change | Correct the observed incarnation only. Exercise ID-specific delete, missing target and replacement during the write. Recheck layout and post-create ID before commit. |
| Request errors, malformed replies, missing named entry, unaccepted partition errors, unexpected zero ID or total leader loss | Keep known identity and live monitor. No destructive decision. Cover legacy all-zero metadata and a broker absent from the live list but present in replicas. |
| Shutdown and retry | Pre-cancelled waits and checks exit before locking or Kafka. Cancel during retry, incident timer and metadata pacing. Check unlock on errors, admin close, no late work or duplicate callback. |

Keep `TestTopicManagerCreateResponse` transport, cardinality, error identity, missing detail and accepted-set checks. Keep `TestKMonLifecycle` concurrent pointer snapshots, nil transitions, distinct UUIDs, disjoint statistic maps and joining all launches after registration finishes. Cover a wake racing withdrawal and root cancellation.

### Startup and both metadata paths

Extend `TestTopicIdentity` in `topic_metadata_test.go` and `testTopicRepairs` in `topic_reconciliation_test.go`. Adapt `topicScript` with scripted `DescribeTopicConfigs` replies and a read log independent of mutation requests. Check exact name, context, call count, sequencing, consumed scripts and the 200 ms waits. Keep its listing overrides independent of named reads. Use fresh deep copies so mutating a later response cannot alter a prior snapshot.

| Case | Required evidence |
| --- | --- |
| Healthy cold start | Run two new managers against the same nonzero ID, correct settings and reversed sole assignments. Each has one installation, no withdrawal or writes and correct applied set. A fresh process gets a fresh UUID. No configuration queries on subsequent current checks. |
| Partial availability | Start with three physical partitions and broker 1 missing from the live list. Exercise `Leader = -1` alone, with wrapped `LeaderNotAvailable`, and the error with a retained assigned leader. Supply degradation on named reads, the cluster listing, or both. Retain broker 1, count three and physical indices 0, 1, 2. Include the case where leader loss first appears at final discovery. |
| Confirmation and recovery | Confirm five sightings, verify installation once and drive two more scheduled checks, a same-ID early wake and a fully healthy check with broker 1 restored. Require no admin mutations, no pending repair, identical clients, windows, pointer and UUID. Verify the [live bounds](integration-tests.md#healthy-and-degraded-restarts) separately. |
| Unsafe metadata | On either path test no working leader, zero ID during leader loss, conflicting IDs, count, presence or assignments, missing or duplicate replicas, invalid partition keys or names, nonmember leader, other partition error, request or resource denial. No new installation, withdrawal, shrink or write on inconclusive evidence. Retain the running instance when present. |
| Deletion veto | Try a wrong size, real membership change, unsuitable coverage or wrong setting while offline. Include only a late loss, only intermediate named degradation, an offline follower, missing live target with no offline flag and a pending repair. Repeat checks. Demand zero deletes or downsizing and no withdrawal until safe. |
| Startup settings | Accept effective inherited values and unrelated keys. Test each stable mismatch, repeated broker coverage and replicated layouts with healthy guarded correction. Exercise missing resources or keys, duplicates, nil and malformed values, timeout, cancellation and authorization. Change ID, settings or assignment around the read and verify the old evidence cannot authorize deletion. |
| Retry and legacy | On a rejected deletion recheck the original mismatch. On an ambiguous request refresh evidence and protect a new winner. Cover healthy all-zero matching startup, guarded legacy correction, quiet ID learning, permanent retirement by controller responses only and no name fallback after ID evidence. |

Replace the old expectation that a cold start waits for an offline leader and then deletes the topic. Update the installed leader-loss case to supply valid listings instead of a named-only failure stub. For retry and predecessor tests requiring an actual error use a still-inconclusive partition fault. For cold deletion, retry, cancellation, malformed delete response and ID retirement tests, start with an actual healthy mismatch. Keep the assertions on the destructive paths and adjust the scripted reads and exact counts. Do not weaken the offline follower, reversed running adoption or four-to-three correction cases.

### Existing delivery and outage guarantees

* Preserve option and capacity checks for zero, small, invalid and large topologies, mirror and normal settings, general client defaults and invalid seeds. Inspect options offline and close all clients.
* Exercise blocking inside Produce, a withheld callback, queue expiry without a send and `ErrMaxBuffered` returning a changed partition. Attribute to the captured target once. Verify success just before expiry, failure at equality or later with a delayed handler, expiry without a later tick, either notification order, duplicate callbacks and reservation reuse.
* Keep held fetch before success, error or expiry, valid fetch over five seconds later, original observation times, malformed timestamps, concurrent deliveries, reordered mirror callbacks and equal or regressing clocks. Check history capacity, eviction, cutoff, out-of-order insertions and replay.
* Cancel before startup, at warmup, during polling, blocked submission and concurrent deadlines and callbacks in both modes. Join all work, verify no pending reservations or registrations and one close per distinct client. Late callbacks during and after close remain harmless.
* In `TestProbeOutage` use a five-minute virtual window and 12,000 batches at 10 ms with three physical partitions, B = 10,000, L = 64 and the five-second deadline. Withhold partition 1 callbacks. Complete and drain 0 and 2 every round. Each 1,000-round block, including the last, adds exactly 1,000 acknowledgements, produce and consume successes and samples in **each** family for each healthy partition, with no failures. Require acknowledgement, producer-to-broker, broker-to-consumer and end-to-end values 2, 1, 2 and 3 ms.
* Require 64 stalled reservations and occupied slots, 66 total peak occupancy, zero waits, no stalled successes or samples and exactly 11,936 rejections plus 64 expirations. Replay expired copies before and after late callbacks, including a duplicate, with no measurements and one release per attempt. Run 100 recovered batches on the same monitor, UUID, client and context. Require 100 new successes and all four sample families per partition, no new failures, empty outstanding work and continued rejection of expired copies.
* Keep `TestFiveSlotOutage` with L = 1 and five shared slots. Over 26 rounds each peer completes 26 probes. The middle holds one, rejects 25 and expires once without a shared wait. Complete late and require the next fresh batch to succeed.

### Outstanding probe age

Add `TestOldestProbeAge` for item 1. Use `manualClock`, a controlled age ticker and gathers from the default registry that create no children.

| Case | Required evidence |
| --- | --- |
| Held callback | Run `Start` with three partitions, hold partition 1 from the initial batch and complete the others. Tick once a second without finishing warmup. Partition 1 reads exactly 1 to 12 seconds, so it is above 1 by the third second and above 10 by the twelfth, and it keeps rising after expiry at 5. Peers read 0. |
| Queued and blocked | With one submission blocked in Produce and another queued behind it, report the blocked probe. After it is released, report the queued one from its own admission. |
| Drain | Complete the held callbacks. The next refresh reads 0 on every partition. A duplicate callback changes nothing. |
| Local rejection | Fill a partition. Further rejections do not change the age. |
| Mirror | Hold two physical partitions admitted at different times. Only `partition="0"` exists and it shows the older one. After that completes it shows the younger. |
| Ownership | Compute ages on monitor A, install B on the same labels, then commit A's values. B still reads 0. Repeat with a smaller B and after A retires. No removed label returns. |
| Stop | Withdrawal, root cancellation and a standalone stop each remove the gauge before a blocked client close returns. |
| Bounded work | A refresh adds no Produce, poll or admin call. Run refreshes against concurrent admission and callbacks under the race detector. |

In `TestProbeOutage`, also check that partition 1's age equals the virtual time since its oldest held admission at the end of each block, and is 0 after recovery.

### Sampling schedule

Add `TestSampleSchedule` for item 2.

* **Arithmetic.** At 100 ms, 1,000 steady ticks return 0 every time. A tick 2.1 s after the previous one returns 20. Cover jitter of 40% in both directions, two late ticks handled back to back, one tick stamped late by more than half a period, a tick earlier than the previous one and the maximum configurable period. In every case delivered plus missed equals the elapsed intervals plus the first tick, within one.
* **Real loop.** Drive `Start` through a controlled sample ticker and check that it requests the configured period. A 2.1 s gap adds 20 missed batches, one delivered batch and one probe per partition, so nothing is replayed.
* **Attribution.** With one partition full, a tick adds one delivered batch and one `local_rejection`, and no missed batch. The gap itself adds no produce failure.
* **Boundaries.** The initial batch, a long warmup, a tick racing cancellation and a replacement whose first tick comes much later all add 0 missed batches. Counters continue across the replacement.

### Sampling throughput

Add `pkg/kmon/sampling_throughput_test.go` with the build constraint `throughput`, in package `kmon_test`. Use only `NewMonitorWithClients`, `Start` and the default gatherer, so the same file compiles against the unchanged code. Treat a missing sampling metric as not available.

The injected client acknowledges inline and queues each record for its own `PollFetches`. Count Produce calls. After the real warmup, settle for one second and measure for six. Log requested, delivered and missed batches and probes per second for each case.

| Partitions | Period | Purpose |
| ---: | ---: | --- |
| 3, 100, 300, 600 | 1 ms | Below and beyond local capacity |
| 300 | 10 ms | Sustainable load |

For each case require delivered plus missed batches to match elapsed time divided by the period within 2%. Missed batches must explain the shortfall at 600 partitions.

**Baseline comparison.** Before any product edit, build the unchanged code. After items 1 and 2, and again at the end, build the candidate. Keep the baseline binary outside the checkout until the batch is finished. If it is lost, add this one file to a separate unmodified copy of commit `c74265c` and rebuild it there with the same Go version.

```sh
go test -c -tags throughput -o "$TMPDIR/baseline.test" ./pkg/kmon
go test -c -tags throughput -o "$TMPDIR/candidate.test" ./pkg/kmon
"$TMPDIR/candidate.test" -test.v -test.count=1 -test.run '^TestSamplingThroughput$'
```

Compare probes per second at 600 partitions and 1 ms, where the sampler is saturated and any added cost shows. Alternate five baseline and five candidate runs of that case on an idle host, one at a time. The median candidate rate must be at least 98% of the median baseline rate. Keep every result. If spread within one binary exceeds 2%, add pairs before deciding.

### Failure breakdown

These checks use `outageSnapshot` and the existing counter test helpers. Keep the original independent admission observations in `outageRun.round`. Measure deltas for every cause relative to a baseline at each barrier. Verify the exact exported name, label set, legal cause values and the equality between each total delta and its three cause deltas. Gather without creating children when checking absence. Keep the legacy four-counter helper's one-label contract.

| Scenario | Local rejection | Expiration | Callback error | Total |
| --- | ---: | ---: | ---: | ---: |
| `TestProbeOutage` partition 1 after 12,000 rounds | 11,936 | 64 | 0 | 12,000 |
| Either healthy peer in that run | 0 | 0 | 0 | 0 |
| `TestFiveSlotOutage` partition 1 after deadline | 25 | 1 | 0 | 26 |
| First timely client rejection, even with altered partition | 0 | 0 | 1 | 1 |
| First callback at deadline before delayed timer | 0 | 1 | 0 | 1 |

Force a nonblocking enqueue rejection with a controlled full queue and verify hook and slot cleanup. Include queued expiry, expiry observed by fetch or cancellation, timely success, cancellation before deadline, held record, late success or error, duplicate callback, stop and recovery. Assert unchanged counts and samples after every replay. In mirror mode force failures from nonzero physical targets and check only index zero changes. Existing successful peers must complete every round without shared buffer waits.

In addition to the [full verification](../overview.md), run `go test -race -count=20 -run '^(TestMonitorCancellation|TestProbeDeadline|TestProbeDeadlineCancellation|TestFetchRecovery|TestTopicIdentity)$' ./pkg/kmon`. Keep new metadata subtests under `TestTopicIdentity` and fetch cases under `TestFetchRecovery` so this command exercises the concurrency paths.
