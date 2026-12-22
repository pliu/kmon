# Kafka-free monitor tests

## Responsibility

Prove exact progress, bounded work, failure accounting, recovery and cancellation in the default Kafka-free suite. Exercise the real publisher, workers, delivery decisions and consumer path. Retain these tests in the full tagged binary. The [live cases](integration-tests.md) cover Kafka startup, replication, aggregation and real reconciliation.

## Interface

Keep package-local `testing` tests with `testify/require` in the test goroutine. Worker observations cross synchronized channels or locked snapshots. Tests that check process-wide Prometheus deltas remain sequential. Read counters via their metric snapshot interface before and after each scenario. Never reset or replace the shared registry.

| Existing support | Contract |
| --- | --- |
| `manualClock` in `deadline_clock_test.go` | Start at a known instant, advance virtual time, cancel due children and optionally gate notifications before joining them. Preserve real cancellation and hook-stop semantics. |
| `probeClient` in `publisher_test.go` | Copy submissions and retain callbacks. Support inline completion, errors, withholding, blocked submission, repeated and late callbacks. Serialize callbacks outside the state lock. |
| `outageClient` in `outage_client_test.go` | Enforce shared buffer capacity, count waits, submissions, callbacks, timely acknowledgements, current and peak occupancy by physical partition and total. Release only once after the first callback exits. |
| Consumer barrier | Deliver copied records with broker timestamps as `kgo.Fetches`. Poll waits for data or cancellation. Entry into the next poll confirms processing of the previous batch. |
| Lifecycle | Register cleanup before work. Use explicit entry, close and join signals, bounded real-time watchdogs for deadlocks and separate close counts for distinct clients. |

## Interactions

Start publishing and consuming with a cancellable test context. Drive `publishProbeBatch` directly for deterministic rounds, excluding warmup from outage totals. Complete healthy callbacks and drain healthy fetches before the next round. Never wait on the stalled callback to advance. Exercise `Monitor.Start` and its requested three-second timer separately. Use the manual timeline for outage statistics with a five-minute window spanning the entire scenario.

Retain the two healthy batch checks in `monitor_test.go`, including the topic, partition, UUID, decimal wire time and acknowledgement counts without prescribing submission order. Keep direct normal and mirror consume coverage for matching and foreign UUIDs. Remove the redundant handler-runtime stopwatch, its synthetic statistics, and timing-only log checks from the two direct consume tests. Share the input loop using known timestamps, preserving the per-partition and aggregate counts before and after foreign traffic. Leave the existing functional assertions and named test entry points in place.

## Behavior

### Sustained outage and recovery

1. `TestProbeOutage` uses three physical partitions, `B = 10000`, `L = 64`, 10 ms virtual intervals and the production five-second deadline. Withhold all callbacks from partition 1, allowing `Produce` to return while holding the fake buffer slot. Partitions 0 and 2 complete normally.
2. Run exactly **12,000** batches. The middle partition enters the fake for 64 rounds. Check the remaining local rejections at admission. For healthy probes take broker time at send plus 1 ms, acknowledgement at plus 2 ms and consume at plus 3 ms. Use actual copied fetches without fetch errors.
3. At every 1,000 rounds compare against the preceding snapshot for **each** healthy partition, including rounds 11,001 through 12,000. Require 1,000 additional timely acknowledgements, produce successes, matching consumes and samples in each of the four families, with zero failures. Verify acknowledgement, producer-to-broker, broker-to-consumer and end-to-end values of 2, 1, 2 and 3 ms. Cumulative totals alone could miss a late stall.
4. Measure reservations including queued and blocked attempts, and independently measure fake occupancy. Partition 1 peaks at 64 in both, holds 64 after expiry and has no successes or samples. Its failure delta is **11,936 local rejections + 64 expirations = 12,000**. The fake peaks at 66 total outstanding with zero waits for shared space.
5. Recover on the same monitor, UUID, context and client. Replay expired copies before and after returning old callbacks with mixed late successes, errors and a duplicate. Check unchanged measurements and exactly one release per reservation. Run another 100 healthy batches. Require 100 fresh acknowledgements and matching consumes per partition, all four families with the expected values, unchanged failures and no outstanding work. Replay an expired copy again and recheck.
6. `TestFiveSlotOutage` uses five shared slots and `L = 1`. Withhold the first middle callback for 26 rounds. Each healthy partition completes 26 sends and consumes. Require one held slot, 25 rejections and zero waits. Advance through expiry, observe exactly one more failure, complete late and verify the next fresh batch succeeds.

### Focused cases

| Coverage | Preserve these checks |
| --- | --- |
| Policy and clients | Empty and large topologies, capacity formula, invalid capacity, injected settings, both monitor modes, general defaults and invalid seeds. Inspect `OptValue` without a cluster and close all clients. |
| Deadline ordering | Just before expiry succeeds. Equality and later fail, even with a paused handler. Cover no callback or later tick, both orders of notification and completion, duplicate callbacks and safe reservation reuse. |
| Partition isolation | Block inside `Produce` or withhold a callback. Peers progress. Expire queued work without submission. Check local limit and `kgo.ErrMaxBuffered` with a changed returned partition. Attribute failure once to the original target with no success sample. |
| Fetch ordering | Reject malformed timestamps and foreign UUIDs. Hold an early fetch, then acknowledge or fail. Preserve original observation times. Allow a timely success fetched over five seconds later. Verify failed-history bounds, out-of-order insertion, eviction and replay. |
| Mirror | Interleave equal clock readings, reordered callbacks and different destination partitions. Keep independent source limits. Only measurement index zero receives probe successes, failures and samples. Exclude failed copies. |
| Cancellation | Exercise pre-cancellation, warmup, polling, blocked submission and concurrent callbacks and deadlines in both modes. Wait for entry before cancellation. Require prompt return, joined loops, no pending work or registrations, no fabricated failures, one close per owned client and harmless callbacks during and after close. |

Use the [regression commands](../overview.md) and repeat the concurrency cases with `go test -race -count=20 -run '^(TestMonitorCancellation|TestProbeDeadline|TestProbeDeadlineCancellation)$' ./pkg/kmon`. For the manager cancellation changes add a focused Kafka-free regression for already-cancelled manager waits and cancellation during retry. Exercise the cancellable delay directly with a long requested duration, a completion signal and the existing bounded watchdog. Require prompt cancellation without waiting out the delay. Full tagged race runs cover actual replacement and shutdown.
