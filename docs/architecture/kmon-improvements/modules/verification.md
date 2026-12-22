# Verification

## Responsibility

Prove series membership and values at the Prometheus boundary without Kafka, wall-clock expiry sleeps or changes to production durations. Use the existing live suite for regression coverage. Counts inside `Stats` alone cannot detect a stale exported child.

## Interface

Add sequential, untagged tests in package `kmon`, grouped under `TestQuantileRefresh` and `TestQuantileLifecycle`. Follow the repository's `testify/require` convention in the test goroutine. Send worker observations through channels. Use `await` and `runPromptly` as bounded failure guards. Register releases, cancellation and joins before launching workers.

| Test input or observation | Use |
| --- | --- |
| Windows | Follow `startOutage` in `outage_test.go`. Before launch replace every entry of all four maps with `stats.NewStatsWithClock` using five seconds and the same `manualClock`. `useManualClock` alone only changes monitor timing. Preserve the existing five-minute outage tests. |
| Refreshes | Call the production one-pass helper synchronously at each virtual second. For tests of the actual loop use the [ticker factory](measurements.md) to capture the one-second request, control tick delivery and verify stop. |
| Traffic | Reuse `probeClient`, held callbacks, manual time, `startTestConsumer` and `deliver` for real correlations and counter deltas. The next poll is a barrier for clean records. Use direct window insertion for isolated family and rank cases. |
| Output | Gather the actual vectors via `prometheus.DefaultGatherer.Gather()`. Require no error. Filter to the four exact metric names and compare the complete set of (name, partition, quantile) and gauge values. An absent family yields no entries. Reject missing or extra labels, duplicates and non-finite substitutes. Never probe for absence using `WithLabelValues`, which creates a zero child. |
| Counters | Gather `kmon_produce_message_count`, `kmon_consume_message_count`, `kmon_produce_message_failure_count` and `kmon_consume_message_failure_count` by partition. Include positive baselines for failures via controlled errors. Check both membership and cumulative values against expected event deltas. Existing counter helpers can create missing children, so use those only for deltas on established labels. |

Do not run these cases in parallel or reset shared vectors. Retire every test publisher of gauges, stop timers and release blocked work even after a failure. Keep the parallel tagged tests' per-monitor readiness checks independent of global metrics.

## Interactions

For lifecycle tests supply fake clients through `KMon.newMonitor` and use the real serialized callbacks, child contexts and `Monitor.Start`. Use the existing warmup timer control, a long sample period and controlled quantile ticks. Wait for the consumer and ticker to start. Use synchronous passes with the ticker idle for exact before/after observations. For an in-flight tick, arm a test clock wrapping one window's `Now` after seeding. Signal entry into the percentile read and hold it on a releasable channel. Retirement must complete while that read is paused. Never use elapsed time to order competing operations. Wait on `monitorWG` only after the last launch and all callback registration have finished.

## Behavior

### Five-second stall and recovery

Use three ordinary partitions on one monitor. At virtual time zero insert all four initial samples on partition 1 at the same instant. On each subsequent whole-second tick, first deliver the scheduled peer records and then run exactly one pass. Gather before and after the transitions.

| Phase | Required evidence |
| --- | --- |
| Empty start | Two empty passes create no gauge children. |
| Initial traffic | Populate every family on all three indices. Require all 24 series on the first refresh. Include real zero-duration observations by acknowledging and delivering at the send instant with matching broker time. |
| Seconds 1 through 5 | Submit one probe on 1 at second 1 and withhold its callback and record. Complete fresh probes on 0 and 2 every second. Keep all eight series on 1 through exact age five. Check rising peer successes and changing values using known latencies, including a peer with both quantiles at zero. |
| Seconds 6 and 7 | Require precisely the 16 peer series at second 6, the first expired refresh. Check actual peer values against the input ranks. Require one produce failure for the expired probe. Release its late callback and deliver its copy. Check unchanged absence on 1 at second 7. |
| Recovery | Submit a new successful probe and eligible record on 1. Check absence before the tick, then all eight series on the very next refresh. Each pair must equal its single new sample, chosen to differ from the pre-stall value. Check continuing peer updates, unchanged UUID and expected cumulative counters. |

Also cover the following cases.

- Keep producing timely acknowledgements on one index while withholding consumes beyond five seconds. Require just its two acknowledgement series to remain current. Restore eligible consumes and check that the other six reappear on the next pass.
- In four table cases, expire exactly one family while refreshing the other three. Check each pair independently through expiry and return. Include a populated window with values 1, 2, 3, 4 and 9 ms, giving p50 of 3 and p99 of 4, to detect swapped or duplicated ranks.
- Use several physical targets and a different destination partition in mirror mode. Require eight series only at `partition="0"`, then two for acknowledgement-only traffic, zero after full expiry, eight on recovery and zero after stop. Verify counter deltas only at zero. No gauge is created for a topic-level fetch error.

### Withdrawal and shutdown

1. Install A with three partitions. Publish distinct known pairs, including on 2. Start a real controlled tick and hold its percentile read as described above. Drive `changeDetectedCallback` to completion. Require a nil pointer and no A series immediately, before joining A or installing B. Check counters including partition 2. Keep the gap open for another gather.
2. Install B with two partitions while A is blocked. Verify absence during warmup, then publish distinct B values on both shared indices. Require all 16 B series and no 2. Release A and observe its client closing. Exercise a late populated and a late empty commit from A, including with a live context to isolate retirement from cancellation. Repeat A retirement. Require unchanged B values and continued absence of 2 after each barrier. Refresh B again with new data.
3. Cover the other ordering with A's refresh finished before withdrawal and a same-size replacement. Also let two independent monitors publish the same pair in turn. An empty refresh and shutdown of the first must leave the second's value untouched. Check that final retirement releases ownership.
4. Cancel B through the root without a change callback. Separately cancel a standalone monitor with populated gauges. Hold client close to check removal before return, then release and join. Cover cancellation before startup and during warmup, nil withdrawal, already empty windows, one close per distinct client and no fabricated counter changes.

### Commands for implementation

From the repository root set `GOTOOLCHAIN=go1.23.8` for Go and Make. The supplied baseline reports a typecheck failure for golangci-lint v1.64.8 with host Go 1.26.5. These are future verification commands.

Run the focused tests and repeat the concurrency cases under the race detector.

```sh
go test -count=1 -run '^(TestQuantileRefresh|TestQuantileLifecycle|TestProbeMeasurements|TestProbeOutage|TestFiveSlotOutage)$' ./pkg/kmon
go test -race -count=20 -run '^(TestQuantileRefresh|TestQuantileLifecycle|TestKMonLifecycle|TestMonitorCancellation|TestProbeDeadline|TestProbeDeadlineCancellation|TestFetchRecovery|TestTopicIdentity)$' ./pkg/kmon
```

Require empty `gofmt -l main.go internal pkg` output. Run `go vet ./...`, `go vet -tags integration ./...`, `golangci-lint run --build-tags integration`, `make unit_tests`, `go test -race -count=1 ./...` and `make build`. Make targets can format files.

Follow the README integration protocol only on a ready, exclusively owned three-broker cluster. Tagged tests create and delete topics. Verify listener ownership and set `KMON_TEST_BROKERS` to the owned advertised seeds. Never assume the default listener or the critic's ports are available. Keep `make all_tests`, three sequential timed runs (median at most 25 seconds), two separate race runs and exact-name cleanup checks per README. The prior single Kafka 4.3.1 run does not establish those results.

For a live cross-check, use a separate run of the README's guarded single-broker stall exercise on an owned Compose deployment with `statsWindowSeconds` set to 5. Record timestamped scrapes before, during and after the pause. Compare the eight stalled children, peer progress and return on fresh traffic. Preserve the restoration watchdog, 25-second pause cap, recovery bound and exact-topic cleanup. The deterministic tests establish exact tick timing and zero visibility independently of scrape phase and network latency.
