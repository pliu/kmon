# Verification

## Responsibility

Verify repeatable partition assignments, adoption of externally placed topics, freshness during stalls, latency expiry and ownership across monitor handoffs. A broker set comparison alone would miss a change of order.

## Interface

Use the existing `kmon` test package and `testify/require`. Run deterministic cases without Kafka or wall-clock sleeps. Keep assertions in the test goroutine, communicate worker observations through channels and register cleanup before starting workers.

| Test surface | Evidence |
| --- | --- |
| `topic_manager_test.go`, `TestPartitionAssignment` | Fresh `set.Set[int32]` inputs, the actual generator and captured `createTopic` requests across calls and manager instances. |
| `topic_script_test.go`, `requireManagedCreate` | Exact assignment order and unchanged managed request fields for every caller. |
| `topic_reconciliation_test.go`, `TestTopicIdentity` repair cases | The existing `topicScript` records admin requests and callback events independently of mocked metadata. |
| `kmon_integration_test.go`, `TestKMonIntegration` | Actual Kafka replica lists on the same managed name across three distinct managed log IDs. Keep the integration build tag. |
| `freshness_test.go`, `TestConsumeFreshness` and `TestFreshnessOwnership` | Active labels, poll timestamps, delayed callbacks, expiry, recovery and overlapping monitors. |
| `quantile_helpers_test.go`, `TestQuantileRefresh` and `TestQuantileLifecycle` | Gathered gauge and counter series before and after controlled refreshes, withdrawal and stop. |

## Interactions

**Request checks.** In `requireManagedCreate`, keep the single named topic, -1 count fields, zero-based entry index, one replica per entry and three exact settings. Use `require.Equal` on the collected broker IDs against the expected sequence. Existing callers already give ascending expectations. Keep configuration comparison by name and value because the settings come from a separate map. Retain order-insensitive checks for actual sets such as `appliedBrokers`. Never sort the received assignments before checking them.

**Reconciliation checks.** Use `newTopicScript`, its recorded `requests` and `events`, and `s.pass` for serialized passes. Stubbed topic metadata simulates visibility. Inspect the outgoing `*kmsg.CreateTopicsRequest` itself for proof of the proposed placement. The existing repeated-absence and retry scenarios must keep checking every managed create, including two creates within one repair.

**Measurement checks.** Keep gauge tests sequential. Use `useQuantileClock` to put all four families on the same manual five-second clock before launch. Use held `probeClient` callbacks, controlled fetches and the next poll as a barrier for clean records. Drive synchronous `refreshQuantiles` passes for exact observations. Exercise the actual loop with `controlQuantileTicker`, checking the one-second request and ticker stop. Use channels for ordering and `await` and `runPromptly` only as bounded failure guards.

## Behavior

### Assignment and adoption regressions

1. Exercise all six insertion orders of 11, 2 and 7, including already sorted, reversed and mixed orders. For each order build a fresh set and manager backed by the script. Require exactly the following result from the generator and each captured request. Use fixed expectations independent of the production sort.

   | Entry index | Partition | Complete replica list |
   | ---: | ---: | --- |
   | 0 | 0 | `[2]` |
   | 1 | 1 | `[7]` |
   | 2 | 2 | `[11]` |

2. Call `createTopic` twice per order with the same set and the script's successful responses. Require both calls to succeed and exactly two create requests per manager. Check each with `requireManagedCreate`. Compare the complete ordered `ReplicaAssignment` slices, including nested replica lists, with `require.Equal` against the first captured create across all orders. Compare assignments separately from request configs. Verify input membership remains unchanged. Cover a singleton ID zero and an empty non-nil set directly at the generator. Retain the discovery errors for an empty or malformed live list.
3. In `testTopicRepairs`, start from the existing running two-partition baseline A on brokers 0 and 1. Supply a fresh compatible topic B with a different nonzero ID. Set both leader and sole replica to 1 for partition 0 and to 0 for partition 1. Keep valid partition keys and topic names. Supply five matching reads and matching listings. Require exactly one withdrawal and one installation of size two, B applied, pending repair cleared and no admin writes. Recheck B with the broker list reversed and require no further callbacks or writes. Keep cold provisioning, genuine membership changes, wrong counts, ambiguous responses and `TopicAlreadyExists` coverage.
4. In the existing tagged `TestKMonIntegration`, snapshot `topic.last` immediately after each successful `waitForRecovery` at startup, deletion recovery and final size correction. Check the snapshot ID against the returned observation. Read the complete replica lists by partition key 0, 1, 2. Require one nonnegative ID each in strictly increasing order. Compare both later mappings exactly with the first while retaining the distinct ID and monitor checks. Use the metadata already read by the fixture, without new waits, admin calls or topics. Exclude the external four-partition fault. Leave shared readiness checks order-independent and keep `TestKMonSameSizeReplacement` verifying the external ID and marker record.

### Freshness checks

Gather the two [freshness gauges](measurements.md#consumption-freshness) through the default registry. Compare the complete label sets and values separately from quantiles and counters.

- Check active labels and zero timestamps at startup, including warmup and delayed mirror copies. Verify physical labels in ordinary mode and only label zero in mirror mode.
- Hold two observations and complete their callbacks in reverse order. Verify the newer poll time survives both callbacks. Check that a failed probe and its late copy never advance the timestamp.
- Expire latency windows while retaining freshness, then consume another successful probe and check the new timestamp immediately.
- Start another monitor sharing a label and deliver a late observation to the older monitor. Confirm the replacement's timestamp stays at zero. Check withdrawal before cancellation, retirement before launch, shrinkage and cleanup before a blocked client close.

### Five-second window checks

Gather via `prometheus.DefaultGatherer.Gather()` and require no error. Compare the complete set of four latency families by name, partition, quantile and value. An absent family has no entries. Reject duplicates, unexpected labels, missing values and non-finite substitutes. Gather all four counters by name and partition against initial values plus expected deltas, including positive failure baselines. Checking absence through a creating accessor would manufacture a zero. Never reset shared vectors.

| Controlled phase | Required observation |
| --- | --- |
| Two empty passes, then initial traffic | No latency gauge children, then all 24 latency series for three partitions. Partition 0 has real zero-duration samples. |
| Seconds 1 through 5 | For the probe sent to partition 1 at second 1, withhold the callback and record. Samples from second 0 remain through age five. Peers 0 and 2 progress every second with zero and increasing values respectively. |
| Seconds 6 and 7 | Exactly 16 peer series remain. The outstanding probe incurs one failure. Its late completion and copy cannot restore samples. |
| Second 8 | With a fresh success and eligible record on 1, its eight series remain absent before the refresh and all return at that refresh with the new values. Peers continue and the UUID stays unchanged. |
| Independent families | Expire each family alone and restore it while the other three stay current. For 1, 2, 3, 4, 9 ms require p50 of 3 and p99 of 4. Preserve signed measurements. |
| Continuing acknowledgements | Leave only the acknowledgement pair when consumes stop, then restore the other six series on the next populated refresh. |
| Mirror | Multiple physical targets and a different destination partition yield eight, then two, then zero, then eight latency series through stall and recovery, all at `partition="0"`. Stop clears them. Only label zero gains counter deltas. Topic-level errors create no gauges. |

### Withdrawal and stop checks

Use real callbacks, injected clients, controlled warmup and ticker delivery. Pause A's percentile read with `pausedWindowClock` while three partitions have published distinct values. Withhold child cancellation long enough to observe the nil pointer and immediate absence of A's gauges, including partition 2. Check counters throughout the gap.

Install B with two partitions while A is still paused. Check latency absence and zero freshness timestamps through warmup, then the 16 distinct B latency series. Release A, observe its client closing and exercise late populated and empty commits, including a live context and repeated retirement. B's values must remain intact and partition 2 absent. Verify a subsequent B refresh.

Keep coverage for a completed refresh before same-size replacement, two live writers sharing a pair, cancelled commits, missing children, nil withdrawal, prelaunch retirement and early exits. Root cancellation and standalone stop must clear ownership before blocked client close returns. Release all gates, stop timers, retire test publishers and join workers even on failure. Wait on `monitorWG` only after all launches have been registered. Require one close per distinct client and no fabricated counter changes. Parallel tagged tests continue to observe per-monitor state independently of global metrics.

### Implementation verification

Use `GOTOOLCHAIN=go1.23.8` from the repository root as in the README. Run the focused assignment and adoption cases with `go test -count=1 -run '^(TestPartitionAssignment|TestTopicIdentity|TestTopicManagerCreateResponse|TestTopicManagerCancellation)$' ./pkg/kmon`. Run the focused `TestConsumeFreshness`, `TestFreshnessOwnership`, `TestQuantileRefresh`, `TestQuantileLifecycle`, `TestProbeMeasurements`, `TestProbeOutage` and `TestFiveSlotOutage` regressions. Include the two quantile groups and `TestKMonLifecycle` alongside the README's repeated race cases.

Keep the README's formatting, vet, tagged lint, unit, race and build procedures. Make targets can format files. For live verification use only a ready, exclusively owned three-broker cluster with verified advertised listeners. Preserve the eight cases, nine exact names, cleanup checks after every run, untimed `make all_tests`, three sequential timed processes with median at most 25 seconds and two separate race processes. Use `KMON_TEST_BROKERS` only for the owned seeds.

Retain the separate guarded single-broker stall exercise on an owned Compose deployment. For the five-second window cross-check, set `statsWindowSeconds` to 5 and record assignments, timestamped scrapes, peer progress and recovery. Preserve the restoration watchdog, 25-second pause cap, 30-second recovery bound and exact-name cleanup. Controlled tests determine exact tick timing and zero visibility.
