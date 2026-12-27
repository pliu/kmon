# Verification

## Responsibility

Verify restart safety, process behavior, local health reporting, configuration, failure causes, broker attribution, outstanding probe age, sampling coverage and connection security. Retain repeatable partition assignments, adoption of externally placed topics, freshness during stalls, latency expiry and ownership across monitor handoffs. A broker set comparison alone would miss a change of order.

## Interface

Write package-local tests in `main`, `config` and `kmon` using `testify/require`. Run deterministic cases without Kafka or wall-clock sleeps. Keep assertions in the test goroutine, communicate worker observations through channels and register cleanup before starting workers.

| Test surface | Evidence |
| --- | --- |
| Root `main_test.go` | Real CLI processes and listener failures. Test the actual HTTP mux, graceful shutdown budget and `TestSecureProcess`. |
| `pkg/config/config_test.go`, `pkg/kmon/config_test.go` | Strict decoding, field safety, configured constructors, seed, topic and duration validation. |
| `TestReconciliationMetrics`, `TestMonitoringReadiness`, `TestBrokerMapping` | Use existing manager scripts, real lifecycle callbacks, synchronized clients, default registry gathers and controlled time in `pkg/kmon`. |
| `TestOldestProbeAge`, `TestSampleSchedule` | [Deterministic age and schedule cases](monitor-tests.md#outstanding-probe-age). |
| `TestSecurityConfig`, `TestSecureConnections` | [Settings and real encrypted connections](#connection-security-checks). |
| `outage_test.go`, publisher and deadline tests | [Exact cause and total deltas](monitor-tests.md#failure-breakdown) with the original independent reservation and sample observations. |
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
3. In `testTopicRepairs`, start from the existing running two-partition baseline A on brokers 0 and 1. Supply a fresh compatible topic B with a different nonzero ID. Set both leader and sole replica to 1 for partition 0 and to 0 for partition 1. Keep valid partition keys and topic names. Supply five matching reads and matching listings. Require exactly one withdrawal and one installation of size two, B applied, pending repair cleared and no admin writes. Recheck B with the broker list reversed and require no further lifecycle callbacks or writes. Allow a confirmed placement publication. Keep [startup reuse and safe correction](monitor-tests.md#startup-and-both-metadata-paths), genuine membership changes, wrong counts, ambiguous responses and `TopicAlreadyExists` coverage.
4. In the existing tagged `TestKMonIntegration`, snapshot `topic.last` immediately after each successful `waitForRecovery` at startup, deletion recovery and final size correction. Check the snapshot ID against the returned observation. Read the complete replica lists by partition key 0, 1, 2. Require one nonnegative ID each in strictly increasing order. Compare both later mappings exactly with the first while retaining the distinct ID and monitor checks. Use the metadata already read by the fixture, without new waits, admin calls or topics. Exclude the external four-partition fault. Leave shared readiness checks order-independent and keep `TestKMonSameSizeReplacement` verifying the external ID and marker record.

### Process and configuration

**Listener.** `TestProcess` in the root package builds and runs the real binary. Build the actual executable once into `t.TempDir()` with the selected Go toolchain and use temporary JSON files, isolated child working directories, synchronized log capture, a bounded child context, cleanup, signal and `Wait`. Never use a developer's configured Kafka cluster. Use an owned loopback TCP listener as a seed that counts connections and withholds replies. For this test the timeout is a failure guard. Inspect process state with channels and bounded polling. Register cleanup for all sockets before spawning. Collect worker errors for the test goroutine.

* Hold a real wildcard port open through the entire collision attempt. Require prompt nonzero termination, the address and bind cause, no success, reconciliation or monitor launch message and **zero seed connections**. Do not treat a scrape of the incumbent as evidence. In a runner test inject a counted service factory to prove no construction or launch precedes a failing bind.
* Start on a free port using port zero and the actual address in the child's log, connecting through loopback. Bound HTTP requests and poll startup until success. Verify the child's own `/metrics` and a blocked seed connection. Send SIGTERM while the request to Kafka is outstanding. Require successful graceful shutdown, child reaped and listener released. Also cover SIGINT. Allow only harness overhead beyond the five-second budget.
* In `TestServeLifecycle`, exercise the real supervisor with a listener whose Accept can fail permanently after the first successful request. Observe cancellation of a running monitor substitute, a returned error and the nonzero exit mapping. Run that injected failure via a helper subprocess using the same outer error-to-exit path. Race signal and serve failure. Exercise clean `ErrServerClosed`, a pre-serve constructor failure and timeout. Hold an HTTP handler behind a barrier, observe the shutdown deadline approximately five seconds from initiation on an independent live context, release the handler inside the budget and require the response to finish. Inject expiry for the failure branch. No five-second sleep is necessary.

**Health and status.** On the free-port child verify the three unlabelled reconciliation series are present and zero before any seed response, along with zero for both sample batch counters and 0.1 for the default `kmon_sample_period_seconds`, with no partition children, health 200, readiness 503 and root 404. Repeat against an unreachable loopback seed and check service survival through an actual failed pass and retry. Bound the latter observation by the one-minute pass budget, five-second retry and a small harness margin. Simulate repeated failures deterministically below. Never substitute shortened production timeouts.

**Strict configuration.** Cover process cases for malformed YAML, unknown keys, trailing input, invalid source topic, a missing file, default `config.yaml` containing JSON, explicit `-config.path` and flag help. Include valid ordinary and mirror examples. With debug on and off require nonzero exit on invalid input, the appropriate field or JSON diagnostic, no successful start, no Kafka connection and no sentinel value in either output stream. Check that valid startup also omits the config dump.

In `TestJSONConfig` exercise one-object framing, whitespace, empty input, nonobject and null, malformed input, extra value or garbage, overflow, invalid field types, top-level `sampleFrequencyMillis`, `tls` and `sasl` plus nested unknowns in both Kafka objects. A string at `producerKafkaConfig.sasl` or `consumerKafkaConfig.tls` is now a type error that names the field, so update those two existing expectations. Verify known JSON tags and existing examples. In `TestProducerTopic` run missing, empty, dot, double dot, whitespace, slash, non-ASCII, 250-character, valid punctuation and 249-character names through all three configured constructors in ordinary and mirror modes. Use valid seeds to isolate failures and close every successful construction. Preserve `TestMissingProducerConfig` decoding an empty object, `TestProducerSeeds`, `TestMirrorConfig`, `TestTickerIntervals` (including overflow and all defaults), injected duration panics and `TestServiceConfigSnapshot`.

### Connection security checks

Item 3 needs no Docker for its automated checks. Run [`kfake`](../overview.md#decisions-and-assumptions) in the test process with a TLS listener and SASL enabled. Generate a CA, server certificate and client pair per test with `crypto/x509`. This revision of `kfake` rejects explicit replica assignments, so use one broker and create the topic beforehand with one partition, one replica and the [managed settings](topic-assignment.md#startup-compatibility). kmon then adopts it without a write.

**Settings.** `TestSecurityConfig` in `pkg/config` covers every rule in [validation and loading](connection-security.md#validation-and-loading) on both sides.

* Decode both README examples and the existing plaintext examples. Require plaintext `String()` output to be unchanged.
* Reject unknown keys inside `tls`, `sasl` and a source, inline secrets, an unknown or lowercase mechanism, missing fields, both or neither source field, half a client pair and a mismatched pair.
* Reject `null` at each security field, including one hidden behind a duplicate or differently cased key.
* Cover a missing, unreadable, oversized, empty and irregular file, an unset variable, one and two trailing newlines, a symlink and a malformed CA bundle.
* Put a sentinel in the username, password, path, variable name and PEM text. It must be absent from every error, from `String()` and from `%v`, `%+v` and `%#v` of the loaded config.

**Connections.** `TestSecureConnections` in `pkg/kmon` runs a source cluster requiring SCRAM-SHA-512 and a client certificate, and a destination with another CA and SCRAM-SHA-256.

| Role | Operation that must succeed |
| --- | --- |
| Producer admin | Named and full metadata reads and a settings read |
| Legacy deletion | `kafkaTopicAdmin.DeleteTopic` on a scratch topic, then confirmed absence |
| Probe client | One acknowledged probe. In ordinary mode also a fetch on the same client. |
| Mirror consumer | A record written by a separate secured client |
| Renewed mirror consumer | Run the real consumer loop without the three-second warmup. Remove the secret files and unset the variables, then delete and recreate the destination. Require one renewal and a fresh record, proving the sources are not read again. |

Repeat one admin read with `PLAIN`. Then swap the two sides' CA and credentials one at a time and require failure, proving neither side borrows from the other. `kfake` drops the connection on a wrong password and franz-go retries until the caller's deadline, so give each expected credential failure a 300 ms context. Require `serverName` to fix, and its omission to reject, a certificate that does not match the dialed host. Keep this test under two seconds, since it runs inside the timed binary.

**Readiness.** `TestSecureProcess` in the root package runs the real binary, with `-debug` on and off.

| Settings | Required result |
| --- | --- |
| Valid TLS and SCRAM | `/ready` returns 200 within 15 seconds, then a clean SIGTERM exit |
| Wrong CA | At least two failed reconciliation passes with `/ready` always 503 and `/healthz` always 200 |
| Wrong password | At least one failed pass with the same HTTP results. `kfake` drops the connection instead of answering, so franz-go retries for up to 30 seconds. Allow 40 and run the cases in parallel. |
| Broker error text | Use a `kfake` control function to answer `SaslAuthenticate` with `SASL_AUTHENTICATION_FAILED` and a message containing the sentinels. The log keeps the Kafka error code and drops the message. |
| Malformed option | Exit 1 naming the field, with zero connections to the seed |

Search the complete output of every child for the sentinel username, password, private key text, paths and variable names. None may appear. Check that `PLAIN` without TLS logs exactly one warning.

Finish with the [secured broker](integration-tests.md#secured-broker-outside-parallel-runs) exercise, because `kfake` does not enforce Kafka permissions.

### Reconciliation and readiness

* Drive `reconcileLocked` through the actual loop with `topicScript`, controlled ticks, retry channels and completion time. Compare process deltas after each barrier. A failed startup, successful check after internal read retries, success with no change, ignored wake, successful early pass, coalesced signals, failed scheduled pass on an active service, child deadline, failed repair, replacement and cancelled root each have distinct expected effects from the [process table](process.md#reconciliation-and-presence). Check no double counting in `run` and no time update on failure or skipped work. Include direct reconciliation and cancellation during retry.
* Keep an admin read blocked under `reconcileMu`. While gated, serve repeated concurrent metrics, health and readiness requests with bounded watchdogs. Count calls at the scripted admin and probe client boundaries before and after with automatic ticks gated. Require no additional Kafka work and completion before opening the gate. Exercise this before installation and while a monitor continues using already issued probes. Also hold Produce and PollFetches outside the monitor lock. In the root tests use the real mux. In package tests use `Ready` and registry gathers against the real blocked manager. Include HTTP responses from a readiness function driven through both states.
* Under manual time check no owner, publication with zero timestamps, warmup, one eligible peer out of three, other peers stalled, exact freshness boundary, one instant beyond it, renewed progress, failed check with continued progress, withdrawal, a new owner and a late old completion. Test 100 ms and a slow interval, saturation near duration limits and the extra mirror allowance. Verify foreign, invalid, expired, unacknowledged and warmup records cannot make readiness true. Reordered held observations preserve the maximum poll time. Quantile expiry alone cannot change readiness. Consumer-only renewal preserves the old timestamp and its age. Complete a full 503 → 200 → 503 → 200 cycle without restarting.

### Broker mapping

Gather exact `kmon_partition_broker_info` children without creating labels. Require two labels, decimal values and gauge 1. Use the scripted full manager path for reversed assignments on startup and replacement. Swap both under the same ID and set, including broker zero. Repeat, drop one to a multi-replica mapping and restore it. Include an offline sole replica. Require the same monitor pointer, UUID, clients, freshness and latency windows on placement-only updates and no new lifecycle events or admin writes.

Keep the previous mapping on a rejected check or conflicting listing. A valid full check replaces stale labels. Confirm immediate absence at withdrawal, failed repair, prelaunch retirement, shrinkage of a removed partition and root stop. Replay an old callback or retirement after B owns the same partition. Require no mirror or unattributed standalone mappings. Verify no extra metadata requests on steady checks, probes, refreshes or gathers. Retain the original label tests for all existing series.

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

Add these focused checks for the new behavior. The root process tests build a temporary binary and run outside the timed `pkg/kmon` executable.

```sh
export GOTOOLCHAIN=go1.23.8
go test -count=1 -run '^(TestProcess|TestServeLifecycle)$' .
go test -count=1 ./pkg/config
go test -count=1 -run '^TestSecureProcess$' .
go test -count=1 -run '^(TestOldestProbeAge|TestSampleSchedule|TestSecureConnections)$' ./pkg/kmon
go test -race -count=20 -run '^(TestOldestProbeAge|TestSampleSchedule)$' ./pkg/kmon
go vet -tags throughput ./pkg/kmon
go test -count=1 -run '^(TestProducerTopic|TestTickerIntervals|TestProducerSeeds|TestMirrorConfig|TestServiceConfigSnapshot|TestProbeOutage|TestFiveSlotOutage)$' ./pkg/kmon
go test -race -count=20 -run '^(TestReconciliationMetrics|TestMonitoringReadiness|TestBrokerMapping|TestQuantileRefresh|TestQuantileLifecycle|TestKMonLifecycle)$' ./pkg/kmon
```

Item 2 also needs one live rate check on the owned three-broker cluster. With `sampleFrequencyMs` 1, the increase of `kmon_sample_batches_total` over 40 seconds must be at least 99% of the requested batches, and each partition's produce successes must agree. With the default 100 ms, suspend only kmon for 2.1 seconds and require 20 or 21 new missed batches and no produce failure caused by the gap.

Keep the README's formatting, vet, tagged lint, unit, race and build procedures. Make targets can format files. Include `go vet -tags integration,brokeroutage ./...` and `golangci-lint run --build-tags integration,brokeroutage` for the separate observer. For live verification use only a ready, exclusively owned three-broker cluster with verified advertised listeners. Preserve the eight cases, nine exact names, cleanup checks after every run, untimed `make all_tests`, three sequential timed processes with median at most 25 seconds and two separate race processes. Use `KMON_TEST_BROKERS` only for the owned seeds.

Retain the separate guarded single-broker stall exercise on an owned Compose deployment. For the five-second window cross-check, set `statsWindowSeconds` to 5 and record assignments, timestamped scrapes, peer progress and recovery. Preserve the restoration watchdog, 25-second pause cap, 30-second recovery bound and exact-name cleanup. Controlled tests determine exact tick timing and zero visibility. Also require the separate [healthy and degraded restart exercise](integration-tests.md#healthy-and-degraded-restarts), using default timing and actual sample counts. Record the outcomes separately.
