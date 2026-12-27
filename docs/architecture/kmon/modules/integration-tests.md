# Kafka integration cases

## Responsibility

Prove automatic recovery and continuing latency measurement with real Kafka clients. Keep the five original live tests and three independent recovery cases. A separate, opt-in exercise covers restarts. Use the [shared harness](integration-harness.md) for every case, including data clients and cleanup. Exercise a broker stall separately so it cannot invalidate healthy-cluster results.

## Interface

Use package `kmon` with the `integration` build constraint. Retain the original case files and names. Keep the recovery cases in the tagged `recovery_integration_test.go`. Each of the eight healthy-cluster cases calls `t.Parallel()` first and uses `testify/require`. Generate names from the following tokens.

| Case | Topic token(s) | Main evidence |
| --- | --- | --- |
| `TestKMonIntegration` | `service` | Startup, explicit deletion, confirmed four, automatic correction back to three |
| `TestMonitorIntegration` | `normal` | Replication factor three, all four families on three partitions |
| `TestMonitorIntegrationMirrored` | `mirror` | Replication factor three, separate consumer, four families only at index zero |
| `TestTopicManagerMaybeReconcileTopicNoTopic` | `missing` | Direct creation from confirmed absence |
| `TestTopicManagerMaybeReconcileTopicIncorrectTopic` | `incorrect` | Direct correction of a confirmed one-partition topic |
| `TestKMonDeletionRecovery` | `deletion` | Default interval, real stale error, new topic and monitor, sustained samples |
| `TestKMonSameSizeReplacement` | `replacement` | Default interval, external replacement ID and seeded record survive, one new monitor |
| `TestKMonMirrorDestinationRecovery` | `source`, `destination` | Independent destination recreation, original source and renewed consumption |

The first five cases keep their existing purposes even where a newer case exercises a similar operation. The direct tests cover initial provisioning. The original service case exercises automatic topology correction after startup. The two default-interval normal cases prove recovery without waiting for a scheduled tick.

## Interactions

```mermaid
flowchart TD
    A[Established monitor A and topic T1] --> D[External delete]
    D -->|deletion case| M[Manager creates T2]
    D -->|same-size case| E[Fixture creates and seeds T2]
    M --> B[One monitor B]
    E --> B
    B --> S[All twelve counts positive]
    S --> G[All twelve counts increase]
```

Run each fault from a fresh service and topic. The test controls its fault only. Recovery uses the real poll loop, manager, client construction, initial batch, warmup, sampling and callbacks. Never inject a synthetic stale error into a live test, call a replacement callback, force a wake, reset the ticker or manually reconcile to make a recovery pass.

## Behavior

### Default-interval producer faults

For both default-interval normal cases leave `TopicReconciliationFrequencyMin` at zero and verify the resulting **60-minute** interval before launch. Keep the default 100 ms sampling, 60-second windows and three-second warmup. Start KMon once on the reserved absent topic. Require a ready managed layout of three partitions with one replica each, nonzero ID T1, current monitor A and all twelve positive counts. Establish growth before the fault to prove that A was consuming. Record the UUID, pointer, installation sequence and incident recorder position.

* **Deletion only.** Delete the existing T1 using the independent admin and require success. Leave creation entirely to the manager. Do not wait for a transient sequence of missing reads. Require a stale-ID event on A for the managed name and a replacement T2 distinct from T1. Require a ready three-partition, single-replica managed layout.
* **Same-size external recreation.** Under the eight-second mutation budget use the existing fault guard to exclude the manager only while deliberately constructing the replacement. Recheck T1 and A, delete T1 and immediately create the same name with three partitions, one replica per partition, `min.insync.replicas=1` and `LogAppendTime`. Check the create result and observe the exact nonzero new ID T2 distinct from T1 with all partitions ready. If the response provides an ID require equality. Using a fresh case producer with manual partitioning, synchronously send a uniquely identifiable foreign-key record to partition 0. Check the acknowledgement and save its partition, offset, key and value. Require A still current. Release the guard on every exit. Polling and event recording remain live throughout setup. Never wait for an incident or a repair under the guard.

In **each** case require the first real `UNKNOWN_TOPIC_ID` for A and the exact name, even if it arrived during mutation. From its original **t0**, within **15 seconds**, require exactly one new installation B with a distinct pointer and nonempty UUID different from A. Observe B against T2 twice using the [growth predicate](integration-harness.md). First require all four counts positive at each of 0, 1 and 2. Then require each of the twelve counts to have increased on B. No partial vector, new UUID alone or populated A can satisfy this check. Require the same B through the final assertions and record t0, elapsed time to each vector, both vectors and both sets of identities.

After the same-size recovery, verify T2 again and read the saved marker back with a **fresh** direct partition reader at the acknowledged offset. Set an explicit partition offset, avoid a consumer group and check poll errors, exact partition, offset and byte-for-byte key and value. An offset reset, a later probe or having acknowledged the seed earlier is insufficient. Verify T2 and B again after the read. Bound this independent persistence check by the remaining work deadline and an eight-second phase. Do not seed again. The scripted [manager tests](monitor-tests.md) separately drive repeated scheduled checks of B without waiting an hour.

### Independent mirror destination

1. Reserve two different names on the same isolated cluster. The fixture creates only the initial destination explicitly, with three partitions and replication factor three. Set consumer seeds and destination name separately. Run KMon at the default interval and defaults above. The manager creates the source with three single-replica partitions. Capture source ID S, destination ID D1, the mirror monitor pointer, UUID and producer identity.
2. Supply a case-local relay with bounded clients. Read fresh acknowledged probes of that UUID from source partition 1, copy key and value unchanged and send to destination partition 2. Use direct partition reads from the unique source, manual destination partitioning, checked poll and delivery errors and fresh data clients after destination recreation. Forward each selected offset once. Start the first source reader at the beginning of its unique partition. Record the next offset after each successful copy. Keep copying new probes during readiness because the monitored consumer resets at end. Relay traffic is test-only. One isolated cluster suffices without an external replication service.
3. Establish actual consumption on D1 with all four positive, growing counts at index zero alone. Stop admitting copies and finish any in-flight write, then join the first relay before deletion. Fail an ambiguous delivery. Record how many copies it successfully wrote and the last source offset. Delete **only** D1 and require success. Observe the actual stale-ID incident for the destination, check named absence and confirm that S and the source monitor remain unchanged. The manager must issue no destination writes. Require successful external recreation of the destination with the same layout and a distinct ID D2. Fail on a competing creator. A known name conflict while deletion propagates can be retried only while metadata still identifies D1 or absence.
4. Restart the relay with a new destination producer. Consume beyond the recorded source offset and forward new local probes to D2. No other writer supplies mirror records. Within 15 seconds of the first destination stale ID on the healthy cluster require two growing vectors at zero, with the first consume-family counts exceeding the total number of pre-deletion relay writes. This rules out buffered D1 copies. All four maps must have exactly key zero throughout. Check D2 after progress, the same S, same producer and original UUID, and no extra monitor installation. The sequential fake tests verify exact Prometheus label deltas without interference from parallel cases.
5. Stop and join both service and relay work before deleting either name. Check both absences. Relay workers use the work context and pass errors to the test goroutine. No background assertion or unbounded wait is allowed.

### Original running service and four-to-three correction

Keep `TestKMonIntegration` in `kmon_integration_test.go`. Encode the dynamic configuration through `encoding/json` and parse it with `GetKMonConfigFromBytes`, checking both errors. Use 200 ms sampling, default statistics window and a one-minute configuration value. Before launch set **only this case's** manager interval to three seconds.

1. From confirmed absence, run one KMon throughout. Require a ready three-partition managed topic, initial ID and monitor with all twelve positive lengths.
2. Explicitly delete it and require success. Start no competing creator. Require a fresh topic ID, a new monitor pointer and UUID and the correct three-partition structure. This intermediate instance needs no additional sample gate.
3. Under the bounded reconciliation guard revalidate this second instance and ID. Delete and externally recreate the same name with **four** partitions, replication factor one and `min.insync.replicas=1`. Check the write and confirm a third distinct Kafka ID with exactly partitions 0 through 3, ready leaders, one replica each and the second monitor still current. Record this observation before releasing the guard. A create response alone cannot prove the precondition.
4. Leave correction entirely to the running manager. Require three ready single-replica partitions with an ID different from every earlier one, a new pointer and UUID distinct from both predecessors, and all four populated windows on each partition of the final monitor. Recheck identity. Log phase times, layouts, IDs and UUIDs. End promptly at readiness.

### Original standalone and direct tests

In `monitor_integration_test.go` keep the shared standalone helper. Create a unique three-partition topic with **replication factor three** and default settings for each case. Prove readiness first. Use `NewMonitorFromConfig` with three physical partitions, 50 ms sampling and a ten-second window. In normal mode require one shared client and all twelve positive lengths. In the original mirror case use the same owned name for both clients and distinct producer and consumer objects. Require all four positive lengths at zero only. Check client identity before concurrent renewal is possible. Register a fallback close for construction followed by a failed pre-start assertion and transfer ownership to Start on launch. For every expected index require successful end-to-end `Average` and `Percentile` at 50 and 99 with two results. Log counts, mean, median and p99. Do not require positive durations.

In `topic_manager_integration_test.go` retain both direct cases. Start one from confirmed absence. For the other, explicitly create and verify one partition with one replica and record its ID. Construct one manager per case, register close and supply non-nil no-op callbacks. Call `maybeReconcileTopic` synchronously **once** under the direct budget. Require success, fresh metadata for three ready single-replica partitions and a changed ID for the incorrect case. Also require `getTopicNumPartitions` to return three without error under the same deadline. No manager loop or monitor is needed.

### Healthy and degraded restarts

`TestKMonRestartWithOfflineBroker` lives in a separate test file requiring **both** `integration` and `brokeroutage`. This exercise has independent evidence and cleanup. Run by itself on a ready, exclusively owned three-broker cp-kafka 7.8.0 cluster. Run neither this test nor the existing pause exercise alongside any other cluster work. The extra constraint keeps it out of normal builds, `make all_tests`, timing and race runs without skips. Retain [the healthy suite protocol](../overview.md#verification).

**Control and safety.** The verifier controls the broker from a separate terminal on the owned deployment. The test never invokes Docker. Verify controller quorum, advertised listener ownership and persistent broker data across stop/start. Map the selected service to its actual Kafka broker ID. Prefer the middle partition to expose any mistaken compaction of indices. Use reachable healthy seeds for the service during the outage. A seed override alone gives no authority to stop a broker. Before stopping it, arm an independent restoration watchdog and exit/interrupt cleanup targeting that exact container. Do not remove or recreate the container. Cap time down at 60 seconds, restore on any failure and verify all three brokers and leaders return. Include the steps, log signals and command in the README.

For the owned Compose deployment use the equivalent of `docker compose stop` and `docker compose start` on just the verified service. Use the following commands with the owned `KMON_TEST_BROKERS` and a private `TMPDIR` outside the checkout in the test terminal. Supply all three advertised seeds. Match the down broker by node ID and advertised address to omit its seed from the restarted service. Wait for explicit phase signals, never fixed startup sleeps.

```sh
GOTOOLCHAIN=go1.23.8 go test -c -tags 'integration,brokeroutage' -o "$TMPDIR/restart.test" ./pkg/kmon
"$TMPDIR/restart.test" -test.v -test.count=1 -test.run '^TestKMonRestartWithOfflineBroker$' -test.timeout=4m
```

1. Reserve one absent `kmon-it-restart-<uuid>` name. Start a normal service with omitted timings. Verify the default interval, windows, reconciliation period and actual three-second warmup. Establish the managed log and growth on all three partitions. Save the nonzero ID, complete sole assignments, effective managed settings and UUID. Stop and join the service, keeping the log. Seed and acknowledge a foreign-key marker at a known offset on a healthy partition.
2. Launch a fresh service on that name while healthy. Require the same ID and assignment, a new monitor UUID, all twelve growing counts and marker persistence via a fresh direct reader. Stop and join it. Log **STOP BROKER** with the chosen physical partition, sole broker ID and deadline. Allow up to 40 seconds for the external stop and metadata propagation. Require both the named read and listing to confirm that partition unavailable with assignment retained, the other two leaders healthy and the same ID. Do not start timing based on a guess that the broker is down.
3. Launch another fresh service under production defaults with reachable seeds only. Set **t0 immediately before service construction and launch**, including construction, all retries, confirmation, startup and warmup. Do not wait for a stale-ID event or first monitor to start this clock. Require exactly one installation with a fresh UUID. By **t0 + 15 seconds** obtain [A, B and C](integration-harness.md#separate-restart-observer), two successive increases in every healthy partition and family. Verify actual 0, 1, 2 indices, the same log and assignments, and no offline samples. Keep polling every 50 ms with bounded admin calls. No manual reconciliation, synthetic failures or interval overrides.
4. While still down require active 1 and consume timestamp 0 for the offline label, an increase in its produce failures on successive observations after launch, no successful delivery or consumption there and no quantile children for it. Use deltas from prelaunch counters. Check advancing healthy timestamps. Require this evidence within the same 15 seconds. Check presence 1 and readiness true once a peer is fresh. Check the three actual broker mappings, including the offline replica.
5. Log **RESTORE BROKER** immediately on proof. The verifier starts that same service at once. Start a conservative **30-second** recovery budget at this signal, including operator reaction and broker startup. Require all leaders back, two complete positive vectors with growth in all twelve lengths, advancing consume timestamps on all partitions, original ID, same assignments, same outage monitor pointer and UUID and still one installation. Install a forwarding recorder on each restarting manager’s private admin before starting it. Require no administrative mutations, counting both delete paths. Save launch, sample and restoration times and all evidence. Repeated scheduled checks on either side of restoration are covered by [scripted regressions](monitor-tests.md#startup-and-both-metadata-paths) without shortening the live interval.
6. On every exit signal restoration if necessary, stop and join all owners, verify broker health and clean up only the owned name with the independent admin. Confirm absence with a fresh listing and verify the cluster is ready again. Report any unjoined owner or unconfirmed cleanup as a failure. Retain the logs outside the checkout.

### Single-broker stall outside parallel runs

Use a dedicated isolated deployment under the verifier's control. Run this exercise separately from [the healthy timing and race protocol](../overview.md). Never pause a broker selected solely from an arbitrary seed override. On an owned three-broker Compose cluster run one normal kmon process with defaults, a fresh unique managed name and its own metrics port. Confirm initial absence before startup. Record the sole monitor start UUID, Kafka ID, actual partition assignments and two advancing success-counter snapshots. Choose one broker holding a single probe partition. Arrange unconditional restoration before stalling it.

Pause that broker alone. With bounded polling, require an increase in produce failures for its partition and at least two observations of continuing produce and consume progress on **each** healthy peer while stalled. Allow the five-second delivery deadline to elapse and cap the stall at 25 seconds. For item 1, hold it for at least 12 seconds and scrape every second. The stalled partition's `kmon_oldest_outstanding_probe_age_seconds` must exceed 1 within 3 seconds and 10 within 12 seconds of its last acknowledged probe, while both peers stay below 1. After restoration it must drop below 1 within two refreshes of its held callbacks returning. End it on proof or failure. Restore the broker on every exit. Within 30 seconds require all partitions to progress again, the same topic ID and no monitor stop or additional start in the service log before intentional shutdown. Preserve logs and partition deltas. Stop the process, close clients, delete only the owned name and confirm absence and restored readiness. The deterministic outage test additionally checks exact per-family samples throughout the stall. This separate operation never introduces a skip or cluster-wide fault into the tagged suite.

### Secured broker outside parallel runs

Item 3 adds one check against real Kafka, for the parts `kfake` cannot show: Kafka's own authentication errors and permissions. Run it by hand with the built binary on a separate deployment you own. The healthy suite, its timing and its cluster stay unchanged.

**Deployment.** Add `docker-compose.secure.yml` with one `confluentinc/cp-kafka:7.8.0` KRaft broker under its own project, container name and loopback ports. Give it a `SASL_SSL` listener for kmon and a plaintext listener reachable only inside the container for setup. Use PEM files from a private temporary directory outside the checkout. Enable the standard authorizer. Create one SCRAM-SHA-512 user and grant only the [documented ordinary-mode permissions](connection-security.md#permissions) on one unique topic name. Never commit a key or password.

1. Start kmon with valid settings on the absent topic. Require it to create the topic and return 200 on `/ready` within 15 seconds of the broker being ready. This also proves the permission table is sufficient.
2. Restart kmon and require it to reuse the same topic ID.
3. Run once with a wrong password and once with an unrelated CA. Each must record at least two failed reconciliation passes, keep `/ready` at 503 throughout and leave the topic unchanged.
4. Search all output, with `-debug` on, for the username, password and key text. None may appear.
5. Stop kmon, delete the exact topic, confirm its absence, then remove only this deployment and its temporary files.

Record this exercise separately from the healthy-suite results.
