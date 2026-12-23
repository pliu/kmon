# Integration harness

## Responsibility

Provide isolated topics, client ownership, bounded observations and reliable cleanup for the eight parallel [live cases](integration-tests.md) and a separate restart exercise. The standard deadlines and parallelism apply to the eight cases. Keep test work out of production timing and avoid shared metrics as readiness signals. Fail with the last useful evidence when Kafka or a monitor stops making progress.

## Interface

Keep helpers private to package `kmon` under `//go:build integration` in `integration_helpers_test.go` and the tagged test files. Extend `integration_fixture_test.go` and the existing observation tests. Use the pinned dependencies and `testify/require` in the test goroutine.

| Input or helper | Contract |
| --- | --- |
| `integrationBrokers` | Read `KMON_TEST_BROKERS` without changing it. Unset selects `localhost:10000`. Split on commas, trim, parse host and decimal port 1 through 65535. Keep bracketed IPv6 support and validation of whitespace and malformed host characters. An explicit empty or invalid entry fails before client creation. Never fall back on connection failure. |
| `integrationTopic` | Generate `kmon-it-<case>-<uuid>` with a new `uuid.NewString()` for every name on every invocation. Log exact names. |
| `integrationFixture` | One work context and cancel, seeds, independent admin, owner completion signals and last phase. Keep a name, ownership flag and last usable `kadm.TopicDetail` **per topic**. Give the mirror recovery case two such entries with a shared shutdown barrier. |
| `integrationPhase` | Track an absolute deadline, phase start, target, last observation, last Kafka error and parent. Accept an explicit start and deadline for stale-ID recovery. Never start a new budget when changing observation steps. |
| Topic observation | Return presence, ID, partition numbers, leaders, replicas and request, topic and partition errors. Validate the exact requested entry. Distinguish absence from unknown state. |
| `observeMonitor` | From one pointer return UUID, mode, physical count, exact keys and all window lengths by family and index. Nil is pending. A malformed non-nil monitor is a failure. |
| Service observation | Combine a guarded monitor snapshot with exact topic metadata, expected identity equality or exclusions and the required sample predicate. Allow an unchanged source ID and monitor in mirror recovery. |
| Event recorder | A fixture-local, concurrency-safe recorder receives installation and incident observations. Install it on KMon before launch so each monitor inherits the incident observer before publication. Capture the time of the original poll, error, topic, UUID and physical partition, plus ordered installations with pointer and UUID. |

Use events solely for observation. Keep callbacks short, copy immutable values and use a small lock or buffered signal with stored state. Never wait for the test goroutine, acquire `reconcileMu`, change recovery behavior or replace the production warning or wake. Do not attach hooks to a running monitor, change global logging, read an unprotected cancel function or inspect mutable manager fields during a pass.

## Interactions

### Setup and ownership

1. Call `t.Parallel()` at the top of each healthy-suite live test before allocating resources or starting deadlines. Sequential global-delta tests finish before parallel live work resumes. Set a **60-second** work deadline and register cleanup as resources are acquired.
2. In the eight healthy cases use the same seeds for every client, including KMon, the external admin, relay and mirror clients. The fixture admin uses `kgo.RequestRetries(0)`. Verify three distinct nonnegative broker IDs and an elected controller via `BrokerMetadata`. Require confirmed initial absence of every reserved name with auto-creation off. A collision fails and remains unowned.
3. Mark a reserved managed name owned immediately before launching KMon or invoking direct reconciliation. For initial fixture creations, arm ownership before the request to cover possibly committed writes. Disarm on a definite initial `TopicAlreadyExists`. Keep ownership across deliberate deletion and recreation of an owned topic. Never use a prefix as a deletion target.
4. Retain one wrapper per case around `KMon.Start` or `Monitor.Start`. Signal return immediately and fail if it precedes requested shutdown. For KMon close the final done signal only after `Start` returns and `monitorWG.Wait` joins every launch. Arrange deterministic close for direct managers and every auxiliary producer or reader. Register ownership before any assertion can fail.
5. Use the independent admin for fault operations and observations. For controlled recreations, `withFaultGuard` polls `TryLock` against the mutation deadline. Arrange deferred unlock before polling so cancellation after acquisition also releases it. Never hold the guard while waiting for recovery, shutting down or cleaning up.

### Deadlines and polling

Poll synchronously on entry, then every **50 ms** while unmet. Select on context, premature owner return and timer. Check again after observations and before accepting success. Stop timers and cancel child contexts. No detached request per tick, busy loops or fixed test sleeps. Bound each read-only metadata call by two seconds and the remaining phase deadline. Pass the remaining phase budget to direct manager calls and writes, including the Kafka request timeout via `SetTimeoutMillis`.

| Phase | Maximum budget |
| --- | ---: |
| Cluster readiness and initial absence | 5 s |
| Explicit create, delete or guarded mutation including metadata proof | 8 s per phase |
| Direct reconciliation and final metadata | 12 s |
| Startup or original service recovery | 15 s per phase |
| First stale-ID evidence | 15 s from initiating the fault |
| Default-interval recovery including both sample observations | 15 s from the first stale-ID poll |
| Shutdown join and then cleanup | Separate 10 s budgets independent of the work context |

Cap work phases by the parent. Before fault injection record the starting monitor and recorder position. Define **t0** as the earliest live `kerr.UnknownTopicID` observation for that UUID and subscribed topic after fault initiation. Use monotonic time captured during batch handling. Fail if no such event arrives. The recovery deadline is **t0 + 15 seconds**, even if the controller acknowledgement, setup guard release, seed write, event delivery or observer's first read comes later. Check the stored time immediately after setup. A late start has only the remaining budget. Never restart this clock on retries, publication, first samples or partial progress.

Report test, phase, exact names, elapsed time, deadline, target, last usable observation, latest Kafka error and context reason. Include broker IDs, layout, expected and observed Kafka IDs, nil or changing pointers, UUIDs, event times, installation history and both complete count vectors when relevant. Retain useful state if a final request times out. Describe busy guard, direct pre-call state or last shutdown stage as applicable. Say when no observation completed. Never perform an unbounded diagnostic request.

## Behavior

### Metadata and mutations

Use fresh single-name reads and check the request, named response, topic and all partition errors. Only named `kerr.UnknownTopicOrPartition` with no contradictory data confirms absence. Reject missing or malformed responses. Healthy-suite presence on the reference cluster requires nonzero topic ID, contiguous expected keys from zero, nonnegative leaders and expected replica count on every partition. A metadata read can miss a transient absence during automatic recreation. Use the checked delete acknowledgement plus the new ID for that fault.

Retry propagation mismatches, missing leaders, child read timeouts, transient dial and retriable broker or Kafka errors within the deadline. Authorization, invalid configuration and malformed replies are terminal. Preserve a structural monitor failure even alongside a retriable metadata error. For mutations use checked single-topic `CreateTopic` and `DeleteTopic` results. With plural responses check request, exact entries and individual errors. An intentional deletion must succeed. Accept missing on idempotent cleanup. Retry only a definite `TopicAlreadyExists` during propagation after a deliberate deletion of an owned name. Require successful external creation and metadata proof. An ambiguous write fails the test and leaves cleanup armed.

### Readiness and growth

Bracket each KMon metadata and statistics observation with two `currentMonitor()` loads. Accept only the same non-nil pointer before and after. Snapshot the immutable map structure first, then read every `Stats.Len` under its own lock. Expect three physical partitions and four families named `producerAckStats`, `p2bStats`, `b2cStats` and `e2eStats`. Normal mode requires exactly 0, 1 and 2 in every map. Mirror requires exactly 0. Require nonempty UUID, intended mode and non-nil windows. Check client sharing before starting concurrent polling or through a synchronized snapshot.

For ordinary readiness require positive lengths everywhere in one observation. Zero milliseconds is valid. The original service case's intermediate replacement needs only structure and identity. For growth, freeze the **first complete positive vector** of the intended recovered instance. Require a later complete vector with **every** entry strictly greater than its corresponding frozen value. Keep a fixed baseline until success. Require the same pointer, UUID, Kafka identities and expected structure for both. Reject a second installation, even if the observer missed it between polls. The 60-second window spans the measured recovery. No combining different instances, partial observations, process counters or old quantile values.

Extend the tagged stub tests for multi-name ownership, deadlines anchored before setup completes, missing errors, stale or extra installations, unchanged one-family counts, mixed snapshots, malformed maps and wrong exact IDs. Retain seed, retry, collision, timeout, guard-release and cleanup-order coverage.

### Separate restart observer

The [restart exercise](integration-tests.md#healthy-and-degraded-restarts) runs alone under an additional `brokeroutage` build constraint. Only the live driver needs this extra tag. Keep `topicError`, `topicReady`, `waitGrowth` and the eight healthy cases strict. Add test-only observation in `pkg/kmon` with no new process metric or debug endpoint. The test can use the default registry for the separate active, freshness, delivery and broker checks because no other service is running in that test process. Snapshot cumulative counters at each restart and compare deltas. Do not infer sample counts from those counters.

Reuse naming, ownership, admin, deadlines and cleanup helpers with a separate parent work limit of three minutes. Keep the admin and owned topic alive across launches. For each launch use a fresh service, context, event recorder, return channel and join barrier. Cancel and join the preceding service before starting the next. Do not reuse a cancelled fixture work context. Retain all owners for cleanup if setup fails halfway through.

For the outage only, use an independent named admin read that accepts the specific lost-leader evidence for the expected partition. Do not call the production validator to determine test success. Require the original ID, name, keys, same sole replica per partition and both other leaders available on their assigned brokers. Reject other errors or layout changes. Cross-check the full listing at the phase boundaries. Bracket reads and `observeMonitor` with pointer loads and check the event recorder. Never hold the manager mutex while observing progress.

Define three complete timestamped samples A, B and C on the same installation. Each sample contains the exact four maps and all three keys. Require all eight healthy lengths positive at A. Freeze A until every healthy length is strictly larger at B, then freeze B until all eight grow again at C. An unchanged entry blocks advancement. All four lengths on the offline partition stay zero. Do not require the existing all-partitions `samplesReady` flag while down. After restoration use the standard all-twelve growth predicate with the same installation. Record all three complete vectors.

Put the pure growth predicate and its scripted tests under the ordinary `integration` tag so the full suite runs them. Exercise the observer with tagged fakes for a middle missing leader, one flat family, one healthy peer only, a nonempty offline window, wrong ID or broker, changing UUID, missed installation, late third vector and restoration timeout. Keep fake tests independent of Docker.

### Cleanup on every exit

Release any test-held guard, cancel work and stop auxiliary senders and readers. Join all owners before deletion. Direct calls are synchronous and their admin closes exactly once. Never independently close clients owned by Start. On failed join report the potentially live names and owner and fail without racing it with deletion.

Use a fresh bounded background context and the still-open fixture admin. Delete each exact owned name and stop its wait at the first confirmed absence. Attempt cleanup of both mirror names even if one fails. Log each confirmation. Close the fixture admin last, including on setup, join and delete failures. Preserve the original failure, aggregate cleanup errors and report with `t.Errorf` so one error cannot skip remaining closes. Any failed cleanup invalidates a run.
