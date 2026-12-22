# Integration harness

## Responsibility

Give each of the [five live cases](integration-tests.md) exclusive ownership of its Kafka topic, clients, observations and cleanup. A slow broker must produce a bounded, informative failure. Run the cases concurrently without sharing mutable fixtures or accepting another monitor's progress.

## Interface

Put common helpers in `pkg/kmon/integration_helpers_test.go` under `//go:build integration`, in package `kmon`. Retain that constraint on the three case files. Keep helper types private. Use the existing Go standard library, `google/uuid`, `testify/require`, `franz-go` v1.19.5 and `kadm` v1.16.1.

| Input or helper | Contract |
| --- | --- |
| `KMON_TEST_BROKERS` | Test-only comma-separated seed addresses. If unset, use the existing Compose seed `localhost:10000`. Trim entries. Require a nonempty host and decimal port from 1 through 65535 using host-port parsing, including bracketed IPv6. Fail on an explicitly empty value or invalid entry before creating clients. |
| Case fixture | After `t.Parallel()`, allocate a fresh work context, cancel function, seeds, case-specific topic, independent admin, ownership flag and completion signal for any background start. Register `t.Cleanup` as resources are acquired. |
| Topic name | Use `kmon-it-<case>-<uuid>` with a short case name and a fresh `uuid.NewString()` **per invocation**. Valid case tokens are `service`, `normal`, `mirror`, `missing` and `incorrect`. Log the exact name for diagnosis and cleanup verification. |
| Topic observation | Take a context and exact topic. Return presence, topic ID, partition numbers, leaders, replica counts, topic and partition errors and request error. Represent unknown state separately from confirmed absence. |
| Monitor observation | Take a specific `*Monitor`, expected mode and expected physical count. Return UUID, actual mode, count, map keys and lengths by family and index, including missing entries. Handle nil safely. |
| Wait | Take a parent context, phase name, budget, expected outcome and synchronous observation function. Each observation returns its state and either success, a retryable mismatch or a terminal error. Return the successful observation or a detailed error to the test goroutine. |

Read the environment without changing it. Supply the same seed values to every client in the case, including the manager, external admin and both mirror clients. The mirror case alone uses one topic for its own source and destination. No fixed shared topics, registry resets, package-wide mutable state, hardcoded fallback on connection failure or test skips.

## Interactions

### Setup and ownership

1. Call `t.Parallel()` at the start of each top-level live test, before creating resources or starting a timeout. Leave the tests that depend on global counter deltas sequential. The Go test runner then completes those sequential tests before resuming the parallel cases.
2. Give work a 60-second parent deadline. Create the fixture's general client and `kadm.NewClient` wrapper, checking construction. Use `BrokerMetadata` to verify three distinct broker IDs and a controller, then query the generated name with topic auto-creation disabled. Require confirmed initial absence. An existing name is a collision. Fail without deleting or adopting it.
3. Before starting the manager or invoking its direct pass on the reserved absent name, mark the name as owned for cleanup. For explicit initial creations, register cleanup before requesting creation, mark ownership for a successful or possibly committed request, and disarm deletion on a definite initial `TopicAlreadyExists` collision. Keep ownership across the service case's deliberate deletions and recreations. A fixture never deletes by prefix or enumerates topics to select deletion targets.
4. Use the fixture admin for external Kafka observations and mutations. Running monitors and managers own their own clients. Direct cases also exercise the manager's own count method synchronously. After successful construction, immediately arrange either a synchronous close for a direct manager or the joined background lifecycle below. Do not leave a failure path between obtaining a client and registering its owner.
5. Run `Monitor.Start(ctx)` or `KMon.Start()` in a per-case wrapper. Close its done channel only after return and, for KMon, after joining **every** monitor through [the service wait group](service.md). Detect premature return during waits. Only the test goroutine calls `require` or fails the test. Use `t.Helper` for helper attribution.

### Bounded observations

Poll immediately, then every **50 ms** while unmet using a timer or ticker selectable against cancellation. Stop timers on all exits. Keep a single absolute deadline per phase, including time inside requests and lock acquisition. Derive request contexts from that deadline. Never start a detached request on each tick, busy-loop, use fixed test sleeps or reset a deadline when a partial observation succeeds.

| Operation | Upper bound |
| --- | ---: |
| Cluster and initial absence | 5 s |
| Explicit creation or mutation and metadata confirmation, including fault isolation | 8 s per phase |
| One direct `maybeReconcileTopic` pass and final metadata check | 12 s |
| Startup or a recovery, including required samples | 15 s per phase |
| Shutdown join, then fresh admin cleanup | 10 s each, independent of the work context |

Cap phase deadlines by the parent. Use a child bound of at most two seconds per read-only metadata request. Cancel it after the call. Retry a child read timeout while the phase is live. Pass the remaining phase budget to writes and direct manager calls. The manager's running loop receives the fixture work context, so any failed assertion or phase timeout ends that work through cleanup. These limits bound failures. Success proceeds immediately. The performance target applies to the full binary, independently of the watchdogs.

On timeout report test, phase, topic, elapsed time, target, context reason, last usable observation and most recent Kafka error. Keep the previous useful state if a final request times out. Include broker IDs or partition layout and topic ID, expected and observed UUIDs, any nil monitor or changed identity, and the four per-index sample counts where applicable. Distinguish missing entries from zero counts. During lock acquisition report whether reconciliation was still busy. Report the last completed stage for shutdown. If no observation completed, say so. For a direct call retain the pre-call metadata and returned error. Do not issue an unbounded last diagnostic request.

## Behavior

### Kafka success and failure

* Use fresh, exact-name `ListTopics(ctx, name)` reads. Check request error, named entry, `TopicDetail.Err` and each `PartitionDetail.Err` before interpreting counts. A named `kerr.UnknownTopicOrPartition` is absence. An omitted required response or a failed request is not proof of absence. A present topic on this cluster has a nonzero topic ID. For readiness require exactly the expected contiguous partitions starting at zero, nonnegative leaders and the expected replica count on **each** partition.
* Retry pending propagation, stale IDs or counts, missing leaders, temporarily unknown topics while waiting for presence and retriable Kafka metadata errors within the deadline. Treat authorization, invalid configuration, malformed replies and other permanent errors as terminal. A missing cluster, incorrect broker count or missing samples must fail the case. Never convert a Kafka error into a successful partition count.
* Prefer the pinned single-topic `CreateTopic` and `DeleteTopic` methods. They surface transport errors, missing responses and per-topic errors in the returned error. Check the result with operation and topic context. With any plural API verify the request, presence of the requested entry and its individual error. Do not discard a response-level error via an unchecked map lookup. An explicit deletion of a topic known to exist must succeed. Accept `UnknownTopicOrPartition` on idempotent cleanup. The manager keeps its own [reconciliation rules](service.md).
* Avoid blindly retrying mutations. Only the owned four-partition recreation can retry `TopicAlreadyExists` during deletion propagation, under the same deadline and with reconciliation excluded. Require successful creation and subsequent metadata proof. A write timeout cannot prove either success or failure of the broker-side change. Report it and run cleanup.

### Readiness belongs to one instance

For each observation capture one monitor pointer. For KMon use `currentMonitor()`, inspect only that instance, then load again and require the same pointer before accepting. A nil pointer during replacement is pending. Never read the raw publishing field, compare only a UUID while sampling a different pointer, or combine partial successes across observations. Check the work context and completion signal before accepting.

Each new instance owns initially empty `producerAckStats`, `p2bStats`, `b2cStats` and `e2eStats`. Validate exact map keys and non-nil values before calling `Len`. Normal mode requires keys 0, 1 and 2. Mirror mode requires just key 0. Both have three physical partitions. A non-nil monitor with the wrong immutable structure fails immediately.

For sample readiness require **positive lengths in every family at every expected key in one pass**. A zero count is pending. Zero milliseconds is a valid value. A fresh UUID with its own populated maps proves fresh samples. Never use aggregate Prometheus values, old pointers, raw client activity or a warmup acknowledgement by itself. The intermediate replacement after explicit deletion needs identity and structure only.

### Cleanup on every exit

1. On success, timeout or `require` failure release any test-held reconciliation guard, cancel the case and wait for the registered done signal within the independent join budget. Direct calls are synchronous. Close the direct manager's admin once after the call. Never separately close clients owned by `Start`.
2. Only after the writer stops, use a **fresh** bounded background-derived context and the still-open fixture admin to delete the exact owned name and confirm absence. Stop on the first confirmed absence. With writers stopped there is no test-driven recreation. A failed join is a test failure. Identify the potentially live owner and topic instead of racing a live reconciler with a destructive request.
3. Always close the fixture admin last, including if setup, join or deletion failed. Preserve the original failure and report cleanup errors separately with `t.Errorf`. Do not let a fatal cleanup assertion skip remaining resource closes. A cleanup failure cannot yield a passing run.
