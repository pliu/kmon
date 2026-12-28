# kmon

A Kafka monitoring tool written in Go to provide insights into Kafka cluster performance and behavior. See the [architecture overview](docs/architecture/kmon/overview.md) for how kmon manages topics, sends probes and exports measurements.

## Configuration

kmon reads **one JSON object** regardless of the file extension. Without `-config.path` it reads `config.yaml` in the working directory. This legacy filename still requires JSON. YAML syntax, additional objects and trailing text cause startup to fail.

For the repository's dedicated local cluster, reserve `kmon-probe` exclusively for this instance and save the following as `probe.json`. **kmon can delete and recreate an incompatible producer topic.** See [topic ownership and recovery](#topic-ownership-and-recovery) before choosing a name.

```json
{
  "producerKafkaConfig": { "seedBrokers": ["localhost:10000"] },
  "producerMonitoringTopic": "kmon-probe",
  "sampleFrequencyMs": 100
}
```

```sh
./build/kmon -config.path probe.json
```

[test_config.json](test_config.json) shows the minimal configuration. Each Kafka object requires `seedBrokers`, a nonempty array of strings containing hostnames or IP addresses with optional ports. It also accepts the optional `tls` and `sasl` objects described under [TLS and SASL](#tls-and-sasl).

| Field | Purpose and default |
| --- | --- |
| `producerKafkaConfig` | Required. Seed brokers and optional security settings for the source cluster. |
| `producerMonitoringTopic` | Required. Names the dedicated source topic. |
| `consumerKafkaConfig` | Enables mirror mode. Seed brokers and optional security settings for the destination cluster. Omit to consume from the source topic. |
| `consumerMonitoringTopic` | Required in mirror mode. Ignored in ordinary mode. |
| `sampleFrequencyMs` | Time between probe batches, default 100 milliseconds. See [sampling coverage](#sampling-coverage) for choosing a period the host can sustain. |
| `statsWindowSeconds` | Latency statistics window, default 60 seconds. |
| `topicReconciliationFrequencyMin` | Time between scheduled topic checks, default 60 minutes. |

Use positive integers for timing settings. Zero or omission selects the default. An explicit `null` causes startup to fail.

**Before upgrading**, check the top level and both Kafka objects for previously ignored keys. Unknown settings now abort startup before kmon contacts Kafka. Correct misspellings such as `sampleFrequencyMillis` to `sampleFrequencyMs`. `tls` and `sasl` belong inside a Kafka object. At the top level they are unknown settings.

### TLS and SASL

Add `tls`, `sasl` or both to a Kafka object to secure every connection kmon opens to that cluster. Without them kmon connects in plaintext.

**Neither side inherits from the other.** `producerKafkaConfig` and `consumerKafkaConfig` are configured separately, even when both name the same cluster. If the consumer object has no `tls`, kmon connects to the destination in plaintext even when the producer uses TLS. In ordinary mode the producer object covers both production and consumption.

| Field | Rule |
| --- | --- |
| `tls` | Its presence enables TLS 1.2 or later. `{}` trusts the system's certificate authorities and verifies each broker's own hostname. |
| `tls.ca` | Source of a PEM bundle that **replaces** the system's authorities. It may contain only certificates. |
| `tls.serverName` | One hostname or IP address, without a port, to verify on every broker of this cluster. Omit it to verify the host being dialed. Set it when the certificates do not match the addresses brokers advertise. |
| `tls.certificate`, `tls.privateKey` | Sources of a PEM client certificate chain and its unencrypted key, for mutual TLS. Supply both or neither. |
| `sasl` | Its presence enables SASL. All three fields below are required. |
| `sasl.mechanism` | Exactly `PLAIN`, `SCRAM-SHA-256` or `SCRAM-SHA-512`. |
| `sasl.username` | The username itself, not a source. It must be nonempty and contain no NUL character. |
| `sasl.password` | Source of the password, which must be nonempty and contain no NUL character. |

A **source** says where to read a value and has exactly one field, `{"file": "<path>"}` or `{"env": "<name>"}`. Secrets cannot be written into the configuration itself.

- A file must be a regular file of at most 1 MiB. Symlinks are followed. Relative paths start at the working directory, like `-config.path`.
- An environment variable name contains only ASCII letters, digits and underscores and does not start with a digit. The variable must be set and nonempty.
- kmon removes one trailing LF or CRLF from a password file, then checks that the rest is nonempty and contains no NUL. A file holding only a newline is rejected. So is one saved as UTF-16, which contains NUL bytes. Use UTF-8 or ASCII.
- kmon uses a password from a variable exactly as it is, including any trailing newline.

An explicit `null` or empty string for any of these fields causes startup to fail. A `null` therefore cannot silently turn security off, and a template that fills in nothing cannot select another source or certificate name. Leave out a field you do not use. An invalid setting or unreadable source stops startup before kmon contacts Kafka. The error names the field, never the configured value.

| Kafka listener | `tls` | `sasl` | Notes |
| --- | --- | --- | --- |
| `PLAINTEXT` | absent | absent | |
| `SSL` | set | absent | Add the client pair for mutual TLS. |
| `SASL_SSL` | set | set | Any supported mechanism, with or without a client pair. |
| `SASL_PLAINTEXT` | absent | set | Avoid `PLAIN` here, because it sends the password unencrypted. kmon logs one warning at startup for each Kafka object that does. |

kmon does not support OAUTHBEARER, GSSAPI, AWS IAM, JKS or PKCS#12 stores or encrypted private keys. Certificate verification cannot be turned off.

**Restart kmon after rotating a password, key or certificate.** kmon reads each source once at startup and keeps using those values, including after it replaces a monitor or renews the mirror consumer. A restart keeps the topic and starts a new monitor.

Ordinary mode, with SCRAM over TLS:

```json
{
  "producerKafkaConfig": {
    "seedBrokers": ["kafka-1.example.com:9093", "kafka-2.example.com:9093"],
    "tls": { "ca": { "file": "/etc/kmon/source-ca.pem" } },
    "sasl": {
      "mechanism": "SCRAM-SHA-512",
      "username": "kmon",
      "password": { "env": "KMON_SOURCE_PASSWORD" }
    }
  },
  "producerMonitoringTopic": "kmon-probe"
}
```

Mirror mode, with a different authority, mutual TLS and separate credentials for the destination:

```json
{
  "producerKafkaConfig": {
    "seedBrokers": ["source.example.com:9093"],
    "tls": { "ca": { "file": "/etc/kmon/source-ca.pem" } },
    "sasl": {
      "mechanism": "SCRAM-SHA-512",
      "username": "kmon-source",
      "password": { "file": "/run/secrets/source-password" }
    }
  },
  "producerMonitoringTopic": "kmon-probe",
  "consumerKafkaConfig": {
    "seedBrokers": ["10.0.0.5:9093"],
    "tls": {
      "ca": { "file": "/etc/kmon/destination-ca.pem" },
      "serverName": "destination.example.com",
      "certificate": { "file": "/etc/kmon/client.pem" },
      "privateKey": { "file": "/run/secrets/client-key.pem" }
    },
    "sasl": {
      "mechanism": "SCRAM-SHA-256",
      "username": "kmon-destination",
      "password": { "env": "KMON_DESTINATION_PASSWORD" }
    }
  },
  "consumerMonitoringTopic": "source.kmon-probe"
}
```

#### Kafka permissions

On a cluster with access control, give each configured user these permissions. kmon uses no consumer group, so it needs no group permission.

| User | Resource | Operations |
| --- | --- | --- |
| Producer side, both modes | `producerMonitoringTopic` | Describe, DescribeConfigs, Create, Delete, Write |
| Producer side, ordinary mode | `producerMonitoringTopic` | also Read |
| Producer side, older brokers | Cluster | IdempotentWrite, where the broker does not accept Write on a topic for idempotent producers |
| Consumer side, mirror mode | `consumerMonitoringTopic` | Describe, Read |

Describe on other topics is optional. Kafka leaves topics out of the full listing when the user cannot describe them, and kmon uses that listing to find brokers that are offline when a topic is first created.

Kafka already includes Describe in Read, Write and Delete, so on current brokers kmon also works without a separate Describe rule.

A missing permission shows up in different places.

| Missing | Symptom |
| --- | --- |
| Create, Delete or DescribeConfigs | The log reports `failed to reconcile topic` with `TOPIC_AUTHORIZATION_FAILED` when kmon next needs that permission. Create is needed to create or replace the topic, Delete only to replace an incompatible topic and DescribeConfigs to check an existing topic at startup. |
| Write | `kmon_produce_message_failure_count` rises with cause `callback_error` and `/ready` stays 503. If the user cannot write to any topic, kmon also logs `Kafka refused a producer ID` once with `CLUSTER_AUTHORIZATION_FAILED`. Nothing is logged if the user can write to other topics. |
| Read, on either side | Nothing is logged. `kmon_consume_message_failure_count` rises while `kmon_produce_message_count` also rises, and `/ready` stays 503. |

**Granting a missing permission needs no restart.** After a refused producer ID, kmon asks again every five seconds over a new connection and resumes as soon as a broker accepts. Brokers can learn of a new permission at different times, so this can take a few attempts. With slow sampling it also waits for the next sample. The monitor and its latency windows stay the same. The log then reports `Kafka granted a producer ID`.

The [separate secured broker](#separate-secured-broker) exercise checks that the documented permissions are sufficient.

#### Troubleshooting rejected connections

Settings that load correctly can still be rejected by a broker, or can reject the broker's certificate. kmon then keeps running and retrying. `/healthz` stays 200 and `/ready` never leaves 503.

| Rejected settings | Log | Metrics |
| --- | --- | --- |
| `producerKafkaConfig`, in either mode | `failed to reconcile topic - retrying in 5s` after each failed pass, with the cause | `kmon_reconciliation_failures_total` rises. `kmon_monitor_present` and `kmon_last_successful_reconciliation_timestamp_seconds` stay 0. |
| `consumerKafkaConfig`, in mirror mode | **Nothing** | `kmon_monitor_present` is 1 and `kmon_produce_message_count` rises, but `kmon_last_successful_consume_timestamp_seconds{partition="0"}` stays 0. `kmon_reconciliation_failures_total` and `kmon_consume_message_failure_count` do not move. |

**A rejected mirror consumer logs nothing**, even with `-debug`, because the Kafka client keeps retrying internally. A relay that copies no probes looks the same. Check the `tls` and `sasl` settings of `consumerKafkaConfig` and the destination broker's log first, then the relay.

For a rejected producer, the logged cause narrows down the setting.

| Cause in the log | Check |
| --- | --- |
| `x509: certificate signed by unknown authority` | `tls.ca` must contain the authority that signed the broker's certificate. |
| `SASL_AUTHENTICATION_FAILED` | `sasl.username` and `sasl.password`. kmon drops the broker's own message, because it can quote private data. |
| `UNKNOWN_SERVER_ERROR` or another Kafka error | The broker's log has the details. kmon reports only the Kafka error and drops any message the broker adds. |
| `EOF` | The broker closed the connection. Some do this instead of reporting a wrong password. The first failure can take about 30 seconds to appear. |
| `TOPIC_AUTHORIZATION_FAILED` | The login works, but the user lacks Create, Delete or DescribeConfigs on `producerMonitoringTopic`. A missing Read is not logged, and a missing Write is reported differently. See [Kafka permissions](#kafka-permissions). |

## Metrics listener and shutdown

After reading and decoding the configuration, kmon binds the TCP port selected by `-metrics.port` (default `2112`) before creating any Kafka client. If the port is busy or invalid, kmon logs the attempted address and cause and exits nonzero without contacting Kafka or trying another port. Set `-metrics.port 0` to let the OS choose a port. The startup log shows the bound address.

Once setup succeeds, `/metrics` can answer while kmon is still waiting for Kafka. An unexpected HTTP serving failure cancels monitoring and causes a nonzero exit. SIGINT and SIGTERM also cancel monitoring. In either case, kmon allows up to five seconds for active HTTP requests to finish. A clean signal shutdown exits zero. If HTTP shutdown fails or times out, kmon forces connections closed and exits nonzero.

## Topic ownership and recovery

`producerMonitoringTopic` is required in ordinary and mirror modes. Use 1 to 249 ASCII letters, digits, periods, underscores or hyphens. The names `.` and `..` are reserved. kmon does not trim whitespace. Existing configurations with a missing or invalid producer topic now fail at startup before kmon contacts Kafka. The same rules apply to `consumerMonitoringTopic` when `consumerKafkaConfig` is set. Otherwise kmon ignores the destination name.

Reserve `producerMonitoringTopic` exclusively for one kmon instance. **A confirmed incompatible topic can be deleted and recreated.** Grant the producer principal `DescribeConfigs` on this topic so kmon can check its effective settings at startup. If Kafka denies the read or returns incomplete or invalid settings, kmon leaves the topic untouched and retries after five seconds.

On a healthy or degraded restart, kmon reuses the existing log and preserves its Kafka topic ID, records and partition order when both conditions hold.

- There is one partition per discovered broker and one replica per partition. The assignments cover every broker ID exactly once, including known offline brokers, in any order.
- The effective settings are `message.timestamp.type=LogAppendTime`, `min.insync.replicas=1` and `retention.ms=1800000` (30 minutes). Inherited values count.

If a partition leader is unavailable or missing from Kafka's live broker list, reuse requires a consistent nonzero topic ID and at least one partition with a live leader. On older clusters without topic IDs, kmon waits for all leaders to be live. A leader, replica or broker availability error during confirmation defers destructive repair until a fresh healthy check, even if a retry succeeds.

To restart, stop the previous instance, keep the producer topic in place and start kmon with the same name and reachable seed brokers. Verify that the Kafka topic ID stays the same and that probes resume after warmup. Each process starts a fresh monitor with its own UUID as the probe key and empty latency windows. If the assignment or settings are incompatible, kmon waits for healthy, consistent metadata before correction. A missing topic requires creation at the full discovered size, which can fail until an offline broker returns.

On each create, kmon assigns partitions starting at zero in ascending numeric order of broker ID. For broker IDs 11, 2 and 7, partitions 0, 1 and 2 have sole replicas on brokers 2, 7 and 11 respectively. The first creation after an upgrade can differ from an older layout. The rule applies automatically to future creates. No manual recreation is needed.

Once running, kmon checks the producer topic ID, partition count and broker membership every 60 minutes by default (`topicReconciliationFrequencyMin`). In ordinary mode a fetch reporting `UNKNOWN_TOPIC_ID` triggers an early identity check. Scheduled checks still detect a replacement if no fetch error surfaces.

- After confirming absence, the manager recreates the topic with managed settings. A failed metadata request alone cannot establish absence.
- If the ID changes while the partition count remains correct and the broker set stays the same, kmon adopts the replacement in place, preserving its records, settings and replica placement. This includes replicated layouts. A fresh process checks startup compatibility again.
- Placement changes alone leave a running monitor in place. A confirmed wrong count or broker membership change can trigger deletion and reprovisioning once the cluster is healthy.
- Rechecking the same state keeps the monitor UUID. When a monitor stops or the manager withdraws it after confirming a change, kmon immediately clears that monitor's latency, activity, last-consume, outstanding-age and broker mapping gauges, including those for removed partitions. They stay absent throughout repair.
- A replacement starts with a fresh monitor UUID and empty latency windows. Each new monitor sends an initial batch and warms up for **three seconds** before polling, periodic sampling and quantile refreshes begin. Probes sent during warmup contribute producer results only. Their buffered records are excluded from consume counts and latency windows so the wait does not inflate Kafka latency. Defaults are 100 ms between batches and a 60-second statistics window.

In **mirror mode**, configure `consumerKafkaConfig` and `consumerMonitoringTopic`. Provision and restore the destination externally and arrange for probes to be copied with keys and values intact. On a stale destination ID, kmon renews only the consumer subscription by name. The source ID, producer, monitor UUID and windows stay in place. Supply fresh copies after renewal because the consumer starts at the end.

## Reading fetch metrics

Compare rates over the same interval on `/metrics`.

- `kmon_consume_message_count` counts eligible local records. Foreign UUIDs, malformed timestamps and copies of failed probes add no samples. An observation that arrives before its acknowledgement waits for timely producer success.
- `kmon_consume_message_failure_count` counts each surfaced Kafka fetch error, including repeats. Subscribed clients expose retryable broker errors so even a transient error can raise this counter. Poll cancellation, context deadline expiry and client closure are excluded. A mixed poll can increase both counters. Only eligible records contribute consume latency samples.

Ordinary mode uses physical partition labels. Fetch failures use the partition Kafka reports, including `partition="-1"` for topic-level errors. Mirror mode combines all successes, failures and latency windows under `partition="0"`, so it cannot isolate a stalled source.

On brokers that support topic IDs, kmon sends the ID on every fetch, even when offsets are unchanged. This makes stale IDs visible promptly at the cost of larger requests than incremental fetches. Expect one stale-ID warning per incident on the subscribed topic, even as failures accumulate.

Consecutive error-only polls back off for 200 ms, 400 ms, 800 ms and then one second at most. After an ordinary fetch error, buffered records interrupt the wait so a failed broker doesn't hold up healthy partitions. A stale-ID error keeps the full delay. Shutdown cancels either wait. A poll with records or no errors resets the delay.

## Recognizing a stalled partition

kmon reports latency in integer milliseconds. On a successful `/metrics` scrape, **0 ms is a valid measurement**. If both `p50` and `p99` are missing, kmon exports no current quantile for that latency family and partition. This can happen during warmup, before the first refresh with samples, after window expiry, during repair or after partition removal. Absence alone cannot identify a failed broker.

Every second, kmon checks the acknowledgement, producer-to-broker, broker-to-consumer and end-to-end windows independently for each partition. The first refresh that finds an empty window removes both quantiles. The first refresh with fresh samples restores both, even if a single observation supplies both values. If only consumption stalls, acknowledgements can keep updating while the other three pairs expire.

For example, suppose `statsWindowSeconds` is 5 (default 60) and refreshes fall on whole seconds. A final sample added at second 0 still counts at second 5. Without another sample, the pair disappears at second 6. Sample age starts when kmon adds the sample to the window. The separate five-second producer delivery deadline starts at probe admission. Scrape timing can delay when you see a change. Removing gauges leaves Prometheus history intact.

Reachable partitions can keep sampling during a broker outage, even when kmon starts with a leader unavailable. In that case kmon needs a stable nonzero topic ID, confirmed assignments and at least one usable leader on a live broker. It keeps every physical index active. If partition 1 is offline at startup, partitions 0 and 2 keep their numbers. Partition 1 starts with a zero last-consume timestamp and no latency samples. Restore the broker and watch for fresh probes on partition 1. Recovery preserves the topic ID, monitor UUID, clients and existing windows.

Success and failure counters, including the breakdown by cause, remain cumulative within the process across window expiry and monitor replacement. In ordinary mode, compare their rates or deltas over the same interval on the affected partition and healthy peers.

- On partition 1, `kmon_produce_message_failure_count{partition="1"}` rises while `kmon_produce_message_count{partition="1"}` and `kmon_consume_message_count{partition="1"}` flatten.
- On healthy peers such as partitions 0 and 2, both `kmon_produce_message_count` and `kmon_consume_message_count` keep increasing.
- When partition 1 recovers, its produce and consume counts start increasing again. Its failure count levels off once failures stop. Each expired quantile pair returns on the first refresh with a fresh sample for that family.

Check `kmon_consume_message_failure_count` rates alongside those changes. Keep `kmon_produce_message_failure_count` for alerts covering all produce failures. Each failure also increments exactly one [cause counter](#how-capacity-and-recovery-work). Adding the total to the cause rates would double count failures. A cause that has never occurred on a partition may be absent.

In ordinary mode, `kmon_partition_broker_info{partition="1",broker_id="7"} 1` means broker 7 was the sole replica of partition 1 at the last confirmed full check. The mapping includes offline sole replicas and broker ID zero. Unknown and multi-replica assignments have no mapping. Mirror mode combines all sources under `partition="0"`, so that label has no single broker and cannot isolate a stalled source.

Reassignment, adoption or a change in broker membership can move a partition. Use the mapping at each evaluation time when comparing history. A rolling latency window can span two placements. A change can take until the next successful full metadata check (normally every 60 minutes) plus scrape time to appear. Failed checks can extend the delay. An early identity-only check leaves the mapping unchanged. Check Kafka for the exact cutover.

### Alerting on stalled consumption

Three gauges on `/metrics` stay visible when latency windows expire.

| Gauge | Meaning |
| --- | --- |
| `kmon_partition_active` | 1 for each partition the running monitor expects to sample, including during warmup and outages. |
| `kmon_last_successful_consume_timestamp_seconds` | Latest local poll time of an eligible probe in Unix seconds, or 0 until the first eligible consumption. |
| `kmon_oldest_outstanding_probe_age_seconds` | Seconds since admission of the oldest probe still waiting for its producer callback, or 0 when none is waiting. Refreshed every second from startup, including during warmup. |

All three gauges use only the `partition` label. In mirror mode, progress from any source updates the single timestamp at `partition="0"`, and the age there is the maximum over all source partitions. Warmup records, failed probes and fetch errors never advance the timestamp. A record received before acknowledgement counts only after timely producer success and retains its original poll time.

Use separate Prometheus alerts for stalled partitions and a missing monitor. Alert on failed scrapes separately with `up{job="kmon"} == 0` (adjust the job name to match your scrape configuration).

```yaml
- alert: KmonConsumptionStalled
  expr: |
    (time() - kmon_last_successful_consume_timestamp_seconds > 30)
    and on (job, instance, partition) (kmon_partition_active == 1)
  for: 30s

- alert: KmonMonitorAbsent
  expr: kmon_monitor_present == 0
  for: 1m
```

The initial zero consume timestamp makes the stall condition true immediately. The 30-second hold allows time for warmup and the first successful scrape. After a success, a stall must last about 60 seconds to fire, plus any evaluation delay. Adjust both durations for the sampling and scrape intervals and any expected mirror delay.

Keep the detection rule above unjoined so a broker change cannot restart its 30-second hold. To investigate a stall, use this query to add `broker_id` where available. The active gauge keeps unmapped and mirror stalls in the result. If additional labels identify a target, include them in every `on` clause.

```promql
(
  (time() - kmon_last_successful_consume_timestamp_seconds > 30)
  and on (job, instance, partition) (kmon_partition_active == 1)
)
* on (job, instance, partition) group_left (broker_id)
(
  kmon_partition_broker_info
  or on (job, instance, partition) (kmon_partition_active == 1)
)
```

Stopping or withdrawing a monitor removes all three gauges and its broker mappings. A replacement starts with zero consume timestamps and zero ages. Renewing only the mirror consumer preserves the timestamp and the age.

#### Producer stall or slow consumption

The outstanding age moves **while a producer hang is happening**. Latency windows contain only completed probes, and expirations start after five seconds. The age covers probes that are queued, blocked in the client, submitted, or expired but still holding their [reservation](#how-capacity-and-recovery-work), so it keeps rising past five seconds. A locally rejected probe has no age. The gauge describes the producer side only, in both modes.

This query finds a producer stall. Add `for: 10s` if you use it as an alert.

```promql
kmon_oldest_outstanding_probe_age_seconds > 1
```

This one finds slow or stopped consumption while the producer keeps up.

```promql
(time() - kmon_last_successful_consume_timestamp_seconds > 5)
and on (job, instance, partition) (kmon_oldest_outstanding_probe_age_seconds < 1)
```

The second query also matches during warmup, when the consume timestamp is still zero. Its 5-second limit must exceed several sample periods, so raise it if you raise `sampleFrequencyMs`.

| Outstanding age | Last consume | Likely cause |
| --- | --- | --- |
| Rising | Stale | Producer backlog: the broker, the network or the producer client |
| Near zero | Stale | Consumption, or the mirror's copy mechanism |
| Near zero | Recent | Healthy |

An absent series means no active monitor owns the partition.

#### Process metrics

Three unlabelled process metrics start at zero and are available on `/metrics` even before Kafka responds. Monitor replacement preserves reconciliation history.

- `kmon_monitor_present` is 1 while a monitor is installed, including warmup and stalls. It is 0 before installation, during repair after withdrawal and on stop.
- `increase(kmon_reconciliation_failures_total[5m])` shows failed reconciliation passes over the last five minutes. Each failed pass counts once, regardless of retries within it. A check can fail while the current monitor keeps sampling. When Kafka rejects a topic create, kmon logs the Kafka error code only, so look in the broker's log for details.
- `kmon_last_successful_reconciliation_timestamp_seconds` is the Unix time of the last successful check. Zero means reconciliation has never succeeded. Scheduled checks are normally an hour apart. Successful checks update the timestamp even when nothing changes or a broker is offline.

#### Sampling coverage

Three more unlabelled metrics show whether the kmon host keeps up with `sampleFrequencyMs`. They are available from the first scrape, and both counters continue across monitor replacement.

| Metric | Meaning |
| --- | --- |
| `kmon_sample_period_seconds` | Configured time between batches, 0.1 by default. |
| `kmon_sample_batches_total` | Scheduled batches delivered. |
| `kmon_missed_sample_batches_total` | Batch intervals the local sampler skipped. |

These count **batches, not probes**. A batch is one sampling tick and attempts one probe on every partition. It counts as delivered once each of those probes has been admitted or rejected locally, whatever happens to them later. In ordinary mode, multiply batches by the number of active partitions to get attempted probes. The unscheduled initial batch, warmup, repair and shutdown count as neither delivered nor missed.

The achieved rate in batches per second, to compare with `1 / kmon_sample_period_seconds`:

```promql
rate(kmon_sample_batches_total[5m])
```

The achieved fraction of the requested rate:

```promql
rate(kmon_sample_batches_total[5m]) * kmon_sample_period_seconds
```

The missed fraction, lost to a slow local sampler:

```promql
rate(kmon_missed_sample_batches_total[5m]) * kmon_sample_period_seconds
```

The two fractions add up to about 1 over a stable interval. Warmup, repair and restarts lower the achieved fraction without raising the missed fraction.

**Raise `sampleFrequencyMs` when the missed fraction stays above 0.01.** Probes skipped during local overload never reach the latency windows, so latency looks better than it is.

Missed batches never count as Kafka failures, because no probe was attempted, and kmon does not replay them. A full partition is different: its batch is delivered and the rejected probe counts as a `local_rejection`. A paused kmon process shows up as missed batches. Suspending the whole host may not, because kmon's clock can stop with it.

### Liveness and readiness

Use **only `/healthz` for restarts**. Keep scraping `/metrics` during outages. All three endpoints share the metrics listener and read local state without making Kafka requests.

| GET | Response |
| --- | --- |
| `/healthz` | 200 `ok` while HTTP is serving, even when Kafka is unreachable. |
| `/ready` | 200 `ready` if any partition of the current monitor has fresh eligible consumption, otherwise 503 `not ready`. |
| `/metrics` | Prometheus metrics, including while unready. |
| `/` | 404 |

Readiness starts at 503, stays there through warmup and returns to 503 on withdrawal or replacement until the new monitor consumes an eligible probe. Acknowledgements alone do not count. One fresh partition keeps the service ready even if other partitions stall or a reconciliation check fails. Keep the partition and missing-monitor alerts above. If all progress stops, readiness lapses while monitoring and retries continue. The next eligible poll restores readiness without a restart.

The maximum gap since the latest eligible local poll is the greater of 30 seconds and three sample intervals, plus 30 seconds in mirror mode. Equality is fresh. At the default 100 ms interval the limits are 30 seconds ordinary and 60 seconds mirrored. At a 20-second interval they are 60 and 90 seconds. A delayed mirror copy can count when it arrives, but longer gaps in relay traffic can cause a 503. Renewing just the mirror consumer preserves the original poll time.

### How capacity and recovery work

For `P` physical partitions (`P > 0`), the shared producer buffer holds `B = max(10000, P + 1)` records. Each partition can reserve up to `L = min(64, floor((B - 1) / P))` probes, including queued work, blocked submissions and records awaiting callbacks. The spare slot covers the time between a callback returning a reservation and Kafka freeing its buffer slot.

With three partitions, `B = 10000` and `L = 64`. At 10 ms intervals with no callbacks on partition 1, kmon rejects its 65th probe 640 ms after the first. Further probes for that partition fail immediately while the other partitions continue sampling.

Compare these five-minute rates in failures per second. The first counts probes kmon skips because the partition has no free reservation or queue space. These probes never reach the Kafka client and add no latency samples, so the latency windows can understate a stall.

```promql
sum by (job, instance, partition) (
  rate(kmon_produce_message_failures_by_cause_total{cause="local_rejection"}[5m])
)
```

The second counts failures after admission. An `expiration` can include time spent in the queue, even the entire five seconds. A `callback_error` means the producer reported an error before the deadline. The client can report an error before any broker responds. Neither cause alone proves a broker failed.

```promql
sum by (job, instance, partition) (
  rate(kmon_produce_message_failures_by_cause_total{cause=~"expiration|callback_error"}[5m])
)
```

Each probe has **five seconds from admission** to receive an acknowledgement, including time spent in the queue. A local rejection, producer error or expiry increments the produce failure count once. A submitted probe keeps its reservation until the first callback, even after expiry. A late callback cannot count as a success or add a second failure. As callbacks resume, ordinary sampling ticks reuse the freed slots automatically with the same monitor and UUID. No restart or replay of missed ticks is needed.

Failed probes add no latency samples. kmon ignores late copies while a failed submission is outstanding. After release, it filters copies using the newest 8,192 failed send timestamps per partition (8,192 × P in one mirror history). When the history overflows, kmon retires the oldest timestamp and ignores records at or below that cutoff, even after recovery. This can also suppress a very delayed valid record.

## Testing

Run these commands from the repository root in the same shell. Use the module's Go toolchain for both Go and Make.

```sh
export GOTOOLCHAIN=go1.23.8
go version
golangci-lint version
```

### Everyday tests (no Kafka required)

```sh
# Process startup, serving failures and graceful shutdown
go test -count=1 -run '^(TestProcess|TestServeLifecycle|TestHealthHandlers)$' .
go test -race -count=5 -run '^TestServeLifecycle$' .

# The real binary against secured in-process brokers, about 30 seconds
go test -count=1 -v -run '^TestSecureProcess$' .
go test -race -count=1 -run '^TestSecureProcess$' .

# Reconciliation, readiness and gauge ownership
go test -race -count=20 -run '^(TestReconciliationMetrics|TestMonitoringReadiness|TestBrokerMapping|TestKMonLifecycle|TestQuantileLifecycle|TestFreshnessOwnership)$' ./pkg/kmon

# Configuration validation and client construction
go test -count=1 ./pkg/config ./pkg/clients
go test -count=1 -run '^(TestProducerTopic|TestMissingProducerConfig|TestProducerSeeds|TestMirrorConfig|TestTickerIntervals|TestSecurityFailures|TestExposedPasswordWarning|TestServiceConfigSnapshot|TestProbeClients)$' ./pkg/kmon
go test -race -count=1 -run '^(TestProducerTopic|TestServiceConfigSnapshot)$' ./pkg/kmon

# TLS and SASL on every connection, against in-process brokers
go test -count=1 -v -run '^TestSecureConnections$' ./pkg/kmon
go test -race -count=5 -run '^TestSecureConnections$' ./pkg/kmon

# Write permission granted after startup
go test -race -count=5 -run '^(TestWriteGrantedAfterStart|TestProducerAccess)$' ./pkg/kmon

# TLS and SASL settings: validation, loading, redaction and client options
go test -count=1 -v -run '^(TestSecurityConfig|TestClientSecurity|TestSASLErrorText)$' ./pkg/config ./pkg/clients

# Outstanding probe age and missed sampling intervals
go test -count=1 -run '^(TestOldestProbeAge|TestSampleSchedule)$' ./pkg/kmon
go test -race -count=20 -run '^(TestOldestProbeAge|TestSampleSchedule)$' ./pkg/kmon

# Sustained outage and five-slot recovery regressions (no Kafka required)
go test -count=1 -v -run '^(TestProbeOutage|TestFiveSlotOutage)$' ./pkg/kmon

# Unit tests (no Kafka required)
make unit_tests
```

For acceptance, require empty formatting output and run all three vet modes, tagged lint, the unit target above, race checks and the build. The combined tags check the broker-outage driver without running it or contacting Kafka.

```sh
gofmt -l ./*.go pkg
go vet ./...
go vet -tags integration ./...
go vet -tags integration,brokeroutage ./...
golangci-lint run --build-tags integration
golangci-lint run --build-tags integration,brokeroutage
make unit_tests
go test -race -count=1 ./...
go test -race -count=20 -run '^(TestMonitorCancellation|TestProbeDeadline|TestProbeDeadlineCancellation|TestFetchRecovery|TestTopicIdentity)$' ./pkg/kmon
make build
```

### Sampling throughput

This driver measures how many probes per second the real monitor can sample, using an in-memory client instead of Kafka. The `throughput` build tag keeps it out of every other test command. Build it before and after a change, and keep binaries and logs outside the checkout.

```sh
export GOTOOLCHAIN=go1.23.8 TMPDIR="$(mktemp -d)"

# On the original code
go test -c -tags throughput -o "$TMPDIR/baseline.test" ./pkg/kmon
# On the changed code, with the same TMPDIR
go test -c -tags throughput -o "$TMPDIR/candidate.test" ./pkg/kmon

# All five cases, about one minute
"$TMPDIR/candidate.test" -test.v -test.count=1 -test.run '^TestSamplingThroughput$'
```

Each case prints one `throughput` line. `probes_per_second` counts the probes handed to the client, and `local_rejections` those refused at capacity. `accounting=checked` means that delivered and missed batches were compared with the elapsed time. `accounting=unavailable` means that the build has no batch counters.

Compare binaries on an **idle host, one process at a time**. Alternate them on the saturated case and **keep every result**, including slow ones.

```sh
for i in 1 2 3 4 5; do for b in baseline candidate; do
  out="$("$TMPDIR/$b.test" -test.v -test.count=1 -test.run '^TestSamplingThroughput$/^600x1ms$' 2>&1)"; code=$?
  printf '%s\n' "$out" | sed "s/^/$b exit=$code /"
done; done | tee -a "$TMPDIR/throughput.log"

# Rates from every set so far, and all output of failed runs
grep -E 'throughput |exit=[1-9]' "$TMPDIR/throughput.log"
```

The log keeps the full output of each run, with its binary and exit status on every line. Repeating the loop adds five more pairs to the same log. Start with a new `TMPDIR` when either binary changes. The driver prints the rate before its checks, so a failed run can still show one. **Any nonzero exit invalidates the comparison.** Keep that log, find the cause and start again with a new one.

The median candidate rate must be at least 98% of the median baseline rate, over all pairs in the log. If results from one binary differ by more than 2%, add pairs before deciding. Rates depend on the host, so never compare them across machines.

### Full integration suite

**These tests create and delete real topics.** Use only a ready, exclusively owned three-broker `confluentinc/cp-kafka:7.8.0` cluster with reachable advertised listeners and topic creation and deletion enabled. Never use a shared listener or stop someone else's cluster.

For a dedicated repository Compose deployment, start the cluster and select the default seed `localhost:10000`. Compose advertises `localhost:10000` through `localhost:10002`.

```sh
make start_kafka
unset KMON_TEST_BROKERS
```

For another isolated cluster, set a comma-separated list of advertised `host:port` seeds. Use decimal ports from 1 to 65535 and bracket IPv6 addresses (for example, `[::1]:24000`). An explicitly empty value or malformed entry fails the test. The override affects only tests and requires no source or production configuration changes. A failed connection never falls back to the default.

```sh
# Only for an isolated cluster advertising these ports
export KMON_TEST_BROKERS=localhost:24000,localhost:24001,localhost:24002
```

Verify all three advertised listeners from the test host, an elected controller and successful creation and deletion of a fresh, previously absent scratch topic before testing. Confirm its absence again. For the owned Compose cluster, use the following commands. Use equivalent checks on any other deployment.

```sh
docker compose exec -T kafka1 kafka-broker-api-versions --bootstrap-server kafka1:9092
docker compose exec -T kafka1 kafka-metadata-quorum --bootstrap-server kafka1:9092 describe --status
```

`make all_tests` inherits the broker override and runs formatting, lint, compilation and the full tagged suite. Run it once as an untimed workflow check before measuring.

```sh
make all_tests
```

#### What to verify

The [eight live cases](docs/architecture/kmon/modules/integration-tests.md) run in parallel. Each token below gets a fresh `kmon-it-<token>-<uuid>` name. Seven cases use one name each and independent mirror recovery uses two, for **nine distinct names per full run**.

| Test | Token(s) | Evidence in a passing run |
| --- | --- | --- |
| `TestKMonIntegration` | `service` | Startup, deletion recovery, confirmed four partitions and automatic correction to three with fresh samples. Only this case shortens reconciliation to three seconds. |
| `TestTopicManagerMaybeReconcileTopicNoTopic` | `missing` | Direct creation from absence to three single-replica partitions. |
| `TestTopicManagerMaybeReconcileTopicIncorrectTopic` | `incorrect` | Direct correction from one partition to three with a new ID. |
| `TestMonitorIntegration` | `normal` | Standalone, replication factor three, shared client and four latency families on every partition. |
| `TestMonitorIntegrationMirrored` | `mirror` | Standalone, replication factor three, separate clients sharing one topic and samples only at zero. |
| `TestKMonDeletionRecovery` | `deletion` | Delete only. The manager creates a new three-partition log. |
| `TestKMonSameSizeReplacement` | `replacement` | Externally recreate three partitions and seed partition 0. After adoption a fresh reader verifies the exact acknowledged partition, offset, key and value on the same replacement ID. |
| `TestKMonMirrorDestinationRecovery` | `source`, `destination` | Externally replace only the destination. The source ID, producer and UUID stay fixed. |

The last three cases use default timing. Check the fault time and the first real `UNKNOWN_TOPIC_ID` poll for the original UUID and subscribed name within 15 seconds of fault initiation. **Recovery must finish within 15 seconds of that first poll** (t0), including any remaining fault setup, repair, warmup and both observations. Check the logged IDs, UUIDs, elapsed times and both count vectors. First require positive sample counts for acknowledgement, producer-to-broker, broker-to-consumer and end-to-end latency. Then every count must grow on the same monitor and topic IDs.

For both managed faults, require a different Kafka ID, exactly one new monitor with a fresh UUID and growth in all 12 entries across partitions 0–2. For mirror recovery, the test relay copies probes from source partition 1 to destination partition 2. Check that it resumes beyond the last copied source offset on the new destination ID. In the first recovered vector, each of the three consume latency counts must exceed the total number of copies sent before deletion. All four counts must then grow at index zero only.

#### After every run

Finish this check before starting the next process, including after `make all_tests`. Check exit status and verbose output for all ordinary tests and all eight cases. Reject any skip, filtering, race, panic, hang, timeout, failure or nonzero exit. Cleanup stops the owners before deleting exact names. Match **each of the nine logged names** to its own `cleanup confirmed absence of` line. A missing confirmation invalidates the run.

Check all nine exact names against a fresh read-only listing on the same cluster. Deletion can reach the listing broker slightly later than the broker that confirmed cleanup. Allow **five seconds from the start of the first listing**. If any name still appears, repeat only the listing at 250 ms intervals within that budget. Stop when one successful listing shows all nine absent. Fail if the listing command fails or absence is unconfirmed at the deadline. Keep each listing outside the checkout and timing. Never issue another delete or delete by prefix.

```sh
# Owned Compose cluster only. Use the equivalent listing on other deployments.
docker compose exec -T kafka1 kafka-topics --bootstrap-server kafka1:9092 --list
```

### Full-binary acceptance

Keep the same cluster running throughout. Apply the [after-run checks](#after-every-run) to `make all_tests` and each binary invocation. Record the host, CPU, OS and architecture (reference platform `darwin/arm64`), Go and lint versions, parallelism, broker setup and readiness. Retain verbose output, exit statuses and cleanup results outside the checkout. Exclude cluster startup, compilation, external listings and teardown from timing.

Build once in a private temporary directory outside the checkout. Run the **timed line three times sequentially** as fresh processes with the same binary, flags and environment.

```sh
export TMPDIR="$(mktemp -d)"
go test -c -tags integration -cover -o "$TMPDIR/kmon.test" ./pkg/kmon

/usr/bin/time -p "$TMPDIR/kmon.test" -test.v -test.count=1 -test.parallel=5 -test.timeout=2m
```

Record all three `real` times in order, including setup, ordinary tests, waits and cleanup. Sort a copy and take the middle value. The **median must be at most 25 seconds**. Keep slow and failed attempts. Diagnose misses by phase and repeat the full protocol after corrections. Never filter tests, use short mode, reuse cached results, add case durations or mix builds.

Build the race binary once, then run the **last line twice sequentially** as fresh processes. Finish the first process and its cleanup check before starting the second. Keep race detection enabled and record each result separately from the median.

```sh
go test -c -race -tags integration -o "$TMPDIR/kmon-race.test" ./pkg/kmon
"$TMPDIR/kmon-race.test" -test.v -test.count=1 -test.parallel=5 -test.timeout=2m
```

### Separate restart with one broker offline

Run this exercise alone after a passing `make all_tests` and [all nine absence checks](#after-every-run). Use an exclusively owned three-broker Compose deployment of `confluentinc/cp-kafka:7.8.0`. A seed override grants no authority to stop a broker. Keep the same Compose file and project in both terminals. Verify quorum, all advertised listeners, the scratch create/delete check above and persistent data mounts that survive stop/start. Record each service's container ID, Kafka node ID and advertised address. Use the real service names for your deployment.

**Terminal 1** — Set `KMON_TEST_BROKERS` to all three verified advertised addresses and use a private `TMPDIR` outside the checkout. Build with both tags. Start the last command once the verifier in terminal 2 is ready. Preserve the test exit status and log.

```sh
export GOTOOLCHAIN=go1.23.8
go test -race -count=1 -tags integration -run '^TestRestartObservation$' ./pkg/kmon
go test -c -tags integration,brokeroutage -o "$TMPDIR/restart.test" ./pkg/kmon
set -o pipefail
"$TMPDIR/restart.test" -test.v -test.count=1 -test.run '^TestKMonRestartWithOfflineBroker$' -test.timeout=4m 2>&1 | tee "$TMPDIR/restart.log"
```

The driver has three minutes of work time. It reserves one absent `kmon-it-restart-<uuid>` name. It joins the original service, writes an acknowledged marker on partition 0, then verifies the marker with a fresh reader after a healthy restart. Check the new monitor UUID, unchanged topic ID, settings and sole assignments, and growth in all twelve windows. Both restarts must report zero admin writes.

**Terminal 2** — Watch the live signals. Match partition 1's reported broker ID **and** advertised address to the verified service. Set `BROKER_SERVICE` to that exact service. If either value disagrees, abort without stopping anything. Before stopping it, arm an independent watchdog to start that service even if the terminal dies, plus exit and interrupt cleanup. Cap downtime at **60 seconds**. For example, in a dedicated Bash shell on the owned deployment, run this block only on **STOP BROKER**.

```sh
set -e
: "${BROKER_SERVICE:?verify the reported ID and listener first}"
restore_broker() { docker compose start "$BROKER_SERVICE"; }
trap restore_broker EXIT
trap 'exit 1' INT TERM HUP
nohup sh -c 'sleep 55; docker compose start "$1"' sh "$BROKER_SERVICE" >"$TMPDIR/watchdog.log" 2>&1 </dev/null &
watchdog=$!
docker compose stop "$BROKER_SERVICE"
```

On **RESTORE BROKER**, any failure or lost test output, immediately run the following in terminal 2. Verify that the same container starts. Never remove or recreate it during the exercise.

```sh
restore_broker
docker compose ps "$BROKER_SERVICE"
kill "$watchdog" 2>/dev/null || true
trap - EXIT INT TERM HUP
```

Allow **40 seconds** from the stop signal for operator action and matching named and listed metadata. Only the degraded service omits the stopped seed. Its **15 seconds** start before construction and include retries and the real three-second warmup. Check vectors A, B and C for positive lengths followed by two increases in every family on both peers. The offline partition stays active with zero consumption timestamp, zero window lengths, no latency gauges, no delivery or consume successes and rising produce failures. The **30 seconds** from the restore signal include reaction and broker startup. Require all leaders back, advancing consume timestamps and two positive vectors with growth across all twelve lengths on the same outage monitor UUID and Kafka ID.

Verify that the degraded monitor reports `monitor_present=1 ready=true` within the same 15 seconds while its healthy peers advance. During the outage and again after recovery, compare all three `kmon_partition_broker_info` pairs with independent Kafka metadata, including the sole replica of partition 1.

Save the timestamped vectors, failures, lifecycle and cleanup output. On every exit restore the broker first and verify quorum, all three listeners and the original data directories. After a stop signal, cleanup requires three consecutive seconds of healthy observations within its 30-second check. Check the driver's confirmation of all three brokers, a live controller and the current partition leaders. If the probe topic disappeared, the driver reports the lost log as a failure and still waits for the brokers and controller once both metadata reads confirm absence.

Verify the exact owned name's absence in a fresh listing. A failed join leaves the topic for inspection. Never delete while an owner may still be running. Resolve any cleanup failure before another run.

### Separate single-broker stall

Run this **only on a dedicated Compose deployment you own**, with no other tests running. A seed override grants no permission to pause a broker. Keep logs, assignments, timestamped scrapes and counter deltas under the private `TMPDIR`. Use the same environment in both terminals.

1. Choose a unique `STALL_TOPIC` and unused `METRICS_PORT`. Confirm the exact name is absent using the listing above. Following `test_config.json`, put only `producerKafkaConfig.seedBrokers` (the owned listeners) and `producerMonitoringTopic` (the chosen name) in `$TMPDIR/stall.json`. Leave consumer and timing fields absent. Start one process in the first terminal.

   ```sh
   ./build/kmon -config.path "$TMPDIR/stall.json" -metrics.port "$METRICS_PORT" >"$TMPDIR/stall.log" 2>&1
   ```

2. Record the sole `Starting monitor instance` UUID, Kafka topic ID and actual assignments. Poll with a deadline until two snapshots show rising produce and consume successes on all three partitions. Repeat the scrape during the pause and after restoration.

   ```sh
   docker compose exec -T kafka1 kafka-topics --bootstrap-server kafka1:9092 --describe --topic "$STALL_TOPIC"
   curl --fail --silent --show-error --max-time 2 "http://localhost:$METRICS_PORT/metrics"
   ```

3. Map one partition's sole replica to its Compose service (`BROKER_SERVICE`) using the broker ID. **Before pausing**, install an exit and interruption trap and an independent deadline watchdog to run `docker compose unpause "$BROKER_SERVICE"` even on failure. Cap the pause at **25 seconds**. Run `docker compose pause "$BROKER_SERVICE"` and hold it for **at least 12 seconds**, scraping every second. Require rising produce failures on that partition once the five-second delivery deadline has elapsed, and two observations of continued produce and consume progress on each healthy peer during the pause.

   On the stalled partition, `kmon_oldest_outstanding_probe_age_seconds` must exceed **1 within 3 seconds and 10 within 12 seconds** of its last acknowledged probe. Both peers must stay below 1. After 12 seconds, unpause immediately on proof. On failure, unpause at once. Verify restoration.
4. After restoration, the stalled partition's age must drop below 1 within two refreshes of its held callbacks returning. Within **30 seconds** of restoration, require rising produce and consume successes on all three partitions, the same Kafka ID and no monitor stop or additional start. Save the evidence. Send SIGINT to the owned process, verify a clean exit, then delete only its exact topic. Repeat the listing and both readiness checks above to confirm absence and cluster health.

   ```sh
   docker compose exec -T kafka1 kafka-topics --bootstrap-server kafka1:9092 --delete --topic "$STALL_TOPIC"
   ```

Repeat the stall with a fresh name and port and only `"statsWindowSeconds": 5` added to the configuration. Start with all four p50/p99 pairs visible per partition. Within the same pause cap, verify that the stalled partition's pairs disappear after expiry while the peers' pairs remain visible. Require all pairs to return within the recovery budget. Keep the watchdog and cleanup checks for both runs.

After all checks, stop only the dedicated repository Compose cluster started with `make start_kafka` for this run.

```sh
make stop_kafka
```

### Separate secured broker

This exercise checks the [Kafka permissions](#kafka-permissions) and rejected settings against a real broker that enforces them. It uses its own deployment, [docker-compose.secure.yml](docker-compose.secure.yml), which can run next to the other Compose cluster. Only the TLS and SASL listener is published, on `127.0.0.1:19093`. Setup commands run inside the container.

Run every block in order, from the repository root, in **one Bash or Zsh shell**. You need Docker, OpenSSL and curl. **If a step fails**, run `stop_kmon` if kmon is still running, keep the logs and go to step 7.

**Prepare the files.** This creates a private directory outside the checkout with two certificate authorities, a broker certificate for `localhost` and random passwords. The broker mounts only the `broker` subdirectory. Its files are readable inside the container, but the private parent directory protects them on the host.

If the block prints `FAILED`, it has created no keys or passwords. Set `TMPDIR` to an existing directory outside the checkout and run the block again before you continue.

```sh
export GOTOOLCHAIN=go1.23.8
go build -o build/kmon .
CHECKOUT="$(pwd -P)"
unset KMON_SECURE_DIR
if SECURE_DIR="$(mktemp -d)" && [ -n "$SECURE_DIR" ] && SECURE_DIR="$(cd "$SECURE_DIR" && pwd -P)"; then
  case "$SECURE_DIR/" in
    "$CHECKOUT"/*) rmdir "$SECURE_DIR" ;;
    *) export KMON_SECURE_DIR="$SECURE_DIR" ;;
  esac
fi
(
  if [ -z "$KMON_SECURE_DIR" ]; then echo "FAILED: no private directory outside the checkout, check TMPDIR"; exit 1; fi
  set -e
  umask 077
  cd "$KMON_SECURE_DIR"
  for name in ca unrelated-ca; do
    openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj "/CN=kmon $name" -keyout "$name.key" -out "$name.pem"
  done
  openssl req -newkey rsa:2048 -nodes -subj /CN=localhost -keyout broker.key -out broker.csr
  echo 'subjectAltName=DNS:localhost' >broker.ext
  openssl x509 -req -days 2 -in broker.csr -CA ca.pem -CAkey ca.key -set_serial 1 -extfile broker.ext -out broker.crt
  mkdir broker
  cat broker.key broker.crt >broker/broker.pem
  chmod 755 broker
  chmod 644 broker/broker.pem
  for name in producer consumer wrong; do openssl rand -hex 24 >"$name.password"; done
)
```

**Start the broker.** The second line must fail and name `KMON_SECURE_DIR`.

```sh
docker compose -f docker-compose.secure.yml config --quiet && echo "configuration is valid"
env -u KMON_SECURE_DIR docker compose -f docker-compose.secure.yml config --quiet
docker compose -f docker-compose.secure.yml up --detach --wait
```

**Create the users and permissions.** Passwords go through standard input, so they never appear in a process list.

```sh
SUFFIX="$(openssl rand -hex 4)"
TOPIC="kmon-secure-$SUFFIX"
PRODUCER="producer-$SUFFIX"
CONSUMER="consumer-$SUFFIX"

broker() {
  docker compose -f docker-compose.secure.yml exec -T kafka-secure "$1" --bootstrap-server 127.0.0.1:9092 "${@:2}"
}
add_user() { # username, password file
  printf 'SCRAM-SHA-512=password=%s\n' "$(cat "$KMON_SECURE_DIR/$2")" |
    broker kafka-configs --alter --entity-type users --entity-name "$1" --add-config-file /dev/stdin
}

add_user "$PRODUCER" producer.password
add_user "$CONSUMER" consumer.password
broker kafka-acls --add --allow-principal "User:$PRODUCER" --topic "$TOPIC" \
  --operation Describe --operation DescribeConfigs --operation Create \
  --operation Delete --operation Write --operation Read </dev/null
broker kafka-acls --add --allow-principal "User:$CONSUMER" --topic "$TOPIC" \
  --operation Describe --operation Read </dev/null
broker kafka-acls --list </dev/null
```

**Write the configurations and helpers.** Choose another `METRICS_PORT` if 12112 is in use.

```sh
METRICS_PORT=12112

kafka_object() { # username, password file, CA file
  cat <<EOF
{
    "seedBrokers": ["localhost:19093"],
    "tls": { "ca": { "file": "$KMON_SECURE_DIR/$3" } },
    "sasl": {
      "mechanism": "SCRAM-SHA-512",
      "username": "$1",
      "password": { "file": "$KMON_SECURE_DIR/$2" }
    }
  }
EOF
}
ordinary_config() { # password file, CA file
  cat <<EOF
{
  "producerKafkaConfig": $(kafka_object "$PRODUCER" "$1" "$2"),
  "producerMonitoringTopic": "$TOPIC"
}
EOF
}
ordinary_config producer.password ca.pem >"$KMON_SECURE_DIR/valid.json"
ordinary_config wrong.password ca.pem >"$KMON_SECURE_DIR/wrong-password.json"
ordinary_config producer.password unrelated-ca.pem >"$KMON_SECURE_DIR/unrelated-ca.json"
cat >"$KMON_SECURE_DIR/mirror.json" <<EOF
{
  "producerKafkaConfig": $(kafka_object "$PRODUCER" producer.password ca.pem),
  "producerMonitoringTopic": "$TOPIC",
  "consumerKafkaConfig": $(kafka_object "$CONSUMER" consumer.password ca.pem),
  "consumerMonitoringTopic": "$TOPIC"
}
EOF

start_kmon() { # configuration name, log name
  KMON_LOG="$KMON_SECURE_DIR/$2.log"
  ./build/kmon -debug -config.path "$KMON_SECURE_DIR/$1.json" -metrics.port "$METRICS_PORT" >"$KMON_LOG" 2>&1 &
  KMON_PID=$!
}
stop_kmon() {
  kill "$KMON_PID"
  wait "$KMON_PID"
  echo "kmon exit status $?"
}
http_status() { # path
  curl --silent --output /dev/null --max-time 2 --write-out '%{http_code}' "http://localhost:$METRICS_PORT/$1"
}
await_ready() {
  WAIT_START=$SECONDS
  until [ "$(http_status ready)" = 200 ]; do
    if [ $((SECONDS - WAIT_START)) -ge 15 ]; then echo "FAILED: not ready after 15 seconds"; return 1; fi
    sleep 0.2
  done
  echo "ready after about $((SECONDS - WAIT_START)) seconds"
}
await_failures() { # expected cause
  curl --silent --fail --output /dev/null --retry 10 --retry-connrefused --retry-delay 1 "http://localhost:$METRICS_PORT/healthz"
  WAIT_START=$SECONDS
  while :; do
    PASSES="$(grep 'failed to reconcile topic' "$KMON_LOG" | grep -c "$1")"
    STATUS="$(http_status healthz) $(http_status ready)"
    if [ "$STATUS" != "200 503" ]; then echo "FAILED: healthz and ready returned $STATUS"; return 1; fi
    if [ "$PASSES" -ge 2 ]; then break; fi
    if [ $((SECONDS - WAIT_START)) -ge 120 ]; then echo "FAILED: only $PASSES failed passes"; return 1; fi
    sleep 0.2
  done
  echo "$PASSES failed passes with: $1"
  curl --silent "http://localhost:$METRICS_PORT/metrics" | grep -E '^kmon_(monitor_present|reconciliation_failures_total) '
}
topic_state() { # identity, layout, settings and end offsets
  broker kafka-topics --describe --topic "$TOPIC" </dev/null
  broker kafka-get-offsets --topic "$TOPIC" </dev/null
}
topic_id() {
  broker kafka-topics --describe --topic "$TOPIC" </dev/null | sed -n 's/.*TopicId: \([^[:space:]]*\).*/\1/p'
}
```

**1. Start on the absent topic.** The listing must be empty. kmon creates the topic and becomes ready within 15 seconds.

```sh
broker kafka-topics --list </dev/null
start_kmon valid 1-create
await_ready
CREATED_ID="$(topic_id)"
topic_state
stop_kmon
```

**2. Restart.** kmon must reuse the same topic ID.

```sh
start_kmon valid 2-restart
await_ready
if [ "$(topic_id)" = "$CREATED_ID" ]; then echo "same topic ID"; else echo "FAILED: topic ID changed"; fi
stop_kmon
```

**3. Correct an incompatible topic.** Recreate the topic with two partitions while kmon is stopped. kmon must replace it with one partition under a new ID. This is the only step in which kmon deletes a topic.

```sh
broker kafka-topics --delete --topic "$TOPIC" </dev/null
broker kafka-topics --create --topic "$TOPIC" --partitions 2 --replication-factor 1 </dev/null
WRONG_ID="$(topic_id)"
topic_state
start_kmon valid 3-correct
await_ready
if [ "$(topic_id)" != "$WRONG_ID" ]; then echo "new topic ID"; else echo "FAILED: topic was not replaced"; fi
topic_state
stop_kmon
```

**4. Mirror mode.** The consumer side logs in as the other user, which has only Describe and Read. Both sides use the same topic, so no relay is needed.

```sh
start_kmon mirror 4-mirror
await_ready
stop_kmon
```

**5. Rejected settings.** Each run must report two failed passes, with `/healthz` at 200 and `/ready` at 503 throughout. The topic must not change.

```sh
topic_state >"$KMON_SECURE_DIR/before.txt"
start_kmon wrong-password 5-wrong-password
await_failures SASL_AUTHENTICATION_FAILED
stop_kmon
start_kmon unrelated-ca 5-unrelated-ca
await_failures 'certificate signed by unknown authority'
stop_kmon
topic_state >"$KMON_SECURE_DIR/after.txt"
if cmp "$KMON_SECURE_DIR/before.txt" "$KMON_SECURE_DIR/after.txt"; then echo "topic unchanged"; else echo "FAILED: topic changed"; fi
```

**6. Search all output.** No username, password or line of key text may appear in any of the six logs. The first search proves that the patterns work, so it must find matches.

```sh
(
  cd "${KMON_SECURE_DIR:?}" || exit 1
  { echo "$PRODUCER"; echo "$CONSUMER"; cat ./*.password; grep -hv -e '-----' ./*.key; } >secrets.txt
  if grep -qF -f secrets.txt valid.json; then echo "patterns work"; else echo "FAILED: patterns match nothing"; fi
  wc -l ./*.log
  if grep -F -f secrets.txt ./*.log; then echo "FAILED: secret found"; else echo "no secret found"; fi
)
```

**7. Clean up.** Copy any logs you want to keep first. Delete the exact topic and check that the listing is empty. Then remove only this deployment and its files.

```sh
broker kafka-topics --delete --topic "$TOPIC" </dev/null
broker kafka-topics --list </dev/null
docker compose -f docker-compose.secure.yml down --volumes
rm -rf "$KMON_SECURE_DIR"
```
