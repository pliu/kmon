# Service and topic lifecycle

## Responsibility

The service reads configuration, serves Prometheus metrics and runs the topic manager. `KMon` ties a monitor lifetime to the topic's current partition set. These boundaries already exist. Keep all outage state inside the monitor.

## Interface

| Entry point | Existing contract |
| --- | --- |
| `main.go` | `-config.path` defaults to `config.yaml`, `-metrics.port` to 2112 and `-debug` to false. Uses `phuslu/log` and the default Prometheus registry at `/metrics`. |
| `config.GetKMonConfigFromBytes` | Unmarshals JSON, despite the default file suffix. Struct validation tags are not enforced. Kafka configurations supply `seedBrokers`. |
| `NewKMonFromConfig(cfg, ctx)` | Creates the topic manager or returns its error. `Start()` installs callbacks and runs the manager with the root context. |
| `NewTopicManagerFromConfig(cfg)` | Creates a producer-cluster client and a `kadm` admin client. `Start(ctx)` owns the admin client and closes it on exit. |
| `changeDetectedCallback()` | Cancels the current monitor's child context, if present. |
| `doneReconcilingCallback(numPartitions)` | Constructs a new monitor via `NewMonitorFromConfig`, stores its cancellation function and starts it in a goroutine. Construction errors are fatal here. |

`producerKafkaConfig` and `producerMonitoringTopic` identify the managed cluster and topic. Optional `consumerKafkaConfig` selects mirror mode with `consumerMonitoringTopic`. The getters use defaults of 100 ms for `sampleFrequencyMs`, 60 seconds for `statsWindowSeconds` and 60 minutes for `topicReconciliationFrequencyMin` when the fields are zero.

## Interactions

1. Startup runs `maybeReconcileTopic` immediately. Each attempt has a one-minute context. An error leads to the existing five-second retry sleep. After success, the manager waits on its reconciliation ticker or shutdown.
2. The manager compares the topic partition count with the number of unique broker IDs and compares that set with the previous one. `getAllBrokers` unions `ListBrokers` with replica IDs from topic metadata. The first set comparison against nil is unequal.
3. A mismatch or unfinished reconciliation cancels the monitor. The manager deletes the configured producer topic, waits for absence, recreates it and waits for visibility. It requests one single-replica partition per broker, `LogAppendTime`, `min.insync.replicas=1` and 30-minute retention. Set iteration gives no stable broker-to-partition mapping. The manager does not provision the mirror destination.
4. On success the new monitor receives the fixed count and a fresh UUID. A root cancellation from interrupt or SIGTERM propagates to the monitor. The HTTP server has a separate five-second shutdown context.

## Behavior

The failure in scope occurs **between reconciliations**. A producer error, saturated partition or delivery deadline must never invoke the reconciliation callbacks, cancel healthy siblings, recreate the topic or rotate the UUID. If the broker set and partition count remain stable, recovery uses the same workers and clients.

Keep the existing cancellation-only handoff. The service currently does not wait for a previous monitor before proceeding. Each monitor must therefore own its state and make callbacks harmless after shutdown. Prometheus vectors remain process-wide. The cancellation guarantee in this design concerns `Monitor.Start` and its own work. It does not alter the topic manager's retry sleep or process shutdown sequencing.

The destructive startup policy can still prevent startup during a broker outage. A live test must use disposable topics and start monitoring before interrupting a broker. No change to broker discovery, startup policy or reconciliation is part of this work.
