# IoT telemetry scenario

The IoT scenario models small keyed telemetry messages entering Pulsar through interchangeable edge
gateways and fanning out to independent applications:

- 300,000 possible device IDs, 100 gateway clients and 30 persistent topics;
- one stable binary device ID key and a monotonic per-device counter in each 64-byte message;
- a 20-second warmup followed by 1,000 measured messages/second for 120 seconds;
- 20 applications, each using its own Key_Shared subscription across 100 isolated client instances;
- shared PIP-234 client resources within the gateways' process and within each application's; and
- broker-side producer deduplication with stable, unique producer names and explicit producer sequence IDs.

Producer names identify the gateway and topic. Consumer names identify the application and pod slot. These
identities are deterministic and are reused after a simulated pod restart, so deduplication and consumer
diagnostics continue to refer to the same logical endpoint.

Only one send per device is in flight. A later message may use another gateway, but it is submitted only
after the preceding send has been acknowledged. This prevents the load generator from manufacturing
cross-connection ordering failures.

Each application owns one sequence tracker shared by its simulated pods. The ordered path uses a bounded
array indexed by device ID. Sparse pending sets are created only when a gap is observed. Duplicate delivery
is counted and accepted, except with `applications.acknowledgmentBatch` or `gateways.producer.transactions`; a
first delivery above the expected device sequence is an ordering violation.
The gateways' and the applications' state arrays are persisted at the end, so the launcher also detects missing tail
messages that never expose a gap. The tracker remains alive while clients are restarted, which validates
application-visible order across Key_Shared hash-range reassignment.

## Scenarios

- [`iot-telemetry-base.yaml`](../iot-telemetry-base.yaml) has the defaults that the others extend, with one gateway
  and one application with one pod, and the medium-memory configuration.
- [`iot-telemetry.yaml`](../iot-telemetry.yaml) is the full topology without churn.
- [`iot-telemetry-restarts.yaml`](../iot-telemetry-restarts.yaml) restarts 10% of each application's
  pods every 30 seconds.
- [`iot-telemetry-key-shared-replay.yaml`](../iot-telemetry-key-shared-replay.yaml) stalls and restarts Key_Shared
  consumers so that the subscriptions' replay queues hold thousands of entries: 30,000 msg/s with string keys to five
  applications of 20 pods on four topics, each application pausing three pods for five seconds every 15 seconds and
  restarting one every 20 seconds. The report's Backlog and rates section shows the replay queues over time.
- [`iot-telemetry-key-shared-stuck-consumer.yaml`](../iot-telemetry-key-shared-stuck-consumer.yaml) pauses one of
  each application's five pods for 45 seconds every minute, so that the replay queues reach their look-ahead limit
  and dispatch stops until the pod resumes: what the broker spends while dispatch is stuck.
- [`iot-telemetry-failover-processors.yaml`](../iot-telemetry-failover-processors.yaml) runs eight stream
  processors with hot standbys: each application is a Failover subscription of three pods on four topics of 12
  partitions, so each partition has one active consumer, and every 20 seconds each application restarts one pod, whose
  partitions fail over to a standby: the fail-overs' delivery gap and redelivery, with each device's order checked.
- [`iot-telemetry-partitioned.yaml`](../iot-telemetry-partitioned.yaml) runs fleet telemetry on partitioned
  topics: 50 gateways publish 5,000 batched 256-byte messages per second to three topics of 16 partitions, and 10
  applications of 20 pods read them on Key_Shared subscriptions. Each pod subscribes to the three partitioned topics,
  so its consumer is a multi-topics consumer of 48 partitions that each receive a few messages per second: the
  clients' cost per message, and the latency, at the moderate rate that most deployments of partitioned topics run.
- [`iot-telemetry-partitioned-max-rate.yaml`](../iot-telemetry-partitioned-max-rate.yaml) measures the capacity of
  consumers of a partitioned topic: the high-rate scenario's 500 gateways publish six million batched messages to one
  topic of 16 partitions without a rate limit, and two applications of two pods read it, each pod a multi-topics
  consumer of the 16 partitions. A change that serializes a consumer's partitions on fewer threads shows here first.
- [`iot-scalable-telemetry.yaml`](../iot-scalable-telemetry.yaml),
  [`iot-scalable-telemetry-max-rate.yaml`](../iot-scalable-telemetry-max-rate.yaml) and
  [`iot-scalable-telemetry-stream-max-rate.yaml`](../iot-scalable-telemetry-stream-max-rate.yaml) run the two
  partitioned scenarios' telemetry on scalable topics with the V5 client: at the moderate rate with queue consumers,
  and without a rate limit with queue and with stream consumers. Each has a control with `-control` in its name on
  partitioned topics with the v4 client. See [Scalable topics](#scalable-topics).
- [`iot-device-shadow.yaml`](../iot-device-shadow.yaml) keeps device shadows on compacted topics: the broker compacts
  the four topics every 4 MB of updates, and two applications of three pods read them compacted from the start with
  `applications.mode: compactedReaders`, restarting one pod each every 30 seconds, which rebuilds its state from the
  compacted topics: the compaction, the restarted pods' start-up time, and each device's latest state at every pod.
- [`iot-alarm-retries.yaml`](../iot-alarm-retries.yaml) processes alarms with retries and a dead letter topic: four
  applications with Shared subscriptions fail the first two attempts of 5 % of the alarms and retry them through
  their retry topic after 2 seconds, and the 0.1 % that fail every attempt go to their dead letter topic: the retry
  topics' delayed deliveries and the dead letter topics, with each alarm processed or dead-lettered once.
- [`iot-scheduled-commands.yaml`](../iot-scheduled-commands.yaml) schedules device commands for maintenance windows
  with delayed delivery: each of the 5,000 commands per second is delivered 1 to 5 minutes later, so each of the four
  Shared subscriptions' delayed delivery trackers holds up to about 1.5 million messages: their cost and how late
  the commands arrive.
- [`iot-ota-firmware.yaml`](../iot-ota-firmware.yaml) distributes firmware images of 1 MiB in 128 KiB chunks: the
  chunks of four producers' images interleave in each topic, and three Key_Shared applications with two pods put the
  images together, restarting a pod every 30 seconds mid-transfer: chunked messages' throughput, latency and
  redelivery, with each image whole, once and in order for its model.
- [`iot-fleet-onboarding.yaml`](../iot-fleet-onboarding.yaml) brings 2,000 sites' topics online during the
  measurement: the gateways' first messages create them, and three applications subscribed by a pattern discover them
  as they appear: topic creation and discovery under load, with every message delivered once and in order.
- [`iot-disconnected-sites.yaml`](../iot-disconnected-sites.yaml) takes four sites offline for two of every three
  minutes on a namespace with a 60 s message TTL and a 20 MB backlog quota that evicts the oldest messages: the
  expiry's and the eviction's cost, with each device's latest state checked at every site, as `applications.mode:
  latestState` does.
- [`iot-telemetry-small.yaml`](../iot-telemetry-small.yaml) keeps the 20-way fanout,
  30 topics and 1,000 msg/s rate, but uses 10 gateways and 10 pods per application, with the low-memory
  configuration.
- [`iot-telemetry-small-restarts.yaml`](../iot-telemetry-small-restarts.yaml) adds restart churn to that smaller
  topology.
- [`iot-telemetry-high-rate.yaml`](../iot-telemetry-high-rate.yaml) sends five million messages at 30,000 messages
  per second through 500 preconnected producers to one topic, with at most 10,000 in flight. Five applications each
  consume with ten pods on one Key_Shared subscription. The rate is one that every application keeps up with on a
  workstation whose CPU runs at a fixed base frequency: without a rate limit, the gateways publish faster than the
  applications receive, and an application that falls behind can stall for tens of seconds. It uses the high-memory
  configuration.
- [`iot-telemetry-catch-up.yaml`](../iot-telemetry-catch-up.yaml) measures how quickly consumers that join a live
  stream catch up. The gateways publish at the high-rate scenario's 30,000 messages per second for 180 s, and 4 of
  the 5 applications join after the measurement starts, 3 of them 2 s apart, at 20, 22 and 24 s, and the last one at
  60 s. Each late application has its subscription from the start, so its backlog builds up until it joins, and it
  then reads the backlog while the gateways keep publishing. The report's Catch-up section shows each application's
  backlog when it joined and how long it took to catch up. An application that is still behind when the gateways
  finish can catch up only with their last messages, since no newer message comes; the report then shows when it received its last message.
  - **The broker's entry cache:** a subscription without consumers isn't an active cursor, so nothing keeps the
    entries for a late application before it joins. Once the 3 that join 2 s apart are reading, the entries that the
    first of them reads from storage are expected to be read by the others behind it, so they stay in the cache for
    its time to live, `managedLedgerCacheEvictionTimeThresholdMillis` (1 s), extended up to
    `managedLedgerCacheEvictionExtendTTLOfEntriesWithRemainingExpectedReadsMaxTimes` (5) times, about 6 s, which the
    2 s spacing is within. The others then read them from the cache. The last application is too far behind for that,
    and reads its backlog from storage.
  - **Where reads come from:** the managed ledger's cache hit and miss rates (`pulsar_ml_cache_hits_rate`,
    `pulsar_ml_cache_misses_rate`) in the metrics show which reads the cache served.
- [`iot-telemetry-offload.yaml`](../iot-telemetry-offload.yaml) measures catch-up reads from tiered storage. The
  gateways publish 100,000 unbatched 1 KiB messages at 10,000 messages per second to one topic, whose ledgers roll
  over at 25,000 entries and which the brokers offload to an S3-compatible SeaweedFS as soon as they do, deleting them
  from BookKeeper at once. Six applications with one pod each join 30 s after the measurement starts, once the
  gateways have finished; before they do, the launcher moves their subscriptions' positions 10,240 messages apart and
  unloads the topic. The brokers reach the storage with 10 ms of delay each way. See
  [Offloading](../../docs/offloading.md).
- [`iot-telemetry-offload-random-seeks.yaml`](../iot-telemetry-offload-random-seeks.yaml) measures random reads of
  offloaded ledgers by time: after 110,000 unbatched 1 KiB messages 1 ms apart, which one application receives and
  the namespace retains, the launcher seeks a subscription of its own 500 times to random publish times and reads the
  message at each. See [Random seeks](../../docs/offloading.md#random-seeks).
- [`iot-telemetry-offload-seek.yaml`](../iot-telemetry-offload-seek.yaml) measures seeks by timestamp in offloaded
  ledgers: 110,000 unbatched 1 KiB messages 1 ms apart, and six late applications whose subscriptions the launcher
  resets to publish times spread over the offloaded ledgers before they read their backlogs. The storage logs every
  request, so that the report counts the reads of the searches. See [Offloading](../../docs/offloading.md).
- [`iot-telemetry-max-rate.yaml`](../iot-telemetry-max-rate.yaml) runs the high-rate scenario's 500 gateways at the
  maximum rate: `rate: 0` removes the rate limit, so the gateways publish four million unbatched 128-byte messages
  as fast as the cluster takes them, with at most 100,000 in flight. One application consumes them with twenty pods
  on its Key_Shared subscription, so one topic's dispatcher and managed ledger carry all of the traffic, and the run
  measures the most telemetry that one application takes in. Ledgers keep a single copy, with an ensemble, write
  and ack quorum of 1, so each entry is written once, and the three bookies share the ledgers, which balances the
  write load between them; the results aren't capacity guidance for a durable deployment. It is the launcher's
  counterpart of the legacy runner's `key-shared-500x20` scenario.

Each scenario runs with a memory configuration from the scenarios' `configs` directory, which sets the cluster and
the memory of every container: the low-memory one needs about 3 GB of memory available to Docker and isn't meant for
profiling, the medium-memory one, the default, about 11 GB, and the high-memory one about 14 GB. See
[Memory configurations](../README.md#memory-configurations).

Build the mountable workload distribution without running a cluster:

```bash
./gradlew :tests:performance:tools:installDist
```

The mount root is `tests/performance/tools/build/install/pulsar-performance-tools`. Run the scenario
through the standalone Testcontainers launcher with:

```bash
./gradlew :tests:performance:launcher:run \
  --args='--scenario tests/performance/scenarios/iot-telemetry.yaml'
```

The Gradle task builds the server test image and the workload distribution before launching. The launcher
resolves YAML inheritance and `PULSAR_PERFORMANCE_` environment overrides, writes `resolved-config.yaml`
to the run directory, and mounts that resolved file and the application distribution into each container.
The `iot-produce` and `iot-consume` commands accept `--config-path` when a different subtree is desired.
Without warmup, late applications, `behaviors.podRestarts.startSeconds`, `behaviors.podCrash`, `behaviors.brokerRestarts`,
`behaviors.podStall`, `topics.scalable.splits`, `applications.drainCheckSeconds` and
`applications.acknowledgmentBatch`, direct tool invocations need only `--config`
and `--output`. `iot-consume` runs every application, each writing into a directory named after its subscription in
`--output`. With any of them, pass the same fresh `--run-id` to the `iot-produce` and the `iot-consume`
process. With the last two, `iot-consume` also waits at its end for the launcher's answer to the
check of the backlog, so run such a scenario with the launcher. The launcher also makes the splits: without it, a
scenario with `topics.scalable.splits` runs without any. It generates
this correlation ID automatically and saves it in `run-id.txt`. Barrier markers include the ID so markers left
by an earlier run cannot release a new run's barrier.

`--coordination-directory` is optional and defaults to `<output>/coordination`. If the gateways' and the applications'
outputs are in different directories, pass a common shared coordination directory explicitly. For example, generate
`RUN_ID=$(uuidgen)` once and use `--run-id "$RUN_ID" --coordination-directory /tmp/iot-coordination` for every tool
process in that run. Reusing the directory is fine; use a new run ID for each invocation of the workload.

Set `gateways.producer.batchingEnabled` in the workload section to compare batched and unbatched keyed messages without
changing the tool implementation. With Key_Shared subscriptions, batched runs use `BatcherBuilder.KEY_BASED`, which
keeps each batch to one key as Key_Shared delivery requires; with Shared and Failover subscriptions, they use the
default batcher, which batches messages of any device together. A gateway has a producer for each topic, and the
gateways send each message through a random gateway, so a producer receives a message every `gateways.count *
topics.count / rate` seconds on average. A batch has more than one message only when that is shorter than the
producer's batching delay, `gateways.producer.batchingMaxPublishDelayMillis`, which is the client's default, 1 ms, when
the scenario doesn't set it.

Warmup messages exercise the same producer, client, connection, topic and consumer paths as measured messages. They
remain in the monotonic device sequences and end-to-end delivery checks, but are excluded from throughput. For a
rate-limited workload, set `warmup.seconds`; for an unrestricted workload, set `warmup.messages`. Do not set both. The
value applies to each of `warmup.rounds`. Every round drains its asynchronous sends and waits until every backend
application has uniquely received the cumulative warmup count before `warmup.roundDelaySeconds` begins. The delay after
the final round gives background JIT compilation and other startup work time to settle before the gateways record the
measurement boundary. This is a stabilization control, not a guarantee that the JVM has completed compilation.
With `behaviors.scheduledDelivery`, the warmup messages have no delivery time, so the measured messages are the first to
run the code for it.
`gateways-summary.json` records the warmup and measurement counts and the epoch-millisecond boundaries of the
measurement. Each `application-summary.json` records the first and last measured-message receipt as metadata. The
launcher uses the gateways' measurement start and the latest last receipt across all backend applications as the JFR
measurement interval.

The cluster, [`configs/cluster-base.yaml`](../configs/cluster-base.yaml), which every memory configuration extends,
also keeps incidental storage maintenance outside normal measurement windows. Its managed-ledger
entry, size and time limits allow the topic and cursor ledgers to remain open throughout ordinary runs. BookKeeper
ledger garbage collection waits for one day, entry-log compaction is disabled, and the journal size limit is raised.
The test containers are ephemeral, so delayed reclamation cannot accumulate between runs. These settings isolate
the broker messaging path; they are benchmark controls rather than production sizing recommendations. Use a
separate scenario with normal or deliberately short limits when measuring rollover, recovery, deletion, compaction,
or long-running storage behavior. BookKeeper entry-log flushing and disk-space checks remain enabled.

Set `rate: 0` together with a positive `measurement.messages` to remove producer pacing. Set
`gateways.producer.precreate: true` to open every gateway/topic producer before throughput timing begins.

With `precreate: true`, the gateways create their producers in a random order, up to
`gateways.producer.precreateConcurrency` (32) at a time, as independent gateways connect. Each gateway's client opens a
connection for its lookup and then one to the topic's broker, and a broker assigns the connections that it accepts to
its I/O threads in turn: in this test topology, where the service URL and the topics' owner are the same broker,
gateways that connected one at a time put every data connection on every other I/O thread, so half of the broker's
I/O threads served the traffic. Concurrent connections spread the data connections over the I/O threads on average,
not evenly. Runs made before this setting existed created the producers one at a time in the order of the gateways;
`precreateConcurrency: 1` reproduces that, and a scenario without the setting gets 32. With `precreate: false`, the
gateways create each producer when they first send to its topic, one at a time in each sending thread, so with the
default of one thread the pattern remains.

The gateways' summary, `gateways-summary.json`, reports `messagesPerSecond` only for the post-warmup measurement phase
and retains `wholeRunMessagesPerSecond` as startup and warmup context.

## Settings

The workload's settings are under `workloads.iotTelemetry`. [`iot-telemetry-base.yaml`](../iot-telemetry-base.yaml)
has the defaults, with one gateway and one application with one pod, [`iot-telemetry.yaml`](../iot-telemetry.yaml)
sets the full topology's counts, and the memory configuration, here the default medium-memory one, sets the
containers' `env`:

```yaml
workloads:
  iotTelemetry:
    warmup:                    # traffic before the measurement, see above
      seconds: 20
      messages: 0
      rounds: 1
      roundDelaySeconds: 0
    measurement:               # seconds at the rate, unless messages sets the measured messages
      seconds: 120
      messages: 0
    timeoutSeconds: 240        # the longest the workload may run, at least the warmup and the measurement
    rate: 1000                 # messages per second; 0 sends as fast as possible
    payload:
      size: 64                 # bytes, the device's ID, sequence and send time included
    devices:
      count: 300000
      keyType: bytes           # not set in the base file: bytes, the device's ID as 8 bytes, or string, device-<ID>
    gateways:
      count: 100
      # clientCount: 4         # the Pulsar clients that the gateways share, each with threads of its own
      producer:                # the gateways' Pulsar clients and producers
        ioThreads: 8
        listenerThreads: 16
        maxOutstanding: 20000  # messages in flight across the gateways
        batchingEnabled: true
        precreate: false       # open every producer before the first message
        precreateConcurrency: 32  # with precreate, producers created at the same time, in a random order
        sendThreads: 1         # threads that generate and send the messages, for all the gateways together
        # transactions:        # send in transactions, see "Sending in transactions"
        # batchingMaxPublishDelayMillis: 10  # how long a batch waits for more messages; the client's default is 1 ms
        # memoryLimitMb: 64    # with clientCount, each client's memory limit; 64 is the client's default
        # keyRouting: segmentRanges  # with topics.partitions, route the keys as a scalable topic does
        # chunkMaxMessageSizeBytes: 131072  # chunk larger messages into chunks of this size; needs no batching
      env:                     # the gateways' container, which runs every gateway; from the memory configuration
        PULSAR_MEM: -Xms512m -Xmx512m -XX:MaxDirectMemorySize=256m -XX:+UseTransparentHugePages -XX:+AlwaysPreTouch
    topics:
      count: 30
      prefix: persistent://public/default/iot-telemetry-
      partitions: 0            # not set in the base file: the partitions of each topic, 0 for non-partitioned
      # scalable:              # scalable topics instead, with a prefix that starts with topic://
      #   initialSegments: 16  # the segments that the launcher creates each topic with
      #   autoScale: false     # whether the broker may split and merge the segments
      #   byNamespace: false   # whether each pod subscribes to the topics' namespace with one queue consumer
      #   splits:              # splits that the launcher makes, see Splitting segments with a backlog
      # patternDiscoverySeconds: 30  # subscribe by the pattern <prefix>\d+, discovering topics every 30 s
    applications:              # each a subscription of its own, consumed through its pods
      count: 20
      podsPerApplication: 100  # a Pulsar client with a consumer of the subscription each
      subscriptionPrefix: iot-application-
      subscriptionType: Key_Shared  # not set in the base file: Key_Shared, Shared or Failover
      # acknowledgment: individual  # or cumulative, with Failover
      # scalableConsumer: queue  # with topics.scalable, instead of the two above: queue or stream
      # receiveThreads: 1      # with scalableConsumer queue, the threads that receive from each consumer
      # clientCount: 4         # the Pulsar clients that the pods of all the applications share
      mode: subscription       # not set in the base file: subscription, compactedReaders or latestState
      client:                  # the client resources that every pod's client shares
        ioThreads: 8
        listenerThreads: 16
        receiverQueueSize: 1000  # not set in the base file: each pod's consumer's receiver queue
        # maxTotalReceiverQueueSize: 50000  # that of all the partitions of a topic; the v4 client's default
        # acknowledgmentGroupMillis: 100  # how long acknowledgments are grouped; the client's default
        # memoryLimitMb: 64    # with clientCount, each client's memory limit; 64 is the client's default
      env:                     # the applications' container, which runs every application; from the memory configuration
        PULSAR_MEM: -Xms1536m -Xmx1536m -XX:MaxDirectMemorySize=256m -XX:+UseTransparentHugePages -XX:+AlwaysPreTouch
      # lateReceiveRate: 6500  # the most msg/s that each application that joins later receives
      # lateReceiverQueueSize: 8  # the client.receiverQueueSize of the applications that join later
      joinSeconds: []          # not set in the base file: each application's join after the measurement starts, in s
      caughtUpLatencyMillis: 1000  # not set in the base file: a late application has caught up within this latency
      skipMessages: []         # not set in the base file: the messages of each topic each late application skips
      unloadBeforeJoin: false  # not set in the base file: unload the topics before the late applications join
      resetToMillis: []        # not set in the base file: the publish time each late application resets to, in ms
      # failOnRepublishedDuplicates: true  # fail the run when a message was persisted twice
      # deliveryGapMillis: 100  # record the times of at least this long without a message from a topic or partition
      # slowMessageMillis: 100  # list the messages with at least this end-to-end latency, with their topic or segment
      # drainCheckSeconds: 60  # keep the pods open until no subscription has a backlog, at most this long
    behaviors:
      podRestarts:             # each application restarts this fraction of its pods every intervalSeconds
        intervalSeconds: 0
        fraction: 0.0
        # startSeconds: 15     # restart on a schedule, from this long after the measurement starts
      # podCrash:              # one pod of each application loses its connections without closing its consumers
      #   startSeconds: 60     # this long after the measurement starts
      #   reconnect: false     # true: its client stays and connects again; false: the pod is gone until the end
      # brokerRestarts:        # the launcher stops each broker once, one after the other, and starts it again
      #   startSeconds: 60     # the first one, this long after the measurement starts
      #   intervalSeconds: 60  # at least this long from one stop to the next
      #   stopTimeoutSeconds: 90  # a broker that takes longer to stop is killed, which fails the run
      #   newTopics: false     # whether the launcher adds a topic at the start and after each restart
      #   kill: false          # whether each broker's process is killed instead of stopped, as in a crash
      # podStall:              # the first application's first pod processes nothing for a time, and then goes on
      #   startSeconds: 30     # this long after the measurement starts
      #   seconds: 30          # for how long
      podPauses:               # not set in the base file: each application pauses this fraction of its pods
        intervalSeconds: 0     # every intervalSeconds, for pauseMillis
        fraction: 0.0
        pauseMillis: 0
      scheduledDelivery:       # not set in the base file: the gateways schedule the measured messages' delivery
        minDelayMillis: 0
        maxDelayMillis: 0      # 0 for none
        earlyToleranceMillis: 1000
      processingFailures:      # not set in the base file: the applications fail and retry some messages
        fraction: 0.0          # the first two attempts of this fraction fail
        poisonFraction: 0.0    # every attempt of this fraction fails: they're dead-lettered
        retry: negativeAck     # or retryTopic
        retryDelayMillis: 1000
        maxRedeliveries: 3
```

`topics.partitions` makes each topic a partitioned topic of that many partitions, which the launcher creates before
the workloads start. A gateway's producer routes each device's messages to one partition by the device's key, and each
pod's consumer subscribes to every partition. The launcher samples each partition's stats. The applications' join
preparation (`skipMessages`, `unloadBeforeJoin` and `resetToMillis`), offloading and a remote cluster don't support
partitioned topics.

`topics.patternDiscoverySeconds` makes the applications subscribe to the topics by a pattern, the prefix followed by the
index, instead of by their names, so they discover the topics as the gateways' first messages create them: through the
broker's topic list watcher, and every `patternDiscoverySeconds` by comparing their list with the broker's. Each
subscription is created at the earliest position when its topic is discovered, so no message is lost. The launcher
creates partitioned topics before the workloads start, so the applications find them all when they subscribe. The prefix
mustn't have regular expression characters, since the client finds the namespace in the pattern, and the pattern doesn't
go with late applications, compacted readers or processing failures, since the client subscribes to the retry topic only
with the topics' names.

`applications.mode` sets how each pod reads the topics. With `subscription`, the default, it has a consumer of its
application's subscription, which receives every message. With `compactedReaders`, it has a reader of each topic that
reads it compacted from the start, as a TableView does, and keeps each device's latest sequence: the device's state.
Such a pod receives each device's latest message that compaction kept, and then every later one. A device's sequence
that falls is an ordering violation, and a repeated one is reported as a duplicate without failing the run, since a
state service takes it. The application has received everything when,
once the gateways have finished, each of its pods has every device's last message; the devices that a pod lacks then
count as invalid. A restarted pod has started up when it receives the first message published after its start, and
the latency covers only such messages. The topics are compacted by the broker, with
`brokerServiceCompactionThresholdInBytes` in `cluster.brokers.env`. The pods restart only once the warmup has
completed. The mode doesn't support `joinSeconds`, the join preparation, `behaviors.podPauses`, `warmup.messages` or
chunked messages, of which compaction would keep only the last chunk.

`behaviors.processingFailures` makes the applications fail to process some messages and retry them, as workers do when
a downstream service fails. The first and second attempts of a `fraction` of the messages fail, and every attempt of a
`poisonFraction` of them, chosen by a hash of the device and the sequence, so that the check after the run knows which
messages fail. `retry` sets how a failed message is retried: `negativeAck`, the default, which the broker redelivers
after `retryDelayMillis`, or `retryTopic`, which the consumer republishes to the application's retry topic,
`<topics.prefix><subscription>-RETRY`, with a delivery delay of `retryDelayMillis`, as `reconsumeLater` does. After
`maxRedeliveries`, at least 3, a message goes to the application's dead letter topic,
`<topics.prefix><subscription>-DLQ`, which the application also consumes. Each message counts as received once,
processed or dead-lettered; a message dead-lettered again, as when a reconnection loses the acknowledgment of its
first dead-lettering, is a duplicate, which fails the run with `applications.failOnRepublishedDuplicates`, and the
dead letters must be exactly the messages of the `poisonFraction`, which the applications compute from each device's
last sequence that the gateways hand over. The failures need Shared subscriptions, or queue consumers with
`negativeAck`, since retries deliver a device's messages out of order, and no late applications, whose catch-up would
count the retry topic as one of the topics. With `negativeAck`, the broker counts every redelivery of a message as an
attempt, including those of a restarted or paused pod's messages and of a nacked message's batch, so it needs no pod
restarts or pauses and unbatched gateways; `retryTopic` counts only the retries. A failed attempt isn't a receipt, and
a message's latency is that of the attempt that succeeds, since its last publication.

`behaviors.scheduledDelivery` makes the gateways schedule each measured message's delivery a random delay ahead,
from `minDelayMillis` to `maxDelayMillis`, with `deliverAt`, and put the delivery time in the message's `deliverAt`
property. The broker keeps the messages in its delayed delivery trackers until then. The applications record how late
each scheduled message arrives after its delivery time, instead of after its publishing, and count the messages that
arrive more than `earlyToleranceMillis`, 1,000 by default, before it: a broker without
`isDelayedDeliveryDeliverAtTimeStrict` delivers messages up to its `delayedDeliveryTickTimeMillis` before their time.
It needs Shared subscriptions, and a `timeoutSeconds` that leaves room for the last delay. The warmup messages aren't
scheduled.

`gateways.producer.chunkMaxMessageSizeBytes` makes the gateways' producers chunk the messages larger than it into
chunks of that size, which the consumers put together again. It needs `batchingEnabled: false`, and a subscription
type other than Shared, which would deliver a message's chunks to different consumers. Every application checks that
each message's payload has the configured size, so a message put together wrongly is invalid. With large messages,
`applications.client.receiverQueueSize` keeps each pod's receiver queue to fewer messages than the client's default,
1,000.

With `applications.mode: latestState`, the pods consume the application's subscription, and the application keeps
each device's latest sequence, as a pod that reads compacted does: a falling sequence is an ordering violation, and
gaps are allowed, such as the messages that a message TTL or a backlog quota's eviction removes. Once the gateways
have finished, the pauses stop, and the application has received everything when it has each device's last message,
or when no message has arrived for 10 seconds, since a device's last message may have expired or been evicted: the
devices without their last state are reported in the Device states section, not as invalid. Since a dispatch that
stopped would look the same, the launcher then checks that the subscriptions have no backlog left: the expired and
evicted messages have left it. The mode needs a subscription type that keeps each device's order, and the warmup to
end before the first pod pause. It doesn't support pod restarts, whose redeliveries would look like falling states,
processing failures, scheduled delivery, `joinSeconds`, the join preparation or `warmup.messages`.

`behaviors.podRestarts` closes and reopens some of each application's pods, as a rolling deployment does. Without
`startSeconds`, each application restarts random pods every `intervalSeconds` from its own start on, also during the
warmup. With `startSeconds`, the first restarts are that long after the measurement starts, and the others follow every
`intervalSeconds` until the measurement's planned end. Each time, they are different pods of the application, and the
same ones in every run, so that a scenario and its control restart the same pods in rounds at the same times. The pods of
a round restart one after the other, so when the later ones do depends on how long the earlier ones take. The run fails
when a restart didn't happen, or wasn't begun before the next round's time or the measurement's planned end. The last
round has to be at least 5 s before that end, or 1 s for each pod that it restarts when that's more, and with
`startSeconds`, `intervalSeconds` has to be at least as long. The report's
Pod restarts section has their number, how long after its round's time the latest one began, and the longest time that
closing and opening a pod took, and `pod-restarts.csv` in each
application's directory every restart.

A restarted pod closes as an application that shuts down cleanly: it takes no more messages, finishes and acknowledges
those that it works on, and then closes its consumers. The time to close has the wait for its threads or listeners, up
to 100 ms for a V5 pod without messages. Runs from before this change closed the consumers at once, so that a message in
work could be delivered again; their duplicates and latencies don't compare. A message is still delivered again when its
acknowledgment hadn't reached the broker, so duplicates are normal after a restart and don't fail a run. A lost message
does: an application waits for every message of every device. A message that the broker persisted twice is only
reported, unless `applications.failOnRepublishedDuplicates` is true: then it fails the run. The two kinds of duplicates
are told apart only for a repeat of the device's message with the highest sequence so far, so an older message that was
persisted twice isn't noticed.

`applications.drainCheckSeconds` keeps the pods open after every application has received every message, until the
launcher has seen no backlog of any subscription on any topic, partition or segment, and on Shared and Key_Shared
subscriptions and with queue consumers, no unacknowledged message. The check begins once the gateways' sends have
completed too, since a gateway that lost the answer to one sends it again. The run fails when that takes
longer. Without the setting, an application closes its pods with its last message, so a message that stays
unacknowledged, or is delivered again later, goes unnoticed. The rates and latencies aren't affected: they end with the
last measured message. A late duplicate counts among the duplicates. The brokers count a segment's backlog as in the
stats, and a partition's precisely. It doesn't support a remote cluster or non-partitioned topics
subscribed by a pattern, and `applications.acknowledgmentBatch` has the same check of its own.

`behaviors.podCrash` takes one pod of each application down as a crash of its process does: its client's connections
close, and the broker isn't told that its consumers do. It is the same pod in every run, at `startSeconds` after the
measurement starts, and it is gone until the end of the run, so the other pods have to take over what it had received
but not acknowledged. The messages that its client still had count as not received. With `reconnect: true`, the client
stays and connects again by itself, as after a network fault. The pod needs a client of its own, so
`applications.clientCount` has to be the number of all applications' pods. Unlike a host that loses its network, the
connections are closed properly, so the broker notices at once. The run fails when the crash didn't happen, when the
client had no connection to lose, or when it would have happened only after the measurement.

`applications.deliveryGapMillis` records, for each application and each of its sources, a topic, a partition or a
segment, every time of at least that long without a measured message, in `delivery-gaps.csv`, with the pods before and
after it. `source-receipts.csv` has when each source's first and last measured message arrived, also of segments that
exist only for a part of the run. `podCrash` needs it, and writes when each source that the crashed pod had delivered
to another pod, and to the same one, into `pod-crash.csv`. The same pod can still process messages after the crash that
its client had received before, when the client stays. The report has a Delivery gaps and a Pod crash section. Recording
takes a lock for each measured message, and up to 16 KB of the applications' heap for each application and source,
however long the run is: for the warmup and the measurement each, it keeps a source's latest 1,024 receipts at most, to
put them in order, and only the gaps of the older ones, which come on top. Set it on both
sides of a comparison: runs with and without it shouldn't be compared with each other. `lateReceipts` in the summary
counts the receipts that came too late to be put in order. It should be 0; otherwise the report says that the gaps aren't
reliable. A source's last receiver counts as the pod that had it,
which says something with Failover subscriptions and stream consumers only.

`applications.slowMessageMillis` lists, for each application, the measured messages whose end-to-end latency was at
least that long, in `slow-messages.csv`: the topic, partition or segment, the pod that received the message, the latency
and the time of the receipt. The latency log counts the same first receipts, but doesn't tell where the messages came
from; near the threshold, its three significant digits can make the counts differ. The pod is the one that received the
message, which after a restart needn't be the one that had the segment before. The threshold is between 1 ms and an
hour, the log's maximum; set it well above the usual latency. It needs `applications.mode: subscription`. The list is
off by default, and has the first 100,000 slow messages that an application records, so that a run in which most
messages are slow doesn't fill the heap. The summary and the report's Slow messages section have the number of all slow
messages, and the report says when a list is cut off.

`behaviors.podPauses` stalls pods as a garbage collection, a slow downstream or a debugger would: every
`intervalSeconds`, each application pauses a random `fraction` of its pods' consumers for `pauseMillis`, shorter than
the interval, and resumes them. A paused consumer stops asking for messages once it has received the ones it already
asked for, so with Key_Shared the broker holds back its keys' messages in the subscription's replay queue, and
dispatches the other keys' messages around them, until the replay queue reaches its look-ahead limit.

`applications.joinSeconds` has each application join after the measurement starts: a list with a value for each
application, in seconds, where 0 joins at the start, as every application does without the setting. An application
that joins later creates its subscription at the earliest position when the applications start, before the gateways
publish, so that the subscription keeps the backlog until the application opens its pods; the gateways don't wait for it
in the warmup, whose messages it receives with its backlog. It has caught up when each of its topics, or each partition
or segment of them, has delivered a measured message within
`applications.caughtUpLatencyMillis` of its publishing; the time includes opening its pods, and with Key_Shared
redeliveries a few older messages may still arrive after it. The report's Catch-up section shows when each late
application joined, its subscription's backlog then, and how long it took to catch up. The warmup and the latest join
have to be within the timeout, which also has to leave room for the last application to catch up.

`applications.skipMessages` and `applications.unloadBeforeJoin` prepare the late applications' join, which the
launcher carries out at the earliest late application's join time: it moves each late application's subscription
forward by its number of messages on every topic, a value for each application, and then unloads every topic. The
late applications wait for it before they open their pods. `applications.resetToMillis` resets each late
application's subscription by timestamp instead, to the publish time this many milliseconds after the measurement's
start, -1 for none, once the gateways have finished; the application then expects as many messages as its backlog
had. Skipping and resetting need `gateways.producer.batchingEnabled: false`,
since the launcher skips entries. An application that skips messages expects every message but the skipped ones, each
device's from the first one that it receives. [Offloading](../../docs/offloading.md) uses them to read a backlog from
tiered storage from staggered positions.

`applications.subscriptionType` is the subscriptions' type, Key_Shared by default. With Shared, a device's messages
arrive in any order, so the applications check for lost and duplicated messages but not for their order, and the
gateways batch messages of any device together, with the producer's default batcher; with Key_Shared and Failover the
applications check each device's order, and with Key_Shared the gateways keep a batch to one device, as the next
section describes. Skipping messages and resetting subscriptions need Key_Shared or Failover, since an application
then expects each device's messages from the first one that it receives.

`applications.acknowledgment: cumulative` acknowledges each message cumulatively, which a Failover subscription's
consumers can do since each has all of a partition's messages. The default, `individual`, acknowledges each message
alone.

`gateways.clientCount` and `applications.clientCount` set how many Pulsar clients the gateways, and the pods of all the
applications, share. They take the clients in turn. Each client then has `ioThreads` and `listenerThreads` threads of
its own, its own connections, and a memory limit, `memoryLimitMb`. Without the setting, every gateway and pod has a
client, and all the gateways' clients, and all the pods', share one set of threads and have no memory limit.

`devices.keyType` sets the messages' key. With `bytes`, the default, it's the device's ID as 8 big-endian bytes, which
the broker receives base64-encoded; with `string`, it's `device-<ID>` as a plain string key, the key type of most
applications, which Key_Shared hashes as a string. The applications check that each message has its device's key
either way.

`timeoutSeconds` bounds the whole workload: the applications stop waiting for messages after it and the run fails,
the gateways give up waiting for a warmup round or the measurement's start, and the launcher waits for the containers
a minute longer. It has to be at least the time that the warmup rounds, their delays and the measurement need at the
rate, and should leave room for startup and for the applications to catch up. The launcher checks the workload's
settings before it starts a cluster, and rejects a shorter timeout with the time the workload needs. The launcher sets
the broker's service URL itself.

## Scalable topics

`topics.scalable` runs the workload on scalable topics, `topic://` topics that consist of segments, through the V5
client. The launcher creates each topic with `initialSegments` segments before the workloads start, and turns the
broker's splits and merges off for it, unless `autoScale` is true. `applications.scalableConsumer` sets the
applications' consumers:

- `queue`: queue consumers, which share every segment's messages and acknowledge each one, as a Shared subscription
  does. The applications check for lost, duplicated and invalid messages, but not for their order.
- `stream`: stream consumers, which divide the segments between an application's pods and acknowledge cumulatively, as
  on a Failover subscription. The applications check each device's order too.

A V5 consumer has one topic, so a pod has a consumer for each topic. With `byNamespace: true`, it has a single queue
consumer for the topics' namespace instead, which finds new topics itself. That namespace may have no other topics, so
it needs `topics.namespaceBundles`, with which the launcher creates it, and doesn't go with `processingFailures`, whose
dead letter topics would be in it. The V5 client has string keys only and can't share
its threads between clients, so a scenario with scalable topics needs `devices.keyType: string`,
`gateways.clientCount` and `applications.clientCount`.

The launcher rejects a scenario that combines scalable topics with what they or the workload don't support:
`topics.partitions` and `patternDiscoverySeconds`, `subscriptionType` and `acknowledgment`, which the consumer's type
decides, the join preparation, `joinSeconds` with `autoScale`, `mode` other than `subscription`, `podPauses`,
`processingFailures` with a retry topic, stream consumers or splits, `scheduledDelivery`, chunked messages, `offload` and `cluster.remote`. A stream consumer has no receiver queue
setting, so `receiverQueueSize` is for queue consumers only.

### The scenarios and their controls

| Scalable topics | Control | Compares |
|---|---|---|
| `iot-scalable-telemetry.yaml` | `iot-scalable-telemetry-control.yaml` | Queue consumers and Shared subscriptions at 5,000 msg/s: the latency and the cost per message |
| `iot-scalable-telemetry-max-rate.yaml` | `iot-scalable-telemetry-max-rate-control.yaml` | Queue consumers and Shared subscriptions without a rate limit |
| `iot-scalable-telemetry-stream-max-rate.yaml` | `iot-scalable-telemetry-stream-max-rate-control.yaml` | Stream consumers and Failover subscriptions with cumulative acknowledgment, without a rate limit |
| `iot-scalable-telemetry-restarts.yaml` | `iot-scalable-telemetry-restarts-control.yaml` | The first pair, while each application restarts 2 of its 20 pods every 30 s |
| `iot-scalable-telemetry-stream-restarts.yaml` | `iot-scalable-telemetry-stream-restarts-control.yaml` | Stream consumers and Failover subscriptions at 5,000 msg/s, while each application restarts one of its 4 pods every 30 s |
| `iot-scalable-telemetry-stream-crash.yaml` | `iot-scalable-telemetry-stream-crash-control.yaml` | The same consumers, 4 applications of 4 pods, of which one pod each crashes and doesn't come back |
| `iot-scalable-telemetry-catch-up.yaml` | `iot-scalable-telemetry-catch-up-control.yaml` | Queue consumers and Shared subscriptions at 30,000 msg/s, 5 applications of 10 pods, of which 4 join later and catch up on their backlog |
| `iot-scalable-telemetry-broker-restarts.yaml` | `iot-scalable-telemetry-broker-restarts-control.yaml` | Queue consumers and Shared subscriptions at 10,000 msg/s, 192 segments or partitions on two brokers, while each broker is stopped once and started again |
| `iot-scalable-telemetry-broker-restarts-backlog.yaml` | `iot-scalable-telemetry-broker-restarts-backlog-control.yaml` | The same at 5,000 msg/s, while a third application reads a backlog |
| `iot-scalable-telemetry-namespace-consumers.yaml` | `iot-scalable-telemetry-namespace-consumers-control.yaml` | A queue consumer for the namespace and a Shared subscription by a pattern at 5,000 msg/s, 200 topics of one segment or partition, during the same restarts, with new topics |
| `iot-scalable-telemetry-stream-broker-restarts.yaml` | `iot-scalable-telemetry-stream-broker-restarts-control.yaml` | Stream consumers and Failover subscriptions at 5,000 msg/s, one application of 16 pods, during the same restarts |
| `iot-scalable-telemetry-broker-crashes.yaml` | `iot-scalable-telemetry-broker-crashes-control.yaml` | Queue consumers and Shared subscriptions at 5,000 msg/s, 192 segments or partitions on two brokers, while each broker's process is killed once |
| `iot-scalable-telemetry-stream-broker-crashes.yaml` | `iot-scalable-telemetry-stream-broker-crashes-control.yaml` | Stream consumers and Failover subscriptions, one application of 16 pods, during the same crashes |
| `iot-scalable-telemetry-reconnects.yaml` | `iot-scalable-telemetry-reconnects-control.yaml` | Queue consumers and Shared subscriptions, 4 applications of 10 pods, while every connection of the clients is reset at once |
| `iot-scalable-telemetry-many-topics.yaml` | `iot-scalable-telemetry-many-topics-control.yaml` | Queue consumers and Shared subscriptions at 5,000 msg/s, 4 applications of 2 pods, on 1,000 topics of one segment or partition |
| `iot-scalable-telemetry-stuck-pod.yaml` | `iot-scalable-telemetry-stuck-pod-control.yaml` | Queue consumers and Shared subscriptions, 4 applications of 10 pods, of which one pod processes nothing for 30 s |
| `iot-scalable-telemetry-failures.yaml` | `iot-scalable-telemetry-failures-control.yaml` | Queue consumers and Shared subscriptions, 4 applications of 10 pods, of whose messages 5 % fail twice and 0.1 % every time |

`iot-scalable-telemetry-transactions.yaml` has its control in its settings, see
[Acknowledging in transactions](#acknowledging-in-transactions).

Each scenario extends its control and changes only the topics and the client. The controls have what makes the two
comparable, which the scenarios inherit:

- `gateways.producer.keyRouting: segmentRanges` routes each key to the partition with the index of the segment that a
  scalable topic with as many segments routes it to: by the high 16 bits of its Murmur3 hash, whose range the segments
  divide equally. Partitions and segments then get the same devices. The client's default, the Java string hash modulo
  the partitions, spreads `device-<ID>` keys unevenly over many partitions: with 64, the largest gets 1.7 times the mean
  and the smallest 0.3 times, while the segments stay within 2 %. The scalable scenarios unset it. The report's Messages
  per partition section, from `messages-per-partition.csv`, shows how the messages were spread in either. A run with
  this routing fails when its topics exist already, as one with scalable topics does.
- The broker setting `scalableTopicEntryBucketBudget` of 1 gives each segment one entry bucket. With the default, 4 for a
  topic, segments have several when there are fewer than 4, and the producers then batch the messages of each bucket
  separately and several stream consumers share a segment, neither of which a partition has.
- `topicStats` samples both in the same way, see [Stats and layout](#stats-and-layout).
- Without a rate limit, `gateways.producer.sendThreads: 4` sends from four threads, so that the load doesn't depend
  on what a single thread can send. That limit can differ between the two clients, and the comparison would then show the
  load generator's limit. Results of these four scenarios from before they had the setting,
  with one thread, aren't comparable. The pair at 5,000 msg/s keeps one thread.

Run both with the same segments and
partitions, consumer type and payload:

```bash
S=tests/performance/scenarios
./gradlew :tests:performance:launcher:run --args="--scenario $S/iot-scalable-telemetry-max-rate.yaml \
  --set workloads.iotTelemetry.topics.scalable.initialSegments=64 --set workloads.iotTelemetry.payload.size=1024"
./gradlew :tests:performance:launcher:run --args="--scenario $S/iot-scalable-telemetry-max-rate-control.yaml \
  --set workloads.iotTelemetry.topics.partitions=64 --set workloads.iotTelemetry.payload.size=1024"
```

To change the consumer type of the queue scenario at the maximum rate, set `applications.scalableConsumer=stream` and
`applications.receiveThreads=1`.

### How the applications receive

The V5 consumers have no message listener, so each pod has threads that call the consumer's blocking `receive()` and
process the messages. It takes a message straight from the consumer's queue, while `receiveAsync()` would first hand
each one over through one executor thread per consumer, which the workload would then measure. The v4 client calls its
listener on the client's listener threads, and spreads a multi-topics consumer's partitions over them. Only a late
application with `lateReceiveRate` receives on one thread of each pod instead, which waits. The scenarios match the two:

- With `queue`, `applications.receiveThreads` threads receive from each consumer. At the maximum rate it's 4, the
  control's `listenerThreads`, with a client for each pod in both. If throughput grows with more of them, the
  applications' threads, not the client or the broker, were the limit.
- With `stream`, one thread receives from each consumer, since more would lose the order. At the maximum rate, its control
  has one listener thread per pod.

- A pod with more than 64 receiving threads, as with many topics, uses `receiveAsync()` after all, and processes the
  messages in its callback, on the client's `applications.client.listenerThreads` threads, `pulsar-external-listener-*`,
  where the v4 client calls its listener too. While the pod opens, the thread that opens it can process some of a
  backlog. Each of the pod's own threads would wake up 10 times a second, which
  costs more than handing the messages over does. A pod with `acknowledgmentBatch`, of an application that joins later
  with `lateReceiveRate`, or that hangs with `behaviors.podStall` keeps a thread for each receiver.

### Restarting pods

The restarts close a pod's consumers and open them again on the same client, since the pods share clients. They are
clean closes, after the pod has acknowledged what it worked on: the broker hears of them at once, and the connection
stays. They don't show what a crash does.

- **Stream consumers and Failover subscriptions wait differently.** When the active consumer of a partition closes, the
  broker waits `activeConsumerFailoverDelayTimeMillis`, 1 second by default, before the next one gets messages. A stream
  consumer has its segment alone, without that delay. This is part of what users get with either, so the scenarios keep
  it. Set it to 0 for both sides with `--set cluster.brokers.env.activeConsumerFailoverDelayTimeMillis=0` to leave it out.
- **A pod subscribes to its topics at the same time.** A V5 pod has a consumer for each topic and opens them all at once, as
  the v4 consumer of several topics does. The Pod restarts section's times to open a pod include all of its topics.
- **More than the restarted pod's segments move.** The topic's controller divides the segments anew over the consumers that
  are left, and again when the pod is back, as the broker does with the partitions of a Failover subscription.

### Crashing a pod

`iot-scalable-telemetry-stream-crash.yaml` and its control crash one of an application's 4 pods 60 s into 180 s:

- The controller of a scalable topic keeps a stream consumer's segments for it for
  `scalableTopicConsumerSessionGracePeriodSeconds`, 60 s by default, so that a consumer that connects again gets them back
  without a rebalance. Until then, they deliver nothing when the consumer is gone. `conf/broker.conf` doesn't have the
  setting: `--set cluster.brokers.env.PULSAR_PREFIX_scalableTopicConsumerSessionGracePeriodSeconds=5` changes it.
- The broker gives a Failover subscription's partitions to the next consumer when the connection closes, and waits
  `activeConsumerFailoverDelayTimeMillis`, 1 s by default.
- With `--set workloads.iotTelemetry.behaviors.podCrash.reconnect=true`, the client stays and connects again by itself.
  Whether it was back within the grace period, and got its segments back, shows in the brokers' log.
- Four applications crash a pod each at the same time. For a single crash, set `applications.count` to 1 and
  `applications.clientCount` to 4.
- Each V5 pod has three threads that wait for messages, one for each topic, and each pod of the control has one listener
  thread. On both sides, more partitions or segments can move than those of the crashed pod.

### Cut connections

`iot-scalable-telemetry-reconnects.yaml` and its control reset every connection of the gateways and right after them of
the applications, 60 s into the measurement, with a [network impairment](../../docs/network-conditions.md). The report's
Delivery gaps section has the longest interruption that each application saw. `delivery-gaps.csv` has every source's
interruptions with their times, and `network-events.jsonl` the time of the reset and the connections that it closed.

- When a source delivers again is the end of its gap at the reset. The longest gap needn't be the one that ends last.
  Another stall of 100 ms or more is a gap too, and a source can have two gaps after the reset: a message that is
  delivered again, or one that a consumer had received before the reset, ends the first one.
- The run fails when a message is lost, stays unacknowledged or is found stored twice. That check doesn't see every
  such message, see [Restarting brokers](#restarting-brokers). The gateways send again what the broker hadn't
  confirmed, and the broker's deduplication, which every IoT scenario has on, drops what it had stored. Messages that
  are delivered again don't fail the run. The report counts them, those after the reset in the warmup included.
- A reset during the warmup comes first, so that the measured one doesn't mostly show code that runs for the first time.
  In production, a client's first reconnection is one of those.
- The brokers stay up, and the clients can connect again at once. The scenario doesn't show a longer interruption.
- The clients are shared, so 15 clients connect again, not one for each pod and gateway.
- **All producers and consumers come back at the same time, on one host with the broker and the bookies.** When the host
  has no free core in the seconds after the reset, the times say more about the host than about the client or the
  broker. That's why the pair has only 4 applications of 10 pods: on a 16-core host, a run then used at most 11.3 cores
  in any of these seconds, and with 10 applications of 20 pods, 15.5. Look at the host's CPU in `host-io.csv` before
  comparing the two sides.

### Many small topics

`iot-scalable-telemetry-many-topics.yaml` and its control send to 1,000 topics of one segment or partition. Compare the
brokers' and ZooKeeper's CPU use first. In the applications, both clients process the messages on their own threads, see
[How the applications receive](#how-the-applications-receive), but a V5 pod has 1,000 consumers and a v4 pod one. Their
CPU use compares that, not the cost of receiving in an application with few topics.

- `--set workloads.iotTelemetry.rate=500` shows what the topics cost with hardly any messages.
- The brokers' metrics and the topics' stats are read once a minute, which costs both sides the same. For the smallest
  loads, turn both off with `--no-metrics --set topicStats.source=none`.
- The first two minutes of the measurement still have work from opening the topics. Take the CPU use of the other three
  from `container-stats.csv`.

### A pod that hangs

`iot-scalable-telemetry-stuck-pod.yaml` and its control have the first pod of the first application stop processing
(`behaviors.podStall`, with `startSeconds` and `seconds`). Its threads or listeners wait with the message that they
have, and the client doesn't know, so it goes on taking messages from the broker until its receiver queues are full.
Those wait until the pod goes on, even though the other pods are free.

- `podStall` in the first application's `application-summary.json` has when the pod hung, how many messages it held
  (`heldMessages`), and the longest time from publishing one to processing it. Those are the messages published before it
  went on that it processed only after. A few of them were still on their way at that moment. The run fails when no
  message had to wait.
- The first application's latency from the seconds in which the pod hung is that of its other nine pods, since a message
  counts when it is processed. Compare it, the other applications' and the gateways' with the seconds before.
- **How much a pod can hold grows with the segments.** `applications.client.receiverQueueSize`, 1,000 by default,
  applies to each segment, and a scalable queue consumer has another queue of that size for each topic. The client's
  memory limit doesn't bound received messages. The v4 client has a queue of that size for each partition, and
  `maxTotalReceiverQueueSize` for all of a topic's partitions.
- Unlike `behaviors.podPauses`, it doesn't pause the consumers, which the V5 client has no call for.

### Messages that fail

In `iot-scalable-telemetry-failures.yaml` and its control, some messages fail (`behaviors.processingFailures`). The pod
acknowledges them negatively, and they come again after `retryDelayMillis`.

- `healthy-latency.hdr` of each application has the latency of the messages that never fail. The same pods receive them,
  from the same segments. Compare it with a run without failures, `--set
  workloads.iotTelemetry.behaviors.processingFailures=null`, whose `application-latency.hdr` has only such messages. In
  a run with failures, `application-latency.hdr` has the retried messages too, whose latency includes the delays.
- `redelivery-delay.hdr` has the time from each negative acknowledgment to the message's next delivery to the
  application. It lacks the last delay of a dead letter, which the application doesn't receive again. The client rounds the due time down, by up to 255 ms, so that it can ask for several messages at once.
- `application-summary.json` has the failed attempts and the dead letters: `deadLetters`, which has to be
  `expectedDeadLetters`, `unexpectedDeadLetters`, and `repeatedDeadLetters`, the further copies of a message in the dead
  letter topic. The run fails with a missing, unexpected or repeated one. Its pods stay open until the topics are drained
  and for 5 s more, so that a late copy is noticed, unless it comes even later.
- **The scenario names the dead letter topic,** one for each application, which the broker creates when its consumer
  opens. By default, a queue consumer names it after the source topic only, `<topic>-DLQ`, so that all subscriptions of a
  topic share it, unlike the v4 client's `<topic>-<subscription>-DLQ`.
- The two clients don't do the same work for a dead letter: the V5 client forwards it once the message has come a fifth
  time, and the v4 client when the last delay ends. So compare each client with its own run without failures.
- **Failures in large batches aren't covered.** The gateways don't batch, since the broker counts redeliveries for a whole
  batch, which would give its other messages the failed one's count.

### Catching up

`iot-scalable-telemetry-catch-up.yaml` and its control have 4 of 5 applications join 20 to 60 s after the measurement
starts, as [`iot-telemetry-catch-up.yaml`](../iot-telemetry-catch-up.yaml) does. An application has caught up when the
last of the 16 segments or partitions has delivered a recent message. When one stays behind, the report's Catch-up section
says how many caught up, such as "not caught up (15 of 16)"; that doesn't fail the run. `application-summary.json` also
has when the first one did, `firstCaughtUpEpochMs`. One that falls behind again afterwards still counts, and the
application may catch up before its last pod is open, which `openedEpochMs` tells. A late application's backlog includes
the 1,000,000 warmup messages. It is that of the last sample before the application joined, so both scenarios sample
every second: it normally lacks at most about the last second's 30,000 messages.

The two sides process messages with a different number of threads: each V5 pod has one that receives, 50 once every
application has joined, while the control's pods share the 4 listener threads of each of their 10 clients, 40 at most.
The gateways send from one thread. Check in the report that both runs reached 30,000 msg/s before comparing them.

### Restarting brokers

`behaviors.brokerRestarts` stops each broker once and starts it again, as a rolling upgrade does, with the partitioned or
scalable topics' layout fixed. It needs at least two brokers with `cluster.brokers.bootstrap: all` and
`applications.drainCheckSeconds`, and doesn't go with Key_Shared subscriptions, profiling the brokers, TLS, JWT or
other behaviors. With stream consumers, only one application can be there from the start: when several subscribe to new
topics at once, a broker that doesn't lead a topic's controller can refuse the first subscribe, which the client doesn't
repeat.

- The next broker stops when the last one is ready, another broker lists all of them, and every application that is
  there from the start has received a message published after its stop from every partition or segment, but not before
  `intervalSeconds`. The run fails when that takes more than about 90 s after the start (the last requests may take
  longer), when the measurement ends less than 10 s after the last restart, or when a broker was killed or it isn't
  known how it stopped.
  A broker that ran out of its own time to stop doesn't fail it, but the report says so. The test image's supervisor
  kills a broker after 15 s, so the launcher replaces its settings in these runs.
- `kill: true` kills each broker's process with SIGKILL instead, as a crash does. The kernel closes its connections, so
  the clients notice at once, unlike with a lost host or network. The other brokers can take its topics over once its
  metadata session has expired, 30 s by default, and do so when a client asks for them. The broker is started again only
  when every application that is there from the start receives from every partition or segment without it, at most 180 s
  after the kill. Any other end of the process fails the run. Two kills need a longer measurement than two stops, and
  a higher `maxOutstanding`: the broker that is killed second can have every topic. With the V5 client, that also
  needs a higher `gateways.producer.memoryLimitMb`. The scenarios with `broker-crashes` in their names take all of it
  from [`broker-crashes.yaml`](../configs/broker-crashes.yaml), at 5,000 msg/s.
- `newTopics: true` has the launcher create an empty topic when the measurement starts, and one 10 s after each restart
  is over. It asks the brokers for the topic's stats until every pod of every application has a consumer on it, at most
  70 s and not beyond the measurement's planned end, and writes to `new-topics.json` how long after the creation the
  last one connected, by the brokers' stats, which needs the same clock for the launcher and the brokers. The report's
  New topics section has it too. A topic that wasn't seen with them all fails the run once its report is written. It
  needs applications that subscribe by a pattern or `byNamespace`, all from the start, and topics of one segment or
  partition. The pods of an application share its subscription, so messages wouldn't tell whether each of them found the
  topic. Leave time for it before the first stop, between the stops and after the last one.
- The report's Broker restarts section has the times of each restart, and the longest time that an application received
  nothing new from a partition or segment, next to that of an undisturbed window. That is as long a time right before
  the first restart, so it's missing when the restart and the 10 s after it took longer than `startSeconds`, less the
  time until the first new topic had its consumers with `newTopics`. `source-gaps.csv` of each application has every one
  of each source. For that, an application keeps the times of every message in memory, the warmup's too, 8 bytes a
  message with room for a quarter more, allocated before the measurement: 26 MB for each application at 10,000 msg/s, 20
  s of warmup and 240 s, 104 MB for the scenario's four, of the 1.5 GB heap that they share.
- A time without a message that goes on at a window's end counts only up to it, and the report marks a longest one with
  "≥" then. The window doesn't wait for an application that reads a backlog, so this shows when its reading stalls;
  `source-gaps.csv` has the whole time, if another message came.
- An application with `joinSeconds` can read a backlog during the restarts. At least one has to be there from the start,
  and the last one has to join before the first stop. Only those that are there from the start tell when a restart is
  over, and the report has the times without a message separately for the others. The run fails unless each of these had
  received a measured message from every partition or segment before the first stop, for which it reads the warmup's
  messages first, and had caught up with none before the last stop. `lateReceiveRate` keeps it behind, and a small
  `lateReceiverQueueSize` keeps its clients from holding so much of the backlog that a stop doesn't interrupt it.
  `iot-scalable-telemetry-broker-restarts-backlog.yaml` and its control do this. There, the messages that the late
  application received at the second stop were 67 to 68 s old in the median. Partitions and segments don't progress
  evenly: those that it read fastest were 50 to 56 s behind.
- Messages are delivered again after a restart when their acknowledgments weren't stored, so duplicates are normal, and
  their number has no limit. One that the broker stored twice fails the run when the application can tell, which is when it
  is its device's latest message. Lost messages always fail it.
- The gateways stop sending to every topic when `maxOutstanding` messages aren't acknowledged. In the scenarios that
  stop the brokers that's 20,000: 2 s of the rate at 10,000 msg/s, and 4 s at the 5,000 msg/s of the scenarios with
  stream consumers or Failover, or with a backlog. So a stop can hold up the topics of the other brokers too. With
  `kill`, it's 300,000, 60 s of the rate.
- The brokers' counters begin anew with a restart, and those of a partition or segment when it moves. The rates have holes
  there, and there are no messages per partition.
- The names of segments and partitions are in different bundles, so the number of bundles that a broker unloads isn't quite
  the same in the two scenarios. The table has it. `topics.namespaceBundles` sets how many the namespace has.
- `loadBalancerSheddingEnabled` is off, so that the load balancer doesn't move bundles during the run. A
  broker that is back can still get some that nobody has at the time.

With scalable topics, the launcher creates the late applications' subscriptions together with the topics, and
`joinSeconds` needs `autoScale: false`, so that the number of segments is known. The join preparation (`skipMessages`,
`resetToMillis`, `unloadBeforeJoin`) supports neither scalable nor partitioned topics.

### Joining with a backlog

[`iot-scalable-telemetry-stream-late-join.yaml`](../iot-scalable-telemetry-stream-late-join.yaml) has one of two
applications with stream consumers join 60 s into the measurement and receive slowly (`applications.lateReceiveRate`)
while its 4 pods open one after the other. A pod gets a segment only once the pod that had it has released it.
`openedEpochMs` minus `joinEpochMs` in the application's `application-summary.json` is how long opening them all took,
and `source-receipts.csv` has when each segment's first message arrived. This scenario has no control
with partitioned topics.

### Splitting segments with a backlog

`topics.scalable.splits` has the launcher split segments during the measurement, with `autoScale: false`:

```yaml
topics:
  scalable:
    splits:
      startSeconds: 90         # the first round, after the measurement starts
      segmentsPerTopic: 1      # the active segments of each topic that a round splits; every one by default
      rounds: 1                # 1 by default
      intervalSeconds: 0       # from a round's start to the next one's, needed with several rounds
      # mergeAfterSeconds: 40  # merge the two new segments of each split again, this long after the round's start
```

A split seals a segment and creates two new ones for its keys. Its messages stay to be read. A stream consumer gets the
new segments only once every message of the old one is acknowledged and the topic's controller has noticed that, so that
each key keeps its order. The controller looks for it at growing intervals, 2 s at first
(`scalableTopicDrainPollIntervalSeconds`).

[`iot-scalable-telemetry-stream-splits.yaml`](../iot-scalable-telemetry-stream-splits.yaml) has two applications with
stream consumers. One keeps up. The other one joins late (`applications.joinSeconds`) and still has a backlog when a
segment of each topic is split. `applications.lateReceiveRate` limits what an application that joins later receives per
second, over all its pods. It has the old segments read once it has received every message published until the split,
those of the warmup included: with 5,000 msg/s, 20 s of warmup, the split at 90 s and a `lateReceiveRate` of 8,200, that
is 550,000 messages, about 67 s after joining and 37 s after the split. Opening the pods adds to it. Each receiving
thread has its own share of the rate, so uneven segments take longer.

- The run fails when an application that joins before a round hasn't opened all of its pods by then. Opening takes longer
  with a backlog, since a pod gets a segment only once the pod that had it has released it. Start the splits later then.
- `segment-splits.json` has each split: the topic, the segment, its new segments, and when the launcher sent the request
  and had the answer. A merge has an entry for each of its two old segments, with the same new one.
- `segment-receipts.csv` of each application has the number of measured messages of each segment, and when the first and
  the last one arrived, redeliveries aside. The time from an old segment's last message to its new segments' first ones
  is how long the application waited. It includes the acknowledgment, the controller's interval, moving segments between
  the pods, and the messages that were queued before.
- The run fails when a stream application received a message of a new segment before the last one of the old one, or
  no measured message of one of them. The receipts are compared in milliseconds. It warns when a late
  application received the last message of the old segment within a second of the split, since it then had little or no
  backlog there.
- The run also fails when a split fails or is late, when one completes after the measurement's end, or when the topics
  have other segments or states at the end than the splits made. The scenario sets the namespaces' retention, since the
  broker removes a sealed segment that every subscription has read when the retention ends.
- The run also fails when an application received a further copy of a message that the splits and merges don't explain,
  without `failOnRepublishedDuplicates` too, see
  [Splitting and merging segments under load](#splitting-and-merging-segments-under-load).
- With splits, the report doesn't tell when a late application has caught up, since the segments that have to deliver
  a recent message change.
- With `gateways.producer.transactions` or `applications.acknowledgmentBatch`, splits aren't supported.

For many old segments that aren't read yet, over many subscriptions, split every segment and have more applications join
late and read slowly:

```bash
S=tests/performance/scenarios/iot-scalable-telemetry-stream-splits.yaml
W=workloads.iotTelemetry
./gradlew :tests:performance:launcher:run --args="--scenario $S --set $W.topics.scalable.splits.segmentsPerTopic=16 \
  --set $W.applications.count=10 --set $W.applications.clientCount=40 \
  --set $W.applications.joinSeconds=[0,60,60,60,60,60,60,60,60,60] --set $W.applications.lateReceiveRate=2000 \
  --set $W.topics.scalable.splits.startSeconds=130 --set $W.measurement.seconds=290 --set $W.timeoutSeconds=1200"
```

Such a run takes about 17 minutes, since the late applications read their backlog slowly.

### Splitting and merging segments under load

[`iot-scalable-telemetry-splits.yaml`](../iot-scalable-telemetry-splits.yaml) splits one segment of each topic 40 s into
the measurement, and merges the two new segments of each split again 40 s later (`mergeAfterSeconds`). It shows what
the gateways and queue consumers notice when a topic gets more segments under load, and fewer again.

- Queue consumers promise no order of a key's messages, so the run doesn't check it. They read a new segment at once,
  without waiting for the old one's end. With stream consumers, the run checks the order, for merges too, by the first
  receipt of each message.
- `segment-receipts.csv` has each segment's first and last message, and `segment-splits.json` the times of the changes.
- The broker deduplicates within a segment, so a message that a gateway had in flight at a change can be stored twice.
  `republished-segments.csv` of each application has the segments of such messages, and the launcher adds up how many
  further copies the applications received. The run fails when one has a copy in the segment of another copy, or in one
  of which neither comes from the other by a split or merge. As described in [Restarting brokers](#restarting-brokers),
  only another copy of a device's latest message is noticed.
- The launcher makes the changes one after the other, for each topic before the next one. The run fails when a round's
  merges would start more than a second late, since its splits weren't finished. With several rounds,
  `mergeAfterSeconds` has to be shorter than `intervalSeconds`.
- `--set workloads.iotTelemetry.topics.scalable.splits.segmentsPerTopic=16` splits every segment. That is the extreme
  case, which fills a 16-core host for some seconds. One segment per topic nearly fills it for about a second, so the
  latencies right after the splits depend on the host as well.
- A segment has at least one entry bucket, and a merged one has those of both old ones. With the scenario's budget of
  one bucket, the merged segments have two, which can make smaller batches than before the split.
- Partitions have no counterpart that keeps the order of keys, so the control is the same run without the changes. No
  message may be stored twice there: `--set workloads.iotTelemetry.topics.scalable.splits=null
  --set workloads.iotTelemetry.applications.failOnRepublishedDuplicates=true`.

### Acknowledging in transactions

`applications.acknowledgmentBatch` makes each pod of a `stream` consumer acknowledge once for a number of messages,
in a transaction or without one, as a stream processor does that commits its position with its results.
[`iot-scalable-telemetry-transactions.yaml`](../iot-scalable-telemetry-transactions.yaml) uses it, on Oxia:

```yaml
applications:
  scalableConsumer: stream
  acknowledgmentBatch:
    mode: transaction          # or plain, the same acknowledgment without a transaction
    messages: 10               # the most messages of a batch
    maxMillis: 1000            # after the first message, a batch is acknowledged with fewer; 1000 by default
    timeoutSeconds: 60         # the longest that creating, committing, closing and the backlog check may each take
    transactionClient: true    # the clients connect to the transaction coordinators, in both modes; true by default
```

The pod's thread receives and processes the messages, acknowledges the last one cumulatively, commits, and waits for
the commit before it receives more. It creates the transaction when the batch is complete, so that none is open while
it waits for messages. An application with `joinSeconds` above 0 needs `mode: plain`, since a pod that joins takes
segments over from pods that may have a transaction open. It also needs a scenario without warmup, or its first batches
could have messages of both the warmup and the measurement. The clients connect to the transaction coordinators in both
modes, which needs the broker setting `transactionCoordinatorEnabled: "true"`. The scenario also sets
`client.acknowledgmentGroupMillis: 0`: the client never groups acknowledgments in a transaction, but by default it
groups the others for 100 ms, and would send fewer of them. So only the transaction differs from the `plain` control:

```bash
S=tests/performance/scenarios/iot-scalable-telemetry-transactions.yaml
B=workloads.iotTelemetry.applications.acknowledgmentBatch
./gradlew :tests:performance:launcher:run --args="--scenario $S --set $B.messages=100"
./gradlew :tests:performance:launcher:run --args="--scenario $S --set $B.messages=100 --set $B.mode=plain"
```

**With 10 messages per transaction, the scenario may not keep up with its 5,000 msg/s.** On a host with 8 cores
that ran all the containers, the backlog grew during the measurement. Such a run still checks every message, but its
latencies are those of a growing backlog. For latencies at a rate that is kept up, lower the rate, for example with
`--set workloads.iotTelemetry.rate=2000`, until the report's backlog doesn't grow, or commit more messages per
transaction. Use the same rate for the control.

Applications without transactions usually leave the grouping on, so the control shows what the transactions add to the
same acknowledgments, not what acknowledging usually costs such applications.

`mode: plain` with `messages: 1` acknowledges after every message, with the checks below. To measure without a
transaction coordinator, set `transactionClient: false` with `mode: plain`, and the broker setting to `"false"`.
Compared with the `plain` control, that turns off all the transaction support, of the brokers and of the applications'
clients. For the brokers' part alone, compare two `plain` runs with `transactionClient: false`, with the broker setting
on and off. The launcher checks the setting by the name `transactionCoordinatorEnabled` only: it doesn't see
`PULSAR_PREFIX_transactionCoordinatorEnabled`, which the broker applies after it.

- A warmup round and the run are complete when every message is committed, not only received. The last messages before
  a pause are a batch of fewer messages, which `maxMillis` ends.
- A failed commit fails the run, and so does a duplicate, since its message would be committed twice.
- A commit completes before the broker has applied its acknowledgments. After the last commit, and before the pods
  close, the launcher asks for the stats of every segment until every subscription's backlog is 0. The run fails when
  one isn't within `timeoutSeconds`, or when a segment's stats or a subscription is missing. It also fails when the
  applications haven't committed every message by the workload's timeout, since the backlog isn't checked then.
- The backlog is what the brokers report, from what they hold in memory. A backlog of 0 doesn't prove that the
  acknowledgments are stored.
- `timeoutSeconds` limits the closing of each application's pods, except for the pods' threads, which have 30 s to end.
  It doesn't limit closing the clients at the end, or the consumers of a pod that couldn't open. The launcher waits
  longer for the containers by the check's `timeoutSeconds`, 30 s, and `timeoutSeconds` for each application, during
  the whole run: a gateway or an application that hangs fails the run only then.
- An acknowledgment that was lost isn't visible when a later one covers its messages, since they are cumulative.
- The run report's Committed batches section has the batches' sizes, their rate, and the latencies of creating and
  committing the transactions and from publishing to the commit. Without transactions, a batch counts as committed when
  the client has taken its acknowledgment.
- With `topicStats.source: metrics`, the section also has the brokers' gets, puts and deletes per second in their
  metadata stores, summed with those in the configuration metadata store. The brokers' metric counts no other
  operations, such as the range scan of each commit, so these aren't all of the reads. `metadata-operations.csv` has
  the samples. Each counts at the middle of its requests to the brokers, so the rates are uncertain by the time that
  the requests of the first and the last one took. The puts aren't only those of the transactions: with the transaction
  coordinator on, the broker also stores a segment's watermark after publishes, one write for each published entry or
  for several at once, in the `plain` control too.
- `behaviors.podRestarts` isn't supported: a restarted pod would receive its uncommitted messages again.

### Sending in transactions

`gateways.producer.transactions` makes the gateways send groups of messages, in transactions or without them.
[`iot-scalable-telemetry-transactional-sends.yaml`](../iot-scalable-telemetry-transactional-sends.yaml) uses it, on
Oxia:

```yaml
gateways:
  count: 64
  producer:
    sendThreads: 64            # the most transactions at the same time
    transactions:
      mode: transaction        # or plain, the same messages and waits without a transaction
      messages: 10             # of a transaction
      sameDevice: true         # all of one device, and so of one segment; false, the default: each of another
      abortEvery: 0            # n: abort every nth transaction once, then commit the same messages; 0 by default
      timeoutSeconds: 60       # the longest from creating a transaction to its end; 60 by default
```

A sending thread creates a transaction, sends its messages one after another with the client's blocking `send()`, commits,
and then starts the next one. An application that sends asynchronously lets the client put a transaction's messages into
fewer entries; the scenario doesn't have that.

**`sameDevice` changes how many segments a transaction has, so report both.** 10 messages of one device go to one segment.
10 of different devices go to 7.6 of the 16 segments on average.

```bash
S=tests/performance/scenarios/iot-scalable-telemetry-transactional-sends.yaml
T=workloads.iotTelemetry.gateways.producer.transactions
for sameDevice in true false; do
  for mode in transaction plain; do
    ./gradlew :tests:performance:launcher:run --args="--scenario $S --set $T.sameDevice=$sameDevice --set $T.mode=$mode"
  done
done
```

For the most transactions per second, set `rate=0`, `warmup.seconds=0` and the numbers of messages, `warmup.messages` and
`measurement.messages`. The number of threads limits it too: 64 threads can't reach more than 640 per second when a
transaction takes 100 ms.

- `rate` and the numbers of messages count the committed messages. An aborted transaction comes on top. `messages` must
  divide the messages of a warmup round and of the measurement. `abortEvery` counts on from the warmup.
- The brokers' message counts also have the aborted messages and one marker for each segment, which comes after the
  measurement.
- **The first message of a transaction to each segment can wait for `batchingMaxPublishDelayMillis`,** which a message
  without a transaction doesn't: the client registers the segment with the transaction first, and its blocking `send()`
  has asked for the flush before. The difference between the modes includes this. Set `batchingEnabled: false` in both to
  leave it out.
- After its last transaction, the workload ends each segment with a marker, sent without a transaction. An application is
  finished when it has the marker of every segment. The run fails when it then misses a message or has one twice, out of
  order or of an aborted transaction.
- **A duplicate fails the run although Pulsar may deliver a message again,** for example after a lost connection. The
  application's summary says how many of a device's latest messages were redelivered.
- The applications don't notice a message that they receive before its transaction is committed.
- A transaction that fails or takes longer than `timeoutSeconds` fails the run. The limit is the same for a group in mode
  `plain` and for each marker. The workload doesn't repeat a commit: without an answer, its outcome is unknown. Closing
  the clients isn't limited by it.
- `gateways-summary.json` has the section `transactions`. `committed`, `aborted`, `sentMessages` and `segments`, the sum of
  the different segments of each transaction, include the warmup. The latencies are the measured transactions' without the
  aborted ones: `createMillis`, `commitMillis`, `groupMillis` from the creation to the end of the commit, and
  `scheduledMillis` from when the transaction was due, which only a rate gives and which includes an aborted one before
  it. The gateways' latency is that of each
  message's send.
- With `topicStats.source: metrics`, `metadata-operations.csv` has samples of all the brokers' puts and deletes in their
  metadata stores, the configuration metadata store included. The brokers write records for the messages of a
  transaction and delete them after its end, so the deletes over many transactions show about how many there are for
  each. They can't show that none is left.
- The gateways' clients connect to the transaction coordinators in both modes, so the broker needs
  `transactionCoordinatorEnabled: "true"`, and `PULSAR_PREFIX_transactionCoordinatorScalableTopicsEnabled` must not be
  `"false"`. The launcher doesn't notice when `PULSAR_PREFIX_transactionCoordinatorEnabled` switches them off.
- It needs one topic with a fixed number of segments, `stream` consumers and at most as many pods for each application as
  segments. `devices.count` must be at least twice the number of devices of all threads' transactions. It doesn't support
  `applications.acknowledgmentBatch` and `behaviors.podRestarts`.

### Running with splits

`topics.scalable.autoScale: true` leaves the broker's splits and merges on. It evaluates the traffic every 60 seconds,
longer than a short run, and splits a segment above 10,000 messages per second. `conf/broker.conf` doesn't have the
settings, which an environment variable with the prefix `PULSAR_PREFIX_` adds:

```bash
./gradlew :tests:performance:launcher:run --args="--scenario $S/iot-scalable-telemetry-max-rate.yaml \
  --set workloads.iotTelemetry.topics.scalable.initialSegments=2 \
  --set workloads.iotTelemetry.topics.scalable.autoScale=true \
  --set cluster.brokers.env.PULSAR_PREFIX_scalableTopicAutoScaleIntervalSeconds=5"
```

### What the comparison can't match

Settings left unset have the same defaults in both clients: batching, the 1,000-message receiver queue, the 100 ms
acknowledgment grouping and each client's 64 MB memory limit. These differences remain:

- A stream consumer's receiver queue and either consumer's largest acknowledgment group can't be set through the V5
  API.
- A queue consumer has its receiver queue for every segment and once more for the messages of all of them. The v4
  client limits a topic's partitions to 50,000 messages in all, which the controls raise with
  `applications.client.maxTotalReceiverQueueSize`, since it would leave fewer than 1,000 to each of 64 partitions.
- A V5 producer opens its producer on a segment with the first message for it, and a v4 one opens those of every
  partition when it's created, so the V5 one opens them during the warmup.
- A stream consumer's cumulative acknowledgment covers its position in every segment, and a v4 one only the message's
  partition.
- A pod has a V5 consumer per topic, but one v4 multi-topics consumer for all topics. With 3 topics, a pod has 3
  receiving threads and queues. With `byNamespace`, a pod has one queue and `receiveThreads` threads for all of them.
- At 5,000 msg/s, the V5 applications have 600 receiving threads, one for each pod's consumer of a topic, and the
  control's 40 listener threads, 4 for each of 10 clients. With pod restarts, the stream pair has 120 receiving
  threads for its 40 pods, and its control the same 40 listener threads. Most of them wait, but the threads' memory and context
  switches are part of the applications' CPU use. Compare the brokers' there.
- With several threads for a pod, as in the queue pair at the maximum rate, the V5 threads take the messages of all
  segments from one queue, and a v4 listener thread handles the messages of the partitions that it is assigned to. An
  uneven load over the partitions keeps only some of the v4 threads busy.
- A stream consumer connects only to the segments that it is assigned, and a v4 Failover consumer to every partition. The
  stream control at the maximum rate has 64 consumers on its partitions, of which 32 are on standby, and the scalable
  scenario only the 32. The one with pod restarts has 1,920, of which 1,440 are on standby, and the scalable scenario 480.
- A V5 producer collects a segment's batches by entry bucket, and a v4 one with the client's default batching. With one
  entry bucket per segment, both have a batch for each partition or segment, but not the same code for it.
- Both runs draw the devices from the same random sequences, one for each sending thread. A device that waits for its
  previous message is drawn again, and how the threads' messages interleave varies, which both depend on the timing. The
  message streams match statistically, not message by message.
- The V5 client has threads of its own besides the ones that the settings count.
- A client's timer thread wakes up every millisecond, about 0.02 cores for each client, from the client's first timeout
  on. The v4 clients set one when they create a partitioned producer or a multi-topics consumer. A V5 producer sets one
  for each message, unless it has no send timeout, as here, so the workload starts the timers of the V5 gateways'
  clients itself. The V5 applications' clients start theirs when a consumer first connects again or rejects a message,
  as in an application, or from the start with transactions: their CPU use rises by that then.
- The V5 producer counts 1,024 bytes besides the payload against the client's memory limit for each pending message, and
  the v4 one only the payload. With 64 MB and small payloads, the V5 producers may wait for memory at a
  `maxOutstanding` that the v4 ones don't. If so, the pending messages in the gateways' progress stay below
  `maxOutstanding`; raise `gateways.producer.memoryLimitMb` in both.
- The end-to-end latency starts at the message's publish time. The V5 producer sets it after it has chosen the segment
  and waited for that segment's producer, so a wait there isn't in the end-to-end latency. It is in the gateways'
  publish latency, which starts before the client is called: compare that too.

These limits are the workload's, for both clients:

- By default, one thread, `main` in the gateways' container, generates and sends all messages. When it's the limit, the
  scenario measures the client's send path, not the broker: the thread uses close to a whole CPU while the pending
  messages stay below `maxOutstanding`. `docker exec <gateways' container> top -H` shows its CPU use during a run, named
  `java` there; on a host whose CPUs are all busy, the thread also waits for one and uses less. The `cpu-threads.html`
  flame graph of a run with `--extends configs/profile-gateways` shows its share of the samples.
  With `gateways.producer.transactions`, in both modes, the one thread is `gateway-send-0` instead.
  With `gateways.producer.sendThreads` above 1, that many threads, `gateway-send-<n>`, share the work. The gateways are
  divided evenly among them, so each producer is used by one thread only. A device may send through any gateway, as with
  one thread; its order holds since it has at most one message in flight. The rate, the numbers of messages and
  `maxOutstanding` are for all the threads together, and each thread takes the next message as soon as it can, so at the
  maximum rate the gateways of a faster thread send more. The setting can be at most `gateways.count`, `devices.count`
  and `maxOutstanding`. Compare only runs with the same number of threads.
- The checks of the received messages share state between an application's pods: the sequence per device, the counters and
  the latency histogram. When they're the limit, the receiving threads, `<pod>-topic-<n>-receive-<n>` for the V5 client,
  and `pulsar-external-listener-*` for the v4 one and where a V5 pod uses `receiveAsync()`,
  use close to a whole CPU each or wait for each other's locks, and the backlog grows. With
  `--extends configs/profile-applications`, look for `TelemetryConsumer`'s `recordReceipt` and
  `DeviceSequenceTracker.received` in the CPU and off-CPU flame graphs. If throughput grows with more
  receiving or listener threads, the applications were the limit, not the broker.
- A received message is checked for its length, its header and its key, not for the rest of its payload, nor for the
  topic that it was sent to. Corruption in the filler bytes, or a delivery from another of the topics, isn't noticed.
  Neither is a wrong measurement flag, which decides whether a message counts in the latency.
- When an application has received every message, it closes its consumers and then takes its results, which no later
  message changes. Receivers that are still busy after 30 seconds fail the run.

### Stats and layout

With `topicStats.source: metrics`, `topic-stats.csv` has a row for each partition or segment, sealed ones included, and
subscription, from one request of each broker's Prometheus metrics per sample. The admin API, which other scenarios use,
doesn't have a segment's message counters. A value that couldn't be read is empty, and the report and its charts leave out
a sum that lacks one, rather than count it as 0. With `autoScale` or `splits`, a sample in which a topic's layout changed, or couldn't
be read, has nothing of the topic. The broker that answers can have an older layout in its cache for a while after a
split, so the samples just after one can lack the new segments without showing it. With more than 64 topics, a
sample reads at most 64 layouts, of the topics whose segments in the metrics aren't the known ones, and has nothing of a
topic with a new segment until its layout has it.

The report's backlog when the gateways finished is that of the first sample afterwards, up to an interval later, by
which time the applications may have received much of it. The report shows how much later the sample was: compare the
backlogs of two runs only when their samples are about as old.

The sampler and `messages-per-partition.csv` find a partition by its whole name in the metrics' `topic` label. The broker
setting `splitTopicAndPartitionLabelInPrometheus=true`, which splits the name into two labels, isn't supported: the values
would stay empty.

Generating the metrics costs the broker CPU, which grows with the topics, subscriptions and consumers. A scenario and its
control sample equally often, every 5 seconds or, when catching up, every second, and
`topic-stats-sampling.json` and the report show how long the requests took. To measure the cost, compare with runs with
`--set topicStats.source=none`, which have neither the backlog nor the
charts over time; the metrics collection's own scrapes, every 5 seconds too, are turned off with `--no-metrics`.

`scalable-topics.json` has each topic's layout before and after the workloads, its epoch and segments with their entry
buckets, and the segments that each consumer had when the gateways started, which the report's Scalable topics section
shows. The launcher waits up to 20 seconds for the consumers to have their segments, so that the list can be incomplete
when they take longer. A run without `autoScale` whose layout changed otherwise than by its `splits` fails, as does one whose topics exist already.

## Profiling with jonoffcpu

Use the `profile` task for a scenario that profiles a component: `profiling.broker`, `gateways` or `applications`
with `asyncProfilerOptions`. The launcher's `--extends` option adds them to a scenario from the `profile-*` files in
the scenarios' `configs` directory, here the broker's and the gateways' to the high-rate workload:

```bash
./gradlew :tests:performance:launcher:profile \
  --args='--scenario tests/performance/scenarios/iot-telemetry-high-rate.yaml --extends configs/profile-broker --extends configs/profile-gateways'
```

The options are a comma-separated list of [async-profiler's
options](https://github.com/async-profiler/async-profiler/blob/master/docs/ProfilerOptions.md), as the page's "Launch
as agent" column names them. The [jonoffcpu](https://github.com/jonoffcpu/jonoffcpu) agent runs async-profiler with
them, JDK Flight Recorder alongside with `jfrsync` when the component lists JFR configurations or events, as it does
by default, and its kernel-measured off-CPU recording, all at the same time. [Profiling](../../docs/profiling.md)
describes the requirements and the files each recording produces, and [Analyzing
profiles](../../docs/analyzing-profiles.md) how to find what to optimize.

Broker recordings are written under `broker-profile/`, the gateways' under `gateways/` and the applications' under
`applications/`. The launcher owns each recording path so recordings remain inside the run
directory, and rejects options that set `file=`. A component without options isn't profiled. The ordinary `run` task
rejects profiling-enabled YAML rather than silently running without the agent.

The profile files sample CPU every 10 ms and allocations every 2 MB in their component, record the JVM's own events
with JFR's `profile` configuration (see [The JFR configuration](../../docs/profiling.md#the-jfr-configuration)), and
record only intervals where a thread
blocked (`reasons: [blocked]`), not those where it was runnable but waiting for a CPU. It ignores waits under 100 µs
(`minOffCpuMicros: 100`) and records every wait of 10 ms or longer, sampling shorter ones in proportion to their
length (`admission: {policy: proportional, recordAllAboveMicros: 10000}`), which bounds the recording rate by off-CPU
time rather than by context-switch count: a broker run records about 400,000 intervals. For this workload, start with
the run report, `index.html`, the broker's profile report, the off-CPU digest it links to and `cpu-threads.html`: the
five-million-message run sends everything through one topic, so the topic's managed-ledger thread
(`BookKeeperClientWorker-OrderedExecutor-*`) is the serial stage to watch.

After every profiled process exits, the launcher writes a sibling `.measurement.jfr` spanning the gateways'
measurement start through the latest measured-message receipt across all backend applications. The upper boundary
includes the full millisecond containing that receipt. This removes startup, warmup, and shutdown while retaining
the broker and application work needed to deliver every measured message. The complete recording is kept beside it. The
cut recording also retains the one-time JVM, host, recording setting and runtime configuration events needed to
describe the source JVM in JDK Mission Control.

The JFR measurement window and broker-publish-to-listener latency assume synchronized gateway, application and
broker clocks. Containers on one Docker host share its clock. When adapting the tools to multiple hosts,
synchronize their clocks; no clock-skew correction is applied.

The gateways write `gateways-latency.hdr` containing send-to-completion latency for measured messages. Each backend
application writes `application-latency.hdr` containing broker-publish-to-listener latency for measured messages. Warmup
messages are excluded from both histograms. Each application captures its receipt timestamp on listener entry and
records the sample after payload decoding, key validation and the check of the device's sequence, before the
acknowledgment. Only a message's first receipt counts, in the latency and in the first and last receipt of the
application's summary: earlier versions counted those of duplicates too, so the latencies of runs with redeliveries
aren't comparable with theirs. Decoding and validation time do not contribute to the latency value. Use the report tool's `renderHdrHistograms`
Gradle task to plot the publish latency and each application's end-to-end latency by percentile and over time
as SVG and PNG; see [Latency logs](../../docs/run-reports.md#latency-logs) for the command.

## Interpreting a run

A successful run sends the configured message count and reports the same number of unique messages for every
application. It must report zero invalid messages and zero ordering violations. Duplicate deliveries are valid
for Pulsar's at-least-once delivery model and are counted separately so comparisons can detect changes in their
frequency. With `applications.acknowledgmentBatch` or `gateways.producer.transactions`, a duplicate fails the run,
also in mode `plain`. The persisted gateway and application state checks for missing tail messages after all clients stop.

Key_Shared scenarios use the key-based producer batcher, which keeps every batch to one key so the broker can route
all messages for a device through the same Key_Shared hash range; the other subscription types use the default
batcher. Comparing subscription types with batching on therefore also changes the batches, and changing the batcher
changes the ordering contract exercised by the scenario, so neither should be mixed into a performance comparison.

The full topology opens 100 gateway clients and 2,000 application clients, all in the applications' container. Across
30 topics and 20 applications, this creates 60,000 internal topic consumers. The medium-memory configuration gives the
broker a 4 GiB heap and 1 GiB of direct memory to accommodate that topology: the consumers' Key_Shared hash rings hold
about 2 GB of live objects, and with a 2 GiB heap the broker spends its CPU in garbage collection. Keep the memory configuration and the
resolved scenario configuration constant when comparing broker revisions.
