<!--

    Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.

-->

# Run reports

Every run writes a report into its run directory: `README.md`, with an HTML page beside it, `index.html`, whose
links lead to the run's other files: the charts, the latency logs, the container logs and, in a profiled run,
the profile reports and flame graphs.

## Finding the results of a run

The launcher prints the run directory when the run starts, and the run report when it has finished:

```
Run directory: /home/user/pulsar/build/performance/2026-09-26/master/iot-telemetry/09-26-12-00-00
...
Run report: /home/user/pulsar/build/performance/2026-09-26/master/iot-telemetry/09-26-12-00-00/index.html
```

In between, it prints the run's phases and, every 10 seconds, the workload's progress, see
[Progress on the console](running-scenarios.md#progress-on-the-console).

A profiled run also prints the directories of its off-CPU profiles and flame graphs, and its profile reports, before
the run report. Open `index.html` in a browser; its links work there, and lead to everything else the run wrote.
Because the report is the run directory's `index.html` and `README.md`, an HTTP server that serves the reports opens
each run's directory on its report, and so does GitHub for a repository of results.

To find a run later, look it up in the reports hierarchy, by day, git branch, name and start time:

```
<reports root>/<yyyy-MM-dd>/<branch>/<name>/<MM-dd-HH-mm-ss>/
```

The reports root is `build/performance` in the repository, or `performance.reportsDir` when it is set; the name is
the scenario file name without `.yaml`, `output.name` or `--name`.
[Where runs are written](running-scenarios.md#where-runs-are-written) describes each part. The newest run under the
default reports root is:

```bash
ls -dt build/performance/*/*/*/*/ | head -n 1
```

On a machine that runs the tests for others, serve the reports root over HTTP and browse it, see
[Browsing the reports over HTTP](#browsing-the-reports-over-http).

### When a run fails

A run that fails writes no report, unless the failure is found after it's written, as when a pod didn't find a topic of
`behaviors.brokerRestarts.newTopics`, which that report says. The launcher stops the run as soon as the gateways' or the
applications' container exits with an error, prints the failure in one line with its cause from the container's log,
then shuts the cluster down, and the Gradle task fails:

```
00:41:42 The run failed: The applications exited with status 1: IllegalStateException: Cannot restart IoT client, caused by ... (log: .../applications/container.log.txt)
00:41:42 Stack trace: .../launcher.log
```

The same holds while a container starts: it fails the run as soon as it exits, or when it has made no progress for
60 seconds, such as when the applications' JVM runs out of heap while their pods open. Its memory configuration's
`PULSAR_MEM` is then too small for the scenario:

```
06:43:34 The applications have opened 1,703 of 2,000 pods
06:43:36 The run failed: The applications exited with status 3: Terminating due to java.lang.OutOfMemoryError: Java heap space (log: .../applications/container.log.txt)
```

The stack trace is in `launcher.log`. A failure while shutting down, such as stopping a container, is only a warning.
The run directory that the launcher printed at the start still has what the run wrote before it failed:

- `console.log.txt`, what the launcher printed on the console, up to the failure
- `launcher.log`, the log of the launcher, with Testcontainers' log and the Pulsar containers' logs
- `gateways/container.log.txt` and `applications/container.log.txt`, the logs of the workload containers
- `applications/<application>/application-summary.json`, with the application's unique messages, duplicates, ordering
  violations and invalid messages, and `applications/<application>/ordering-violations.txt`, with samples of the
  ordering violations, when the application got as far as its checks
- `topic-stats.csv`, `host-stats.csv`, `host-io.csv` and `container-stats.csv`, sampled until the failure

The applications' container exits with an error when an application found ordering violations or invalid messages, or
didn't receive every message, and the launcher fails a run when an application's state shows that it missed messages
("did not receive every device sequence"). A failed run isn't a valid measurement: find and fix the cause, and run it again.

## Layout of a run directory

```
<MM-dd-HH-mm-ss>/
├── index.html, README.md              the run report, as an HTML page and as Markdown
├── <scenario>.yaml, resolved-config.yaml
├── run-info.json, run-id.txt
├── throughput.svg, backlog.svg, latency-percentiles.svg, latency-timeline.svg,
│   replay.svg, host-temperature.svg, host-frequency.svg    the charts, each also as PNG
├── topic-stats.csv, host-stats.csv    the sampled topic stats and host CPU
├── host-io.csv                        the sampled Docker engine host CPU utilization and disk throughput
├── container-stats.csv, perf-stat.csv each container's CPU use, context switches and CPU counters
├── container-summary.json             the measurement's host and container averages, for scripts and agents
├── gateways/                          the gateways' outputs, and their recordings in a profiled run
├── applications/                      the applications' container log, and their recordings in a profiled run
│   └── <application>/                 one directory per application, named after its subscription,
│                                      such as iot-application-0
├── broker-profile/                    the broker's recordings, flame graphs and profile report (README.md,
│                                      index.html), in a profiled run
├── heap-dumps/                        the heap dumps, when the scenario asks for them, see heap-dumps.md
├── metrics.json                       the run's metrics in VictoriaMetrics and Grafana, see metrics.md
├── grafana-panels/                    panels of Grafana's dashboards over the run, as PNG images
└── coordination/                      the warmup barrier and measurement start markers of the workloads
```

A profiled run adds the recordings, their flame graphs and a profile report to each profiled component's directory,
see [What a profiled run writes](profiling.md#what-a-profiled-run-writes).

## Reading a run report

The report's title names the run's start, the code that it used and the scenario, such as `Pulsar performance test
run 2026-09-26 12:00:00 master 0123456789ab iot-telemetry`: the branch, which a commit that no branch contains
doesn't have, and the commit, with `-dirty` when the checkout had uncommitted changes. The title tells the reports of
different runs and revisions apart, for example in browser tabs. The first paragraph links to the guide to the
performance tests, and a footer below a horizontal line at the end repeats the title, the run ID and that link. The
report has these sections:

- **The settings table**: the scenario, the cluster, the workload, the host's CPU temperature and frequency during
  the measurement, and where, by whom and from which commit the run was made. The host row names the host's CPU,
  cores, hardware threads, memory and operating system, and the Docker engine row the engine's version, CPUs and
  memory, which on macOS are those of Docker Desktop's virtual machine rather than the host's.
- **Network conditions**, in a run with a `network` section: each impairment, when it was applied and removed
  relative to the measurement's start, its queues' packets and drops, and each impaired container's TCP
  retransmissions, see [Network conditions](network-conditions.md#files).
- **Correctness**: the unique messages, duplicates, ordering violations and invalid messages of each application.
  In a valid run, every application received every message the gateways sent, warmup included, with no ordering
  violations or invalid messages. Duplicates are valid in Pulsar's at-least-once delivery, and are counted so that
  runs can be compared.
- **Slow messages**, with `applications.slowMessageMillis`: how many measured messages with at least that
  end-to-end latency each application received, duplicates aside, and how many of them its `slow-messages.csv` lists.
- **Throughput**: the gateways' throughput, the delivered throughput until the slowest application received the last
  message, the measurement's duration and how long the applications were still receiving after the gateways finished.
- **Catch-up**, when applications join after the measurement starts (`applications.joinSeconds`): each late
  application's join time, its subscription's backlog then, how long it took to catch up, its catch-up rate and when it
  received its last message. With partitions or segments, each of them has to catch up: `application-summary.json` counts
  them (`catchUpTopics`), and those that did (`caughtUpTopics`, the first at `firstCaughtUpEpochMs`, 0 for none). An
  application that didn't catch up shows its rate until its last message instead. When
  applications join later, the Throughput section's delivered throughput is mostly the last one's. The backlog chart
  shows each subscription's backlog building up until its application joins and falling as it catches up. A late
  application's end-to-end latency includes the time its messages waited in the backlog, so its lines dominate the
  Latency section's charts. Applications that skipped messages before they joined (`applications.skipMessages`) show
  how many.
- **Offloading**, in a run that offloads to tiered storage ([`offload`](offloading.md)): the topics' ledgers and how
  many of them the brokers had offloaded when the late applications joined and at the run's end, and with
  `offload.logRequests` the reads of offloaded data that the storage served.
- **Seeks**, with an `offload.seeks` section: the latencies of the launcher's seeks to random publish times and of reading the
  message at each, and with the storage's request log the reads of offloaded data per seek.
- **Join preparation**, when the launcher skipped messages, reset subscriptions by timestamp or unloaded the topics
  before the late applications joined: how long each took, and with the storage's request log the reads of offloaded
  data during the resets.
- **Latency**: the publish latency (send to acknowledgment) and each application's end-to-end latency (publish to
  consume) at percentiles from p50 to the maximum, with charts by percentile and over time.
- **Remote applications**, in a run with a remote cluster
  ([Geo-replication](network-conditions.md#geo-replication)): the remote applications' correctness, as in the
  Correctness section, and their end-to-end latency, which includes the replication, with the remote cluster's files.
- **Backlog and rates**: each subscription's backlog and the per-second rates, sampled from the broker's topic
  stats once per second, or every topics / 100 seconds with more than 100 topics, while the gateways publish and the applications receive. A sampled maximum is not the exact peak
  between samples. When a subscription had entries in its replay queue, such as Key_Shared messages held back for a
  consumer without permits, the section also shows the replay queues. The broker counts the backlog and the replay
  queue in entries, not messages: a batch counts once, however many messages it has.
- **Host**: the CPU temperature, frequency and thermal throttling at the start and during the measurement, with
  their charts in a collapsed section; a chart whose values the host doesn't provide is left out. The report says so
  in bold when the CPU throttled during the measurement, and that throttling is unknown when the host has no thermal
  throttle counters. A host that isn't Linux isn't sampled.
- **Metrics**, when the run collected them: the scrape interval, the run's `cluster` label in VictoriaMetrics, links to
  the run on Grafana's dashboards, and panels of the dashboards over the run with its events marked, each linking to
  the panel in Grafana, see [Metrics](metrics.md).
- **Heap dumps**, when the scenario asked for them: each dump, with the heap usage before it and its size, see
  [Heap dumps](heap-dumps.md).

A profiled run's report has a Profiles section, which links each profile's reports directly: its jonoffcpu report
(off-CPU summary), which is the off-CPU digest, its profile report, and its blocked time, CPU and allocation flame
graphs, see
[Profiling](profiling.md#what-a-profiled-run-writes).
Every Markdown report the launcher writes, including the profile reports and the off-CPU digests, has an HTML page
beside it, rendered with [commonmark-java](https://github.com/commonmark/commonmark-java).

## Files of a run

| File | Contents |
|---|---|
| `README.md`, `index.html` | The run report, as Markdown and as its HTML page, with links to the run's other files. The names make HTTP servers and GitHub open a run's directory on its report |
| `<scenario>.yaml`, `resolved-config.yaml` | The scenario file as written, and the scenario with its inheritance and environment overrides applied, which the workloads read |
| `run-info.json` | The run's start, host, user, project directory, git branch, whether the HEAD was detached, the commit, whether the checkout had uncommitted changes, and the Pulsar version, with the keys of `pulsar-version.properties` where they match. The launcher collects them itself, from git and `gradle.properties` in the checkout it runs from. The `host.*` keys have the host's CPU model, sockets, cores, hardware threads, memory and operating system, from a JDK Flight Recorder recording of the launcher's JVM that is stopped right away, so that they are there on every operating system, and the `docker.*` keys the Docker engine's version, CPUs, memory, operating system, kernel and architecture. When the cluster ran a released Pulsar, `cluster.pulsarImage` and `cluster.version` name its image and the version that the brokers reported, see [Comparing with a released Pulsar](comparing-revisions.md#comparing-with-a-released-pulsar) |
| `run-id.txt` | The ID that correlates the gateways and the applications of the run |
| `metrics.json` | The run's metrics in VictoriaMetrics and Grafana: its `cluster` label and selector, the scrape interval, the time range, the jobs, the events, and the URLs, credentials and data source to query them with, see [metrics.json](metrics.md#metricsjson) |
| `grafana-panels/*.png` | Panels of Grafana's dashboards over the run, which the report shows, see [Panels in the run report](metrics.md#panels-in-the-run-report) |
| `console.log.txt` | What the launcher printed on the console, from the run directory to the run report, or to the failure. Every run keeps it |
| `launcher.log` | The launcher's log: Testcontainers' log and the Pulsar containers' logs, which stay off the console. It is written during the run, and a successful run deletes it at the end, since the containers' logs make it large, unless `--keep-launcher-log` or `-Pperformance.keepLauncherLog` keeps it; a failed run keeps it, and so does a run whose applications received duplicates, ordering violations or invalid messages |
| `throughput.svg`, `.png` | Messages published and dispatched per second over the run, warmup included and the gateways' finish marked. A cool-down wait of 10 s or more before the measurement is cut out of the time axis |
| `backlog.svg`, `.png` | Each subscription's backlog over the run, on the same time axis |
| `replay.svg`, `.png` | The entries in each subscription's replay queue over the run, on the same time axis, when a subscription had any |
| `latency-percentiles.svg`, `.png` | Latency by percentile, as HistogramLogAnalyzer plots it: publish and each application's end to end, on an axis that spreads the tail (90 %, 99 %, 99.9 %, …) |
| `latency-timeline.svg`, `.png` | The maximum latency of each logged interval over the run, publish and per application |
| `host-temperature.svg`, `.png`, `host-frequency.svg`, `.png` | The CPU package and hottest core temperature, and the mean and lowest core frequency, over the run |
| `topic-stats.csv` | The broker's topic stats sampled once per second, or every topics / 100 seconds with more than 100 topics: backlog, message counters and entries in replay per subscription. With scalable topics, those of each segment, from the brokers' metrics; an empty value couldn't be sampled |
| `scalable-topics.json` | With scalable topics, each topic's layout epoch and segments before and after the workloads, the segments' entry buckets and each consumer's segments, see [Scalable topics](../scenarios/docs/iot-telemetry.md#scalable-topics) |
| `segment-splits.json` | With `topics.scalable.splits`, each split: the topic, the segment, its new segments, when the launcher sent the request and had the answer, and the round. A merge has an entry for each of its two old segments. The report's Splits and merges section has a row for each round, and one for each round and application with the time until the new segments' first messages |
| `broker-restarts.json`, `broker-stop-<n>.log.txt` | With `behaviors.brokerRestarts`, each broker's restart, with its times, bundles and the longest times without a message, and what the supervisor and the broker logged during the n-th stop. `broker-supervisor.conf` is the supervisor's settings that the run used |
| `new-topics.json` | With `behaviors.brokerRestarts.newTopics`, each topic that the launcher added, the restarts before it, and the milliseconds from its creation until the last pod's consumer connected, or the pods that weren't seen on it and whether stats were lacking |
| `metadata-store.json` | With `cluster.metadataStore: oxia`, Oxia's image, version, revision, shards and write-ahead log syncing, and the disk use of its database and write-ahead log at the workloads' start and end |
| `metadata-operations.csv` | With `topicStats.source: metrics`, all the brokers' gets, puts and deletes in their metadata stores, the configuration metadata store included, since they started, and the puts and deletes that failed; other operations, such as range scans, aren't counted. One row per sample, with the times when its requests started and ended. The columns are `startEpochMillis`, `endEpochMillis`, `gets`, `puts`, `deletes`, `failedPuts` and `failedDeletes` |
| `messages-per-partition.csv` | With `topicStats.source: metrics`, the messages published to each partition or segment, warmup included, from the brokers' counters after the run. An empty count is unknown. Not with `behaviors.brokerRestarts`, since a broker's counters begin anew with its restart |
| `topic-stats-sampling.json` | With `topicStats.source: metrics`, the sampling's interval, samples and failed requests, and the mean and largest time and the mean size of a sample |
| `offload-storage.log.txt` | In a run that offloads to tiered storage, the storage's log, with every request when `offload.logRequests` is set, see [Offloading](offloading.md) |
| `seeks.csv` | With an `offload.seeks` section, each seek to a random publish time: its topic, publish time, how long the reset and the read of the message took, and the position, see [Random seeks](offloading.md#random-seeks) |
| `join-preparation.csv` | When the launcher prepared the late applications' join, each skip, reset and unload, and how long it took, see [Offloading](offloading.md) |
| `offload-status.csv` | In a run that offloads to tiered storage, each topic's ledgers, offloaded ledgers and offloaded bytes when the late applications joined and at the run's end, see [Offloading](offloading.md) |
| `tls/` | With `cluster.tls`, the run's CA certificate (`ca.cert.pem`), and the brokers' certificate and key that it signed (`broker.cert.pem`, `broker.key-pk8.pem`), which the brokers and the workloads mount, see [TLS](../scenarios/README.md#tls) |
| `jwt/` | With `cluster.jwt`, the run's keys (`public.key` and `private.key`, or `secret.key`) and the tokens of the `admin` and `iot-workload` roles (`<role>.token`), which the brokers and the workloads mount, see [JWT authentication](../scenarios/README.md#jwt-authentication) |
| `host-stats.csv` | The launcher's host's CPU sampled once per second from Linux's sysfs files: package and hottest core temperature, mean and lowest core frequency, the kernel's thermal throttle counters and the fastest fan |
| `host-io.csv` | The Docker engine host's CPU utilization and disk throughput sampled once per second from Linux's `/proc/stat` and `/proc/diskstats`: the busy and I/O-wait share of all CPUs, and each physical disk's read and write MB/s and busy share. It shows whether a run is limited by the host's CPUs or its storage, which the bookies share. When the engine runs in a Linux VM, such as Docker Desktop's or OrbStack's on macOS, the files are read in the VM through the privileged perf stat sidecar, so the numbers describe the VM; the launcher compares the kernels' boot IDs to tell. Without the sidecar (`--no-perf-stat`) the launcher reads its own host's files |
| `container-stats.csv` | Each container's CPU use and context switches, once per second: the CPUs it used, from its cgroup's `cpu.stat`, and its threads' voluntary and involuntary context switches per second, from `/proc/<tid>/status`. A voluntary switch is a thread that blocked or waited for work; an involuntary one a thread that the scheduler preempted, which grows when the host's CPUs are saturated. Read from the host's files on a Linux host, and through the perf sidecar in the Docker engine's VM elsewhere; the run report's Containers section summarizes the measurement |
| `perf-stat.csv` | Each container's exact `perf stat` counts per second, by cgroup: CPU time (task-clock, in ms), context switches, CPU migrations, page faults, cycles, instructions, last-level cache references and misses, L1 data cache load misses and branch misses. The Containers section derives the clock rate, the instructions per cycle (IPC), and the cache and branch misses per thousand instructions (MPKI) from them. A privileged sidecar container, built from Alpine's `perf` package and running in the Docker engine's host's PID and cgroup namespaces, counts them; it works on a Linux host and in the Linux VM of Docker Desktop or OrbStack, on x86-64 and arm64, and `--no-perf-stat` turns it off. A count that the CPU or the VM doesn't provide is empty |
| `container-summary.json` | The measurement's averages of the Containers section as JSON, for scripts and agents: `measurement` (start, end, messages), `host` (the averages of `host-io.csv`'s columns), `containers.<name>` and `allContainers` (CPUs, CPU seconds per million messages in the measurement, `cpuSecondsPerMillionMessages`; from the measurement's start to the later of its end, when the gateways have finished, and the slowest application's last receipt of a measured message, `cpuSecondsPerMillionMessagesUntilLastReceipt`, which is left out when the samples of a container don't cover the time; with `applications.acknowledgmentBatch`, to the later of its end and the last commit, `cpuSecondsPerMillionMessagesUntilLastCommit`; voluntary and involuntary switches per second, each perf count per second, `ghz`, `instructionsPerCycle`, `llcMissesPerKiloInstructions`, `llcMissPercent`, `l1dMissesPerKiloInstructions`, `branchMissesPerKiloInstructions`). A value that isn't available is left out |
| `gateways/gateways-summary.json` | The gateways' counts and throughput, and the epoch-millisecond boundaries of the measurement |
| `gateways/gateways-latency.hdr`, `.hgrm` | The publish latency log, and its percentile distribution in milliseconds, see [Latency logs](#latency-logs) |
| `gateways/gateways-state.bin` | The gateways' next sequence number for each device. The launcher compares it with each application's `application-state.bin` and fails the run when they differ, which catches messages missing at the end, where no gap shows |
| `applications/<application>/application-summary.json` | The application's unique messages, duplicates, ordering violations and invalid messages, and its first and last measured-message receipt. Of the duplicates of a device's latest message, `redeliveredDuplicates` had the same message ID, a redelivery, and `republishedDuplicates` another one: the broker persisted the message twice, which deduplication should prevent. Its join setting (`joinSeconds`), and for an application that joined after the measurement started, its join time (`joinEpochMs`), when its last pod was open (`openedEpochMs`, 0 if it wasn't), whether the run can tell when it caught up (`tracksCatchUp`, false with `topics.scalable.splits`), when it caught up (`caughtUpEpochMs`) within `caughtUpLatencyMillis`, and its received messages then (`messagesWhenCaughtUp`); `skippedMessages`, the messages it doesn't expect because the launcher skipped them or reset its subscription past them before it joined; `joinEpochMs` is 0 for an application that joined at the start, and `caughtUpEpochMs` and `messagesWhenCaughtUp` are 0 for one that didn't catch up; with `applications.acknowledgmentBatch`, `acknowledgmentBatch` has the committed messages, and the measured batches' sizes and latencies; `podRestarts` has the pods that `behaviors.podRestarts` closed and opened again, those that its schedule asked for, and the longest close and open |
| `applications/<application>/pod-restarts.csv` | Each restarted pod: when its scheduled round was due, when it was closed, its index in the application, and how long closing it and opening it again took. Only with restarts |
| `applications/<application>/delivery-gaps.csv`, `source-receipts.csv` | With `applications.deliveryGapMillis`, each time without a measured message from a topic, partition or segment, with the pods before and after it, and the first and the last measured message of each |
| `applications/<application>/slow-messages.csv` | With `applications.slowMessageMillis`, the measured messages with at least that end-to-end latency: the topic, partition or segment, the pod, the latency and the time of the receipt. At most the first 100,000 that an application recorded. In the summary, `slowMessages` has the threshold (`thresholdMillis`), the number of all of them (`messages`) and of those in the file (`listed`) |
| `applications/<application>/segment-receipts.csv` | With `topics.scalable.splits`, the measured messages that the application received from each segment, and when the first and the last one arrived, redeliveries aside |
| `applications/<application>/republished-segments.csv` | With `topics.scalable.splits`, how many further copies of messages that were stored more than once the application received, by the segments of the copies |
| `applications/<application>/pod-crash.csv` | With `behaviors.podCrash`, when each topic, partition or segment that the crashed pod had delivered a message to another pod, and to the same one; empty for never |
| `applications/<application>/source-gaps.csv` | With `behaviors.brokerRestarts`, for each partition or segment, when the first measured message arrived and the milliseconds between those after it, redeliveries aside |
| `applications/<application>/application-latency.hdr`, `.hgrm` | The application's end-to-end latency log, and its percentile distribution in milliseconds |
| `applications/<application>/healthy-latency.hdr`, `redelivery-delay.hdr` | With `behaviors.processingFailures`, the latency of the measured messages that never fail, and with `retry: negativeAck`, the time from each negative acknowledgment to the message's next delivery |
| `applications/<application>/application-state.bin` | The application's next expected sequence number for each device |
| `applications/<application>/ordering-violations.txt` | Samples of the ordering violations, with the message ID, topic, receiving thread, redelivery count and receipt time, and the receipts of the messages that came late (`recovered=`); empty in a valid run |
| `applications/<application>/delivery-details.csv` | Up to 100 duplicates and messages out of order, when there were any, among the earliest ones but with several threads not always the very first, with the topic or segment, device and redelivery count, which is empty when two pods received a message at once and the count is only known of the first delivery. `outcome` is what the pod of the first delivery had done when the second one came: `WENT_ON`, `CRASHED` or `CLOSED_LATER` after it had called the client to acknowledge it, `CLOSING` when that call ended after the pod had begun to close, `ACKNOWLEDGING` when the call was still going on or had failed, `ACKNOWLEDGED_LATER`, `NEVER` or `UNKNOWN`. Then for both deliveries, of the same message or for one out of order the device's last one before it: sequence number, message ID (ledger, entry, partition and batch index), pod, and when it was received, the call to acknowledge it began and returned, and the pod began to close or crashed. The client doesn't tell whether an acknowledgment succeeded. With the v4 client, only the second delivery's receipt is known; with scalable topics, the first one is looked for among each receiving thread's last 16 to 8,192, depending on their number |
| `applications/<application>/republished-duplicates.txt` | Samples of the republished duplicates, with the device, its sequence number and the second message ID, topic, receiving thread, redelivery count and receipt time, when there were any |
| `network-summary.json`, `network-events.jsonl` | In a run with a `network` section, each impairment's settings, status and counters, and every event as it happened, see [Network conditions](network-conditions.md#files) |
| `gateways/pulsar-client.log.txt`, `applications/pulsar-client.log.txt` | The Pulsar client's log in the workloads, at the level of `PULSAR_CLIENT_LOG_LEVEL`, `warn` by default, when it logged anything |
| `remote-applications/`, `remote-topic-stats.csv`, `replication-stats.csv`, `resolved-config-remote-applications.yaml` | In a run with a remote cluster, the remote applications' outputs, laid out as in `applications/`, the remote topics' stats, the replicators' stats and the remote applications' configuration, see [Geo-replication](network-conditions.md#geo-replication) |
| `gateways/container.log.txt`, `applications/container.log.txt` | The container's log, named `.txt` so that HTTP servers show it as text |
| `coordination/` | The markers with which the applications tell the gateways that they received a warmup round, and the gateways' measurement start, from which the applications that join later count their join time |

## Latency logs

Every IoT run writes `gateways/gateways-latency.hdr` with the send-completion latency of the successfully sent
measured messages, and one `applications/<application>/application-latency.hdr` per application with the
broker-publish-to-listener latency of the measured messages. Both use microseconds internally and three significant
digits. Warmup messages are tagged in the payload and excluded. Each application captures its timestamp on listener
entry and records the sample after payload decoding, key validation and the check of the device's sequence, before the
acknowledgment. Decoding and validation time are excluded from the latency. Only a message's first receipt counts, not
that of a duplicate, which earlier versions counted too.

The run report plots these logs as HistogramLogAnalyzer does, with [XChart](https://knowm.org/open-source/xchart/):
the latency by percentile and the maximum latency of each logged interval, with the publish latency and each
application's end-to-end latency as separate lines. The applications consume independently, so their latencies are
never merged. To plot them again for a run directory:

```bash
./gradlew :tests:performance:report-tool:renderHdrHistograms \
  --args='--run-directory <run directory>'
```

The outputs are `latency-percentiles.svg` and `latency-timeline.svg` in the run directory, each with a PNG beside
it; `--output-prefix /path/to/name` changes them. The `.hdr` interval logs also open in
[HistogramLogAnalyzer](https://github.com/HdrHistogram/HistogramLogAnalyzer), and the `.hgrm` percentile
distributions in HdrHistogram's [plotFiles.html](https://hdrhistogram.github.io/HdrHistogram/plotFiles.html), for
interactive comparisons across runs.

The broker-publish-to-listener latency assumes that the gateways', the applications' and the broker's clocks agree, as
they do for containers on the same Docker host.

## Browsing the reports over HTTP

The reports are static files, so any HTTP server can serve the reports root, and its directory listings lead
through days, branches and names to the runs. The `serveReports` task serves the reports root, which is
`performance.reportsDir` or else `build/performance`, and shows the YAML, CSV, HDR latency logs, collapsed stacks,
logs and Markdown of a run as text rather than as downloads:

```bash
./gradlew :tests:performance:report-tool:serveReports
```

Then open <http://127.0.0.1:8000/> and follow the listings to a run: a run's directory opens its report, from which
the profile reports, digests and flame graphs are linked. The server reads the files as they are requested, so new
runs appear without restarting it. Stop it with Ctrl+C.

It binds to the loopback interface on port 8000 by default, so that it isn't reachable from the network. These
Gradle properties change where it listens, on the command line with `-P` or in `~/.gradle/gradle.properties`:

| Property | Default |
|---|---|
| `performance.reportsServer.bindAddress` | `127.0.0.1` |
| `performance.reportsServer.port` | `8000` |
| `performance.reportsServer.baseUrl` | `http://<bind address>:<port>/` |

`performance.reportsServer.bindAddress=0.0.0.0` makes the server available on the network, at the machine's host name or
IP address. The server has no authentication, so do that only on a trusted network.

The launcher prints the URL of each report on the server, the run report's as `Run report URL:` and each profile
report's as `Profile report URL:`, so that a report on another machine opens with a click in the terminal. The URL is
the base URL with the report's path in the reports root appended, without a directory's `index.html`, which the server
opens for the directory. `performance.reportsServer.baseUrl` sets the base URL, such as `http://192.168.1.123:8000/`
for a server that you reach at that address; without it, it is `http://<bind address>:<port>/`, and with the bind
address `0.0.0.0` the address of the first network interface, in the order that the operating system numbers them,
that is up and has an IPv4 address other than a loopback or link-local one. Set `performance.reportsServer.baseUrl`
on a host with several interfaces, such as Docker's or a VPN's, when that address isn't the one that you reach it at,
or when you reach the server through an SSH tunnel or a proxy. `serveReports` prints the same base URL when it starts.
A run written with `--output` outside the reports root has no URL.

When the framework runs on a separate machine, start the server there. It's reachable from your own machine
only when `performance.reportsServer.bindAddress` is set as above, in that machine's `~/.gradle/gradle.properties` or
with `-P`, or through an SSH tunnel with the default address. The tunnel forwards local ports to those loopback
addresses over the encrypted SSH connection. This one forwards the reports server, and Grafana and VictoriaMetrics of
the [metrics stack](metrics.md), which also listen on the loopback address by default:

```bash
# On your own machine
ssh -N -L 8000:127.0.0.1:8000 -L 3000:127.0.0.1:3000 -L 8428:127.0.0.1:8428 perf-host
```

Then open <http://127.0.0.1:8000/> for the reports and <http://127.0.0.1:3000/> for Grafana on your own machine, and
VictoriaMetrics' web UI, vmui, at <http://127.0.0.1:8428/vmui/?#/metrics> to browse the metrics or at
<http://127.0.0.1:8428/vmui> for PromQL queries. The URLs that the launcher prints, such as
`Run report URL:` and `Metrics in Grafana:`, open through the tunnel too, since they use the same addresses.

To open the tunnel with `ssh perf-host-pulsar-perf`, add a host to `~/.ssh/config` on your own machine:

```
Host perf-host-pulsar-perf
    HostName perf-host
    # Only forward the ports, without a remote shell, as -N does (OpenSSH 8.7 or later)
    SessionType none
    # Fail instead of running without a tunnel when a local port is already in use
    ExitOnForwardFailure yes
    LocalForward 8000 127.0.0.1:8000
    LocalForward 3000 127.0.0.1:3000
    LocalForward 8428 127.0.0.1:8428
```

`ssh perf-host-pulsar-perf` keeps the tunnel open until you stop it with Ctrl-C, and `ssh perf-host` still opens a
shell as before.

The tunnel prints nothing while it works. It prints a line only when something fails:

- When a service isn't running on the remote machine, such as Grafana while the metrics stack is down, the browser's
  request fails, and ssh prints a line such as `channel 3: open failed: connect failed: Connection refused` for each
  connection it couldn't forward.
- When a local port is already in use on your own machine, such as by another tunnel or a local Grafana, ssh prints
  `bind [127.0.0.1]:3000: Address already in use`. When it can't listen on the port at all, it also prints `Could not
  request local forwarding.`, and with `ExitOnForwardFailure yes` it exits instead of running without that port.

Add `-v` to see the forwarding itself: `ssh -v perf-host-pulsar-perf`, or `ssh -v -N -L …`, logs each forwarded port
when the tunnel starts, as `debug1: Local connections to LOCALHOST:8000 forwarded to remote address 127.0.0.1:8000`,
and each connection through it, as `debug1: Connection to port 8000 forwarding to 127.0.0.1 port 8000 requested.`,
together with ssh's other debug messages.

[`serve-reports.py`](../serve-reports.py) does the same with Python's built-in server, without Gradle:
`tests/performance/serve-reports.py [directory] [--bind <address>] [--port <port>]`. It reads
`performance.reportsDir` from `~/.gradle/gradle.properties` when no directory is given.
