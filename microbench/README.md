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

# Microbenchmarks for Apache Pulsar

This module contains [JMH](https://github.com/openjdk/jmh) microbenchmarks for Apache Pulsar, for questions about
the performance of a single class or method, such as what a method, a data structure or a codec costs. JMH handles
warm-up, dead-code elimination and measurement, which hand-written timing code gets wrong, so a benchmark is the
strongest evidence for a small, self-contained optimization.
[The Pulsar Performance Testing Framework](../tests/performance/README.md) covers end-to-end scenarios that run a Pulsar cluster, and profiling and analysis.

> **Run benchmarks on Linux x86_64 when the numbers matter.** That is Pulsar's most common deployment
> target, and results from elsewhere do not carry over. `System.nanoTime()` is far more expensive on
> macOS than on Linux, which skews the results in some cases — JMH's own measurement loop pays that
> cost on every invocation. async-profiler also supports only some of its sampling engines on macOS,
> so `-prof async` is less reliable there. Benchmarking on macOS or arm64 is fine while iterating —
> just confirm the result on Linux x86_64 before drawing a conclusion from it.

## Getting consistent results

Results vary between runs when the CPU changes its frequency: turbo frequencies depend on the temperature and the
power budget of the CPU, and power management changes CPU and device settings while the benchmarks run. On Linux,
[the performance testing environment setup](../tests/performance/environment/README.md) configures the host for
consistent results, with turbo disabled so that the CPU runs at a fixed frequency, and restores power saving
afterwards.

## Running the benchmarks

The benchmarks are written using [JMH](http://openjdk.java.net/projects/code-tools/jmh/). To compile & run the benchmarks, use the following command:

```bash
# Compile everything including the shaded microbenchmarks jar
./gradlew :microbench:shadowJar

# run the benchmarks using the standalone shaded jar in any environment
java -jar microbench/build/libs/microbench-*-benchmarks.jar
```

### Running specific benchmarks

Display help:

```shell
java -jar microbench/build/libs/microbench-*-benchmarks.jar -h
```

Listing all benchmarks:

```shell
java -jar microbench/build/libs/microbench-*-benchmarks.jar -l
```

Running specific benchmarks:

```shell
java -jar microbench/build/libs/microbench-*-benchmarks.jar ".*BenchmarkName.*"
```

`ManagedLedgerTrimScanBenchmark` compares the original full offload-deletion scan and `List.contains`
checks with a policy guard and a scan after the ordinary deletion prefix. It uses the managed-ledger
`ConcurrentSkipListMap` and real ledger metadata, including gaps in ledger IDs and a mix of complete,
incomplete, recent, and already-deleted offloads. Parameters cover 1,000/10,000 ledgers, 0%/50% ordinary
deletion candidates, and absent, null-lag, negative-lag, zero-lag, and positive-lag policies. Setup checks
that both algorithms select the same ordered candidates. This measures scan and membership costs with
result-list allocation; it excludes retention checks, locks, worker scheduling, metadata updates, and
BookKeeper deletion, so results are not full trim or broker latency. For a focused run with allocation data:

```shell
java -jar microbench/build/libs/microbench-*-benchmarks.jar ManagedLedgerTrimScanBenchmark \
  -p ledgerCount=10000 -p ordinaryDeletionPercent=0,50 -p policy=ABSENT,POSITIVE_LAG -prof gc
```

`IndexedInMemoryDelayedDeliveryTrackerBenchmark` measures position lookups (half hits, half misses) across
1,000 or 100,000 delayed messages, plus adding and draining the same workload across multiple ledgers
and delivery-time buckets. The `replayDuringRewind` parameter also covers positions already handed
to replay but still hidden from a rewound normal read. These are index costs, excluding storage reads
and broker dispatch.
For a focused run with allocation measurements:

```shell
java -jar microbench/build/libs/microbench-*-benchmarks.jar IndexedInMemoryDelayedDeliveryTrackerBenchmark -prof gc
```

Running specific benchmarks with machine-readable output and saving the output to a file:

```shell
ts=$(date +%s)
java -jar microbench/build/libs/microbench-*-benchmarks.jar -rf json -rff jmh-result-$ts.json ".*BenchmarkName.*" | tee jmh-result-$ts.txt
```

The `jmh-result-*.json` file can be used to visualize the results using [JMH Visualizer](https://jmh.morethan.io/).

Checking what benchmarks match the pattern:

```shell
java -jar microbench/build/libs/microbench-*-benchmarks.jar ".*BenchmarkName.*" -lp
```

Profiling benchmarks with [async-profiler](https://github.com/async-profiler/async-profiler):

Set `LIBASYNCPROFILER_PATH` to the path of the async-profiler library.

Corretto JDK ships with async-profiler (asprof binary and libasyncProfiler dynamic library)

```shell
LIBASYNCPROFILER_PATH=$(ls $JAVA_HOME/lib/libasyncProfiler.*)
```

Alternatively, download async-profiler from https://github.com/async-profiler/async-profiler/releases and install to ~/async-profiler directory.

Mac OS example:

```shell
LIBASYNCPROFILER_PATH=$HOME/async-profiler/lib/libasyncProfiler.dylib
```

Linux example:

```shell
LIBASYNCPROFILER_PATH=$HOME/async-profiler/lib/libasyncProfiler.so
```

Then run the benchmarks with the `-prof` argument:
```shell
java -jar microbench/build/libs/microbench-*-benchmarks.jar -prof async:libPath=$LIBASYNCPROFILER_PATH\;output=flamegraph\;dir=profile-results ".*BenchmarkName.*"
```

The default value for `event` is `cpu`, which is a request for the best available [CPU sampling engine](https://github.com/async-profiler/async-profiler/blob/master/docs/CpuSamplingEngines.md#summary) rather than a specific one, so what it resolves to depends on the platform. If the profiler fails to start, add `\;event=itimer` to the `-prof` argument: `itimer` is available everywhere.

It's possible to add options to the async-profiler that aren't supported by the JMH async-profiler plugin. This can be done by adding `rawCommand` option to the `-prof` argument. This example shows how to add `all` (new in Async Profiler 4.1), `jfrsync` (record JFR events such as garbage collection) and `cstack=vmx` options.

```shell
java -jar microbench/build/libs/microbench-*-benchmarks.jar -prof async:libPath=$LIBASYNCPROFILER_PATH\;output=jfr\;dir=profile-results\;rawCommand=all,jfrsync,cstack=vmx ".*BenchmarkName.*"
```

Outside Linux this particular command needs `\;event=itimer` as well. `all` turns on wall clock
profiling, and where the `cpu` engine falls back to the wall clock engine the profiler refuses to
start with `Cannot start wall clock with the selected event`, which shows up as a `<failure>` on the
first warmup iteration and an empty result directory.

### Turning a JFR recording into flame graphs

`output=jfr` writes one recording per benchmark, into a directory named after the benchmark under
`dir=`. The `jfrFlamegraphs` Gradle task renders each recording into every view at once — point it at
the whole output directory and it finds the recordings inside:

```shell
./gradlew jfrFlamegraphs -Pjfr=profile-results
```

Each recording gets a directory beside it named after the file without its extension plus a
`-flamegraphs` suffix, holding `cpu`, `wall`, `alloc` and `lock`, each rendered merged
(`cpu.html`), split per thread (`cpu_threads.html`) and grouped into async-profiler's categories
(`cpu_classify.html`). A view whose event the recording does not contain is skipped.

The `.jfr` can also be opened in [Eclipse Mission Control](https://adoptium.net/jmc) or IntelliJ
IDEA, or analyzed by an AI agent.
[The Pulsar Performance Testing Framework](../tests/performance/README.md) leads to the analysis workflow and its tools.

### Retained heap of the in-memory delayed trackers

The default `InMemoryDelayedDeliveryTrackerFactory` keeps only the delivery-time map and rebuilds it
when the cursor rewinds. Set `delayedDeliveryTrackerFactoryClassName` to
`org.apache.pulsar.broker.delayed.IndexedInMemoryDelayedDeliveryTrackerFactory` to retain a separate
position index and skip those storage reads. This optional implementation uses more heap, especially
when positions are sparse or spread across many ledgers.

`tools/DelayedDeliveryTrackerMemoryUsage.java` measures the tracker instance and the reachable
objects in its owned message maps and counters. It includes bitmap/container, map, lock and array
objects, unlike the bitmap serialized-size estimate exposed by `getBufferMemoryUsage()`. Shared
broker infrastructure (dispatcher, clock, timer and logging) and temporary returned replay batches
are excluded. Results describe retained tracking state, not total broker heap or allocation rate.

Build the benchmarks jar, supply a separate JOL Core 0.17 jar, and run on Linux x86_64:

```shell
./gradlew :microbench:shadowJar
# Set BENCHMARK_JAR and JOL_JAR to the corresponding local jar paths.
mkdir -p /tmp/pulsar-delayed-heap
javac -cp "$BENCHMARK_JAR:$JOL_JAR" -d /tmp/pulsar-delayed-heap \
  microbench/tools/DelayedDeliveryTrackerMemoryUsage.java
java -Xmx2g -XX:+UseCompressedOops -XX:+UseCompressedClassPointers -XX:ObjectAlignmentInBytes=8 \
  -Djdk.attach.allowAttachSelf=true -XX:+EnableDynamicAgentLoading \
  -cp "/tmp/pulsar-delayed-heap:$BENCHMARK_JAR:$JOL_JAR" \
  org.apache.pulsar.broker.delayed.DelayedDeliveryTrackerMemoryUsage 100000
```

JOL is an external analysis tool; it is not added to the broker or benchmark runtime dependencies.
The CSV compares dense entry IDs, IDs spaced 65,536 apart, and one message per ledger. The sparse
case uses at most 50,000 messages per ledger (two ledgers for 100,000 messages), since the 32-bit
Roaring bitmap cannot hold 100,000 distinct containers in a single ledger. It samples
rewind state before replay and after 25%, 50%, 75% and 100% have been handed to replay, followed by
cursor catch-up. The largest sample is a retained-state high-water mark; it does not include
transient allocations between samples. Use JMH `-prof gc` separately to measure allocation rate.

For 100,000 messages in one delivery-time bucket, an example run with JOL 0.17 and Temurin
21.0.13.1 on Linux x86_64 (compressed references, 8-byte object alignment, flags above) produced:

| Layout | Default pending bytes | Indexed pending bytes | Indexed max sampled rewind bytes | Indexed caught-up bytes |
| --- | ---: | ---: | ---: | ---: |
| Dense, one ledger | 17,424 | 35,072 | 43,600 | 1,360 |
| Sparse, two ledgers | 5,456,184 | 10,912,552 | 10,912,688 | 1,360 |
| One message per ledger | 26,400,744 | 51,947,096 | 51,947,232 | 3,146,704 |

The sparse and many-ledger cases report only 1,000,000 serialized bitmap bytes for the default
tracker and 2,000,000 for the indexed tracker while pending, illustrating the overhead that the
metric omits. After catch-up, the replay positions are gone but the replay hash map retains its
allocated table; this accounts for most of the remaining many-ledger footprint. The default
tracker has no membership or replay hash maps.
