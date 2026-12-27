/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.pulsar.testclient;

import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static org.apache.pulsar.testclient.PerfClientUtils.LATENCY_HISTOGRAM_SIGNIFICANT_DIGITS;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectWriter;
import com.google.common.util.concurrent.RateLimiter;
import io.netty.buffer.ByteBuf;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.text.DecimalFormat;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import java.util.stream.Collectors;
import lombok.Cleanup;
import lombok.CustomLog;
import org.HdrHistogram.Histogram;
import org.HdrHistogram.Recorder;
import org.apache.bookkeeper.client.api.DigestType;
import org.apache.bookkeeper.conf.ClientConfiguration;
import org.apache.bookkeeper.mledger.AsyncCallbacks.AddEntryCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.OpenLedgerCallback;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerFactory;
import org.apache.bookkeeper.mledger.ManagedLedgerFactoryConfig;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerFactoryImpl;
import org.apache.commons.codec.digest.DigestUtils;
import org.apache.commons.lang3.Strings;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.metadata.bookkeeper.AbstractMetadataDriver;
import org.apache.pulsar.metadata.bookkeeper.PulsarMetadataClientDriver;
import org.apache.pulsar.testclient.utils.PaddingDecimalFormat;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;

@Command(name = "managed-ledger", description = "Write directly on managed-ledgers")
@CustomLog
public class ManagedLedgerWriter extends CmdBase{

    private static final int WRITE_TIMEOUT_SECONDS = 30;

    private final LongAdder messagesSent = new LongAdder();
    private final LongAdder bytesSent = new LongAdder();
    private final LongAdder totalMessagesSent = new LongAdder();
    private final LongAdder totalBytesSent = new LongAdder();

    // Latencies are recorded in microseconds. A managed-ledger write slower than this means the
    // benchmark is broken rather than slow, so values are clamped instead of widening the range.
    private static final long MAX_LATENCY_MICROS = TimeUnit.HOURS.toMicros(1);

    // The longest wait that is left to a rate limiter, during which a thread does not check the limits of the run.
    private static final long MAX_RATE_LIMITER_WAIT_MILLIS = 100;

    private final Recorder recorder = new Recorder(MAX_LATENCY_MICROS, LATENCY_HISTOGRAM_SIGNIFICANT_DIGITS);
    private final Recorder cumulativeRecorder =
            new Recorder(MAX_LATENCY_MICROS, LATENCY_HISTOGRAM_SIGNIFICANT_DIGITS);


    @Option(names = { "-r", "--rate" }, description = "Write rate msg/s across managed ledgers")
    public int msgRate = 100;

    @Option(names = { "-s", "--size" }, description = "Message size")
    public int msgSize = 1024;

    @Option(names = { "-t", "--num-topic" },
            description = "Number of managed ledgers", converter = PositiveNumberParameterConvert.class)
    public int numManagedLedgers = 1;

    @Option(names = { "--threads" },
            description = "Number of threads writing", converter = PositiveNumberParameterConvert.class)
    public int numThreads = 1;

    @Deprecated
    @Option(names = {"-zk", "--zookeeperServers"},
            description = "ZooKeeper connection string",
            hidden = true)
    public String zookeeperServers;

    @Option(names = {"-md",
            "--metadata-store"}, description = "Metadata store service URL. For example: zk:my-zk:2181")
    private String metadataStoreUrl;

    @Option(names = { "-o", "--max-outstanding" }, description = "Max number of outstanding requests")
    public int maxOutstanding = 1000;

    @Option(names = { "-c",
            "--max-connections" }, description = "Max number of TCP connections to a single bookie")
    public int maxConnections = 1;

    @Option(names = { "-m",
            "--num-messages" },
            description = "Number of messages to publish in total. If <= 0, it will keep publishing")
    public long numMessages = 0;

    @Option(names = { "-e", "--ensemble-size" }, description = "Ledger ensemble size")
    public int ensembleSize = 1;

    @Option(names = { "-w", "--write-quorum" }, description = "Ledger write quorum")
    public int writeQuorum = 1;

    @Option(names = { "-a", "--ack-quorum" }, description = "Ledger ack quorum")
    public int ackQuorum = 1;

    @Option(names = { "-dt", "--digest-type" }, description = "BookKeeper digest type")
    public DigestType digestType = DigestType.CRC32C;

    @Option(names = { "-time",
            "--test-duration" }, description = "Test duration in secs. If <= 0, it will keep publishing",
            converter = TestDurationConverter.class)
    public long testTime = 0;

    public ManagedLedgerWriter() {
        super("managed-ledger");
    }

    @Override
    public void run() throws Exception {
        CommandLine commander = getCommander();

        if (this.metadataStoreUrl == null && this.zookeeperServers == null) {
            System.err.println("Metadata store address argument is required (--metadata-store)");
            commander.usage(commander.getOut());
            PerfClientUtils.exit(1);
        }

        // Dump config variables
        PerfClientUtils.printJVMInformation(log);
        ObjectMapper m = new ObjectMapper();
        ObjectWriter w = m.writerWithDefaultPrettyPrinter();
        log.info()
                .attr("config", w.writeValueAsString(this))
                .log("Starting Pulsar managed-ledger perf writer with config");

        byte[] payloadData = new byte[this.msgSize];
        ByteBuf payloadBuffer = PulsarByteBufAllocator.DEFAULT.directBuffer(this.msgSize);
        payloadBuffer.writerIndex(this.msgSize);

        // Now processing command line arguments
        String managedLedgerPrefix = "test-" + DigestUtils.sha1Hex(UUID.randomUUID().toString()).substring(0, 5);

        if (this.metadataStoreUrl == null) {
            this.metadataStoreUrl = this.zookeeperServers;
        }
        String bkPrefix = AbstractMetadataDriver.METADATA_STORE_SCHEME + ":";
        String storeUrl = Strings.CS.removeStart(this.metadataStoreUrl, bkPrefix);

        ClientConfiguration bkConf = new ClientConfiguration();
        bkConf.setUseV2WireProtocol(true);
        bkConf.setAddEntryTimeout(WRITE_TIMEOUT_SECONDS);
        bkConf.setReadEntryTimeout(30);
        bkConf.setThrottleValue(0);
        bkConf.setNumChannelsPerBookie(this.maxConnections);
        bkConf.setMetadataServiceUri(bkPrefix + storeUrl);

        ManagedLedgerFactoryConfig mlFactoryConf = new ManagedLedgerFactoryConfig();
        mlFactoryConf.setMaxCacheSize(0);

        @Cleanup
        MetadataStoreExtended metadataStore = MetadataStoreExtended.create(storeUrl,
                MetadataStoreConfig.builder().metadataStoreName(MetadataStoreConfig.METADATA_STORE).build());
        PulsarMetadataClientDriver.init();
        bkConf.setProperty(AbstractMetadataDriver.METADATA_STORE_INSTANCE, metadataStore);
        ManagedLedgerFactory factory = new ManagedLedgerFactoryImpl(metadataStore, bkConf, mlFactoryConf);

        ManagedLedgerConfig mlConf = new ManagedLedgerConfig();
        mlConf.setEnsembleSize(this.ensembleSize);
        mlConf.setWriteQuorumSize(this.writeQuorum);
        mlConf.setAckQuorumSize(this.ackQuorum);
        mlConf.setMinimumRolloverTime(10, TimeUnit.MINUTES);
        mlConf.setDigestType(this.digestType);
        mlConf.setMaxSizePerLedgerMb(2048);

        List<CompletableFuture<ManagedLedger>> futures = new ArrayList<>();

        for (int i = 0; i < this.numManagedLedgers; i++) {
            String name = String.format("%s-%03d", managedLedgerPrefix, i);
            CompletableFuture<ManagedLedger> future = new CompletableFuture<>();
            futures.add(future);
            factory.asyncOpen(name, mlConf, new OpenLedgerCallback() {

                @Override
                public void openLedgerComplete(ManagedLedger ledger, Object ctx) {
                    future.complete(ledger);
                }

                @Override
                public void openLedgerFailed(ManagedLedgerException exception, Object ctx) {
                    future.completeExceptionally(exception);
                }
            }, null, null);
        }

        List<ManagedLedger> managedLedgers = futures.stream().map(CompletableFuture::join).collect(Collectors.toList());

        log.info().attr("created", managedLedgers.size()).log("Created managed ledgers");

        long start = System.nanoTime();
        ExecutorService executor = Executors
                .newCachedThreadPool(new DefaultThreadFactory("pulsar-perf-managed-ledger-exec"));
        Thread shutdownHookThread = PerfClientUtils.addShutdownHook(() -> {
            executor.shutdownNow();
            printAggregatedThroughput(start);
            printAggregatedStats();
        });

        Collections.shuffle(managedLedgers);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        AtomicLong messagesStarted = new AtomicLong();

        Map<Integer, List<ManagedLedger>> managedLedgersPerThread = allocateToThreads(managedLedgers,
                this.numThreads);

        for (int i = 0; i < this.numThreads; i++) {
            List<ManagedLedger> managedLedgersForThisThread = managedLedgersPerThread.get(i);
            int nunManagedLedgersForThisThread = managedLedgersForThisThread.size();
            int maxOutstandingForThisThread = this.maxOutstanding;

            executor.submit(() -> {
                try {
                    final double msgRate = this.msgRate / (double) this.numThreads;
                    final RateLimiter rateLimiter = RateLimiter.create(msgRate);

                    // Acquire 1 sec worth of messages, but at least one, to have a slower ramp-up
                    rateLimiter.acquire(Math.max(1, (int) msgRate));
                    final long startTime = System.nanoTime();
                    final long testEndTime = startTime + (long) (this.testTime * 1e9);

                    final Semaphore semaphore = new Semaphore(maxOutstandingForThisThread);

                    final AddEntryCallback addEntryCallback = new AddEntryCallback() {
                        @Override
                        public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                            long sendTime = (Long) (ctx);
                            messagesSent.increment();
                            bytesSent.add(payloadData.length);
                            totalMessagesSent.increment();
                            totalBytesSent.add(payloadData.length);

                            long latencyMicros = Math.min(
                                    NANOSECONDS.toMicros(System.nanoTime() - sendTime), MAX_LATENCY_MICROS);
                            recorder.recordValue(latencyMicros);
                            cumulativeRecorder.recordValue(latencyMicros);

                            semaphore.release();
                        }

                        @Override
                        public void addFailed(ManagedLedgerException exception, Object ctx) {
                            log.warn().exception(exception).log("Write error on message");
                            failure.compareAndSet(null, exception);
                            semaphore.release();
                        }
                    };

                    // Send messages on all topics/producers
                    send:
                    while (failure.get() == null) {
                        for (int j = 0; j < nunManagedLedgersForThisThread; j++) {
                            if (isRunOver(testEndTime, messagesStarted.get())) {
                                break send;
                            }

                            // Recheck the deadline and failures even if another write never completes.
                            long waitStartNanos = 0;
                            while (!semaphore.tryAcquire(1, TimeUnit.SECONDS)) {
                                if (failure.get() != null || (testTime > 0 && System.nanoTime() >= testEndTime)) {
                                    break send;
                                }
                                long now = System.nanoTime();
                                if (waitStartNanos == 0) {
                                    waitStartNanos = now;
                                } else if (now - waitStartNanos >= TimeUnit.SECONDS.toNanos(WRITE_TIMEOUT_SECONDS)) {
                                    throw new TimeoutException("Timed out waiting for a managed ledger write permit");
                                }
                            }
                            if (!awaitNextMessage(rateLimiter, testEndTime, messagesStarted, failure)) {
                                semaphore.release();
                                break send;
                            }

                            final long sendTime = System.nanoTime();
                            managedLedgersForThisThread.get(j).asyncAddEntry(payloadBuffer, addEntryCallback, sendTime);
                        }
                    }
                    // Each callback returns one permit after recording its result.
                    if (failure.get() == null
                            && !semaphore.tryAcquire(maxOutstandingForThisThread, WRITE_TIMEOUT_SECONDS,
                            TimeUnit.SECONDS)) {
                        throw new TimeoutException("Timed out waiting for managed ledger writes");
                    }
                } catch (Throwable t) {
                    failure.compareAndSet(null, t);
                    if (PerfClientUtils.hasInterruptedException(t)) {
                        Thread.currentThread().interrupt();
                    } else {
                        log.error().exception(t).log("Got error");
                    }
                }
            });
        }

        executor.shutdown();
        try {
            reportStats(executor);
        } finally {
            executor.shutdownNow();
            try {
                factory.shutdown();
                payloadBuffer.release();
            } finally {
                PerfClientUtils.removeAndRunShutdownHook(shutdownHookThread);
            }
        }
        if (failure.get() != null) {
            throw new IllegalStateException("Managed ledger writer failed", failure.get());
        }
    }

    private void reportStats(ExecutorService executor) throws InterruptedException {
        long oldTime = System.nanoTime();
        Histogram reportHistogram = null;

        while (!executor.awaitTermination(10, TimeUnit.SECONDS)) {
            long now = System.nanoTime();
            double elapsed = (now - oldTime) / 1e9;

            long total = totalMessagesSent.sum();
            double rate = messagesSent.sumThenReset() / elapsed;
            double throughput = bytesSent.sumThenReset() / elapsed / 1024 / 1024 * 8;

            reportHistogram = recorder.getIntervalHistogram(reportHistogram);

            log.info()
                    .attr("produced", INTFORMAT.format(total))
                    .attr("msg", THROUGHPUTFORMAT.format(rate))
                    .attr("msg2", THROUGHPUTFORMAT.format(throughput))
                    .attr("mean", DEC.format(reportHistogram.getMean() / 1000.0))
                    .attr("med", DEC.format(reportHistogram.getValueAtPercentile(50) / 1000.0))
                    .attr("pct", DEC.format(reportHistogram.getValueAtPercentile(95) / 1000.0))
                    .attr("pct2", DEC.format(reportHistogram.getValueAtPercentile(99) / 1000.0))
                    .attr("pct3", DEC.format(reportHistogram.getValueAtPercentile(99.9) / 1000.0))
                    .attr("pct4", DEC.format(reportHistogram.getValueAtPercentile(99.99) / 1000.0))
                    .attr("max", DEC.format(reportHistogram.getMaxValue() / 1000.0))
                    .log("Throughput produced:  msg ---  msg/s ---  Mbit/s"
                            + " --- Latency: mean:  ms - med: - 95pct:"
                            + "  - 99pct:  - 99.9pct:  - 99.99pct:"
                            + "  - Max:");

            reportHistogram.reset();

            oldTime = now;
        }
    }

    long getTotalMessagesSent() {
        return totalMessagesSent.sum();
    }

    /**
     * Waits for the rate limiter, and claims a message of the message limit. Returns false when the thread
     * has to stop instead.
     */
    private boolean awaitNextMessage(RateLimiter rateLimiter, long testEndTime, AtomicLong messagesStarted,
                                     AtomicReference<Throwable> failure) throws InterruptedException {
        // With a low rate per thread the next message can be many seconds away. Leave only the last part of
        // the wait to the rate limiter, and check in between whether the thread has to stop.
        while (!rateLimiter.tryAcquire(MAX_RATE_LIMITER_WAIT_MILLIS, TimeUnit.MILLISECONDS)) {
            if (failure.get() != null || isRunOver(testEndTime, messagesStarted.get())) {
                return false;
            }
            Thread.sleep(MAX_RATE_LIMITER_WAIT_MILLIS);
        }
        if (failure.get() != null || Thread.currentThread().isInterrupted()) {
            return false;
        }

        // Claimed right before the write, so that the threads together write exactly -m messages.
        return this.numMessages <= 0 || !isRunOver(testEndTime, messagesStarted.getAndIncrement());
    }

    /** Whether the test duration is over, or the threads have started all messages of the message limit. */
    private boolean isRunOver(long testEndTime, long messagesStarted) {
        if (this.testTime > 0 && System.nanoTime() > testEndTime) {
            log.info()
                    .attr("duration", this.testTime)
                    .log("------------- DONE (reached the maximum"
                            + " duration: [ seconds] of production)"
                            + " --------------");
            return true;
        }
        if (this.numMessages > 0 && messagesStarted >= this.numMessages) {
            log.info()
                    .attr("number", this.numMessages)
                    .log("------------- DONE (reached the maximum"
                            + " number: [] of production)"
                            + " --------------");
            return true;
        }
        return false;
    }

    public static <T> Map<Integer, List<T>> allocateToThreads(List<T> managedLedgers, int numThreads) {

        Map<Integer, List<T>> map = new HashMap<>();

        if (managedLedgers.size() >= numThreads) {
            int threadIndex = 0;
            for (T managedLedger : managedLedgers) {

                List<T> ledgerList = map.getOrDefault(threadIndex, new ArrayList<>());
                ledgerList.add(managedLedger);
                map.put(threadIndex, ledgerList);

                threadIndex++;
                if (threadIndex >= numThreads) {
                    threadIndex = threadIndex % numThreads;
                }
            }

        } else {
            int ledgerIndex = 0;
            for (int threadIndex = 0; threadIndex < numThreads; threadIndex++) {
                List<T> ledgerList = map.getOrDefault(threadIndex, new ArrayList<>());
                ledgerList.add(managedLedgers.get(ledgerIndex));
                map.put(threadIndex, ledgerList);

                ledgerIndex++;
                if (ledgerIndex >= managedLedgers.size()) {
                    ledgerIndex = ledgerIndex % managedLedgers.size();
                }
            }
        }

        return map;
    }

    private void printAggregatedThroughput(long start) {
        double elapsed = (System.nanoTime() - start) / 1e9;
        double rate = totalMessagesSent.sum() / elapsed;
        double throughput = totalBytesSent.sum() / elapsed / 1024 / 1024 * 8;
        log.info()
                .attr("stats", totalMessagesSent)
                .attr("sent", TOTALFORMAT.format(rate))
                .attr("msg", TOTALFORMAT.format(throughput))
                .log("Aggregated throughput stats --- records sent --- msg/s --- Mbit/s");
    }

    private void printAggregatedStats() {
        Histogram reportHistogram = cumulativeRecorder.getIntervalHistogram();

        log.info()
                .attr("mean", DEC.format(reportHistogram.getMean() / 1000.0))
                .attr("med", DEC.format(reportHistogram.getValueAtPercentile(50) / 1000.0))
                .attr("pct", DEC.format(reportHistogram.getValueAtPercentile(95) / 1000.0))
                .attr("pct2", DEC.format(reportHistogram.getValueAtPercentile(99) / 1000.0))
                .attr("pct3", DEC.format(reportHistogram.getValueAtPercentile(99.9) / 1000.0))
                .attr("pct4", DEC.format(reportHistogram.getValueAtPercentile(99.99) / 1000.0))
                .attr("pct5", DEC.format(reportHistogram.getValueAtPercentile(99.999) / 1000.0))
                .attr("max", DEC.format(reportHistogram.getMaxValue() / 1000.0))
                .log("Aggregated latency stats --- Latency: mean:"
                        + "  ms - med:  - 95pct:  - 99pct:"
                        + "  - 99.9pct: - 99.99pct:  - 99.999pct:"
                        + "  - Max:");
    }

    static final DecimalFormat THROUGHPUTFORMAT = new PaddingDecimalFormat("0.0", 8);
    static final DecimalFormat DEC = new PaddingDecimalFormat("0.000", 7);
    static final DecimalFormat TOTALFORMAT = new DecimalFormat("0.000");
    static final DecimalFormat INTFORMAT = new PaddingDecimalFormat("0", 7);
}
