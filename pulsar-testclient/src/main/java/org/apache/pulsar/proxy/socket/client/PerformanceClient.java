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
package org.apache.pulsar.proxy.socket.client;

import static org.apache.commons.lang3.StringUtils.isBlank;
import static org.apache.commons.lang3.StringUtils.isNotBlank;
import static org.apache.pulsar.testclient.PerfClientUtils.LATENCY_HISTOGRAM_SIGNIFICANT_DIGITS;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.util.concurrent.RateLimiter;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import lombok.CustomLog;
import org.HdrHistogram.Histogram;
import org.HdrHistogram.HistogramLogWriter;
import org.HdrHistogram.Recorder;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.client.api.Authentication;
import org.apache.pulsar.client.api.AuthenticationDataProvider;
import org.apache.pulsar.client.api.AuthenticationFactory;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.testclient.CmdBase;
import org.apache.pulsar.testclient.IMessageFormatter;
import org.apache.pulsar.testclient.PerfClientUtils;
import org.apache.pulsar.testclient.PositiveNumberParameterConvert;
import org.apache.pulsar.testclient.TestDurationConverter;
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.eclipse.jetty.websocket.client.ClientUpgradeRequest;
import org.eclipse.jetty.websocket.client.WebSocketClient;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;

@Command(name = "websocket-producer", description = "Test pulsar websocket producer performance.")
@CustomLog
public class PerformanceClient extends CmdBase {

    private static final long CONNECT_TIMEOUT_SECONDS = 5;
    private static final long DEFAULT_RESPONSE_TIMEOUT_MILLIS = TimeUnit.SECONDS.toMillis(30);

    private final LongAdder messagesSent = new LongAdder();
    private final LongAdder messagesFailed = new LongAdder();
    private final LongAdder bytesSent = new LongAdder();
    private final LongAdder totalMessagesSent = new LongAdder();
    private final LongAdder totalBytesSent = new LongAdder();

    @VisibleForTesting
    long responseTimeoutMillis = DEFAULT_RESPONSE_TIMEOUT_MILLIS;

    private final Recorder recorder =
            new Recorder(SimpleTestProducerSocket.MAX_LATENCY_MICROS, LATENCY_HISTOGRAM_SIGNIFICANT_DIGITS);
    private static IMessageFormatter messageFormatter = null;

    @Option(names = { "-cf", "--conf-file" }, description = "Configuration file")
    public String confFile;

    @Option(names = { "-u", "--proxy-url" }, description = "Pulsar Proxy URL, e.g., \"ws://localhost:8080/\"")
    public String proxyURL;

    @Parameters(description = "persistent://tenant/ns/my-topic", arity = "1")
    public List<String> topics;

    @Option(names = { "-r", "--rate" }, description = "Publish rate msg/s across topics")
    public int msgRate = 100;

    @Option(names = { "-s", "--size" }, description = "Message size in byte")
    public int msgSize = 1024;

    @Option(names = { "-t", "--num-topic" }, description = "Number of topics",
            converter = PositiveNumberParameterConvert.class
    )
    public int numTopics = 1;

    @Option(names = { "--auth_plugin" }, description = "Authentication plugin class name", hidden = true)
    public String deprecatedAuthPluginClassName;

    @Option(names = { "--auth-plugin" }, description = "Authentication plugin class name")
    public String authPluginClassName;

    @Option(
        names = { "--auth-params" },
        description = "Authentication parameters, whose format is determined by the implementation "
                + "of method `configure` in authentication plugin class, for example \"key1:val1,key2:val2\" "
                + "or \"{\"key1\":\"val1\",\"key2\":\"val2\"}\".")
    public String authParams;

    @Option(names = { "-m",
            "--num-messages" }, description = "Number of messages to publish in total. If <= 0, it will keep"
            + " publishing")
    public long numMessages = 0;

    @Option(names = { "-f", "--payload-file" }, description = "Use payload from a file instead of empty buffer")
    public String payloadFilename = null;

    @Option(names = { "-e", "--payload-delimiter" },
            description = "The delimiter used to split lines when using payload from a file")
    // here escaping \n since default value will be printed with the help text
    public String payloadDelimiter = "\\n";

    @Option(names = { "-fp", "--format-payload" },
            description = "Format %%i as a message index in the stream from producer and/or %%t as the timestamp"
                    + " nanoseconds")
    public boolean formatPayload = false;

    @Option(names = {"-fc", "--format-class"}, description = "Custom Formatter class name")
    public String formatterClass = "org.apache.pulsar.testclient.DefaultMessageFormatter";

    @Option(names = { "-time",
            "--test-duration" }, description = "Test duration in secs. If <= 0, it will keep publishing",
            converter = TestDurationConverter.class)
    public long testTime = 0;

    public PerformanceClient() {
        super("websocket-producer");
    }

    public void loadArguments() {
        CommandLine commander = getCommander();

        if (isBlank(this.authPluginClassName) && !isBlank(this.deprecatedAuthPluginClassName)) {
            this.authPluginClassName = this.deprecatedAuthPluginClassName;
        }

        if (this.topics.size() != 1) {
            System.err.println("Only one topic name is allowed");
            commander.usage(commander.getOut());
            PerfClientUtils.exit(1);
        }

        if (this.confFile != null) {
            Properties prop = new Properties(System.getProperties());

            try {
                prop.load(new FileInputStream(this.confFile));
            } catch (IOException e) {
                log.error("Error in loading config file");
                commander.usage(commander.getOut());
                PerfClientUtils.exit(1);
            }

            if (isBlank(this.proxyURL)) {
                String webSocketServiceUrl = prop.getProperty("webSocketServiceUrl");
                if (isNotBlank(webSocketServiceUrl)) {
                    this.proxyURL = webSocketServiceUrl;
                } else {
                    String webServiceUrl = isNotBlank(prop.getProperty("webServiceUrl"))
                            ? prop.getProperty("webServiceUrl")
                            : prop.getProperty("serviceUrl");
                    if (isNotBlank(webServiceUrl)) {
                        if (webServiceUrl.startsWith("ws://") || webServiceUrl.startsWith("wss://")) {
                            this.proxyURL = webServiceUrl;
                        } else if (webServiceUrl.startsWith("http://") || webServiceUrl.startsWith("https://")) {
                            this.proxyURL = webServiceUrl.replaceFirst("^http", "ws");
                        }
                    }
                }
            }

            if (this.authPluginClassName == null) {
                this.authPluginClassName = prop.getProperty("authPlugin", null);
            }

            if (this.authParams == null) {
                this.authParams = prop.getProperty("authParams", null);
            }
        }

        if (isBlank(this.proxyURL)) {
            this.proxyURL = "ws://localhost:8080/";
        }

        if (!this.proxyURL.endsWith("/")) {
            this.proxyURL += "/";
        }

    }

    public void runPerformanceTest() throws InterruptedException, IOException {
        // Read payload data from file if needed
        final byte[] payloadBytes = new byte[this.msgSize];
        Random random = new Random(0);
        List<byte[]> payloadByteList = new ArrayList<>();
        if (this.payloadFilename != null) {
            Path payloadFilePath = Paths.get(this.payloadFilename);
            if (Files.notExists(payloadFilePath) || Files.size(payloadFilePath) == 0)  {
                throw new IllegalArgumentException("Payload file doesn't exist or it is empty.");
            }
            // here escaping the default payload delimiter to correct value
            String delimiter = this.payloadDelimiter.equals("\\n") ? "\n" : this.payloadDelimiter;
            String[] payloadList = new String(Files.readAllBytes(payloadFilePath), StandardCharsets.UTF_8)
                    .split(delimiter);
            log.info()
                    .attr("payloads", payloadFilePath.toAbsolutePath())
                    .attr("payloadsCount", payloadList.length)
                    .log("Reading payloads from and records read");
            for (String payload : payloadList) {
                payloadByteList.add(payload.getBytes(StandardCharsets.UTF_8));
            }

            if (this.formatPayload) {
                messageFormatter = getMessageFormatter(this.formatterClass);
            }
        } else {
            for (int i = 0; i < payloadBytes.length; ++i) {
                // The value of the payloadBytes is from A to Z and the ASCII of A-Z is 65-90, so it needs to add 65
                payloadBytes[i] = (byte) (random.nextInt(26) + 65);
            }
        }

        ExecutorService executor = Executors.newCachedThreadPool(
                new DefaultThreadFactory("pulsar-perf-producer-exec"));
        HashMap<String, Tuple> producersMap = new HashMap<>();
        String topicName = this.topics.get(0);
        String restPath = TopicName.get(topicName).getRestPath();
        String produceBaseEndPoint = this.proxyURL + "ws/v2/producer/" + restPath;
        HttpClient httpClient = new HttpClient();
        httpClient.setSslContextFactory(new SslContextFactory.Client(true));
        List<CompletableFuture<?>> connections = new ArrayList<>();
        for (int i = 0; i < this.numTopics; i++) {
            String topic = this.numTopics > 1 ? produceBaseEndPoint + i : produceBaseEndPoint;
            URI produceUri = URI.create(topic);

            WebSocketClient produceClient = new WebSocketClient(httpClient);
            ClientUpgradeRequest produceRequest = new ClientUpgradeRequest(produceUri);

            if (StringUtils.isNotBlank(this.authPluginClassName) && StringUtils.isNotBlank(this.authParams)) {
                try {
                    Authentication auth = AuthenticationFactory.create(this.authPluginClassName,
                            this.authParams);
                    auth.start();
                    AuthenticationDataProvider authData = auth.getAuthData(produceUri.getHost());
                    if (authData.hasDataForHttp()) {
                        for (Map.Entry<String, String> kv : authData.getHttpHeaders()) {
                            produceRequest.setHeader(kv.getKey(), kv.getValue());
                        }
                    }
                } catch (Exception e) {
                    log.error("Authentication plugin error: " + e.getMessage());
                    if (PerfClientUtils.hasInterruptedException(e)) {
                        Thread.currentThread().interrupt();
                    }
                    throw new IOException("Authentication plugin error: " + e.getMessage(), e);
                }
            }

            SimpleTestProducerSocket produceSocket = new SimpleTestProducerSocket(recorder);

            try {
                produceClient.start();
                connections.add(produceClient.connect(produceSocket, produceRequest));
            } catch (IOException e1) {
                log.error().exceptionMessage(e1).log("Fail in connecting");
                throw e1;
            } catch (Exception e1) {
                log.error().exceptionMessage(e1).log("Fail in starting client");
                if (PerfClientUtils.hasInterruptedException(e1)) {
                    Thread.currentThread().interrupt();
                }
                throw new IOException("Fail in starting client", e1);
            }

            // Overlap handshakes without queuing every topic at Jetty's destination.
            if (connections.size() >= httpClient.getMaxConnectionsPerDestination() || i == numTopics - 1) {
                try {
                    CompletableFuture.allOf(connections.toArray(CompletableFuture<?>[]::new))
                            .get(CONNECT_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                } catch (InterruptedException e1) {
                    Thread.currentThread().interrupt();
                    throw e1;
                } catch (Exception e1) {
                    log.error().exceptionMessage(e1).log("Fail in connecting");
                    throw new IOException("Fail in connecting", e1);
                }
                connections.clear();
            }

            producersMap.put(produceUri.toString(), new Tuple(produceClient, produceRequest, produceSocket));
        }

        executor.submit(() -> {
            try {
                RateLimiter rateLimiter = RateLimiter.create(this.msgRate);
                long startTime = System.nanoTime();
                long testEndTime = startTime + (long) (this.testTime * 1e9);
                // Send messages on all topics/producers
                long totalSent = 0;
                boolean done = false;
                while (!Thread.currentThread().isInterrupted() && !done) {
                    for (String topic : producersMap.keySet()) {
                        if (this.testTime > 0 && System.nanoTime() > testEndTime) {
                            log.info()
                                    .attr("duration", this.testTime)
                                    .log("------------- DONE (reached the maximum duration:"
                                            + " [ seconds] of production) --------------");
                            done = true;
                            break;
                        }

                        if (this.numMessages > 0 && totalSent >= this.numMessages) {
                            log.trace()
                                    .attr("number", this.numMessages)
                                    .log("------------- DONE (reached the maximum"
                                            + " number: [] of production) --------------");
                            done = true;
                            break;
                        }

                        rateLimiter.acquire();

                        byte[] payloadData;
                        if (this.payloadFilename != null) {
                            if (messageFormatter != null) {
                                payloadData = messageFormatter.formatMessage("", totalSent,
                                        payloadByteList.get(random.nextInt(payloadByteList.size())));
                            } else {
                                payloadData = payloadByteList.get(random.nextInt(payloadByteList.size()));
                            }
                        } else {
                            payloadData = payloadBytes;
                        }
                        String context = String.valueOf(totalSent);
                        CompletableFuture<Void> publishResult =
                                producersMap.get(topic).getSocket().sendMsgAsync(context, payloadData);
                        totalSent++;
                        int payloadSize = payloadData.length;
                        publishResult.whenComplete((ignored, error) -> {
                            if (error != null) {
                                recordSendFailure(context, error);
                            } else {
                                recordSendSuccess(payloadSize);
                            }
                        });
                    }
                }

                if (done) {
                    PerfClientUtils.exit(awaitOutstandingResponses(producersMap));
                }
            } catch (Throwable t) {
                if (PerfClientUtils.hasInterruptedException(t)) {
                    Thread.currentThread().interrupt();
                    log.error().exception(t).log("Interrupted while producing messages");
                } else {
                    log.error().exception(t).log("Failed to send message");
                    messagesFailed.increment();
                    PerfClientUtils.exit(1);
                }
            }
        });

        // Print report stats
        long oldTime = System.nanoTime();

        Histogram reportHistogram = null;

        String statsFileName = "perf-websocket-producer-" + System.currentTimeMillis() + ".hgrm";
        log.info().attr("stats", statsFileName).log("Dumping latency stats to \n");

        PrintStream histogramLog = new PrintStream(new FileOutputStream(statsFileName), false);
        HistogramLogWriter histogramLogWriter = new HistogramLogWriter(histogramLog);

        // Some log header bits
        histogramLogWriter.outputLogFormatVersion();
        histogramLogWriter.outputLegend();

        while (!Thread.currentThread().isInterrupted()) {
            try {
                Thread.sleep(5000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }

            long now = System.nanoTime();
            double elapsed = (now - oldTime) / 1e9;

            long total = totalMessagesSent.sum();
            double rate = messagesSent.sumThenReset() / elapsed;
            double throughput = bytesSent.sumThenReset() / elapsed / 1024 / 1024 * 8;

            reportHistogram = recorder.getIntervalHistogram(reportHistogram);

            log.infof("Throughput produced: %7d msg --- %8.1f msg/s --- %8.1f Mbit/s"
                            + " --- Latency: mean: %7.3f ms - med: %7.3f ms"
                            + " - 95pct: %7.3f ms - 99pct: %7.3f ms"
                            + " - 99.9pct: %7.3f ms - 99.99pct: %7.3f ms",
                    total, rate, throughput,
                    reportHistogram.getMean() / 1000.0,
                    reportHistogram.getValueAtPercentile(50) / 1000.0,
                    reportHistogram.getValueAtPercentile(95) / 1000.0,
                    reportHistogram.getValueAtPercentile(99) / 1000.0,
                    reportHistogram.getValueAtPercentile(99.9) / 1000.0,
                    reportHistogram.getValueAtPercentile(99.99) / 1000.0);

            histogramLogWriter.outputIntervalHistogram(reportHistogram);
            reportHistogram.reset();

            oldTime = now;
        }

        TimeUnit.SECONDS.sleep(100);

        executor.shutdown();

    }

    private void recordSendSuccess(int payloadSize) {
        messagesSent.increment();
        bytesSent.add(payloadSize);
        totalMessagesSent.increment();
        totalBytesSent.add(payloadSize);
    }

    private void recordSendFailure(String context, Throwable error) {
        messagesFailed.increment();
        log.warn()
                .attr("context", context)
                .exception(error)
                .log("Failed to publish message");
    }

    private int awaitOutstandingResponses(Map<String, Tuple> producersMap) throws InterruptedException {
        // One shared response-timeout budget bounds the whole run across all sockets.
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(responseTimeoutMillis);
        boolean allResponsesReceived = true;
        for (Tuple tuple : producersMap.values()) {
            long remainingNanos = Math.max(0, deadline - System.nanoTime());
            if (!tuple.getSocket().awaitOutstandingResponses(remainingNanos, TimeUnit.NANOSECONDS)) {
                allResponsesReceived = false;
                int outstanding = tuple.getSocket().getOutstandingResponseCount();
                messagesFailed.add(outstanding);
                log.error()
                        .attr("outstanding", outstanding)
                        .attr("timeoutMillis", responseTimeoutMillis)
                        .log("Timed out waiting for WebSocket publish responses");
            }
        }
        long failed = messagesFailed.sum();
        if (!allResponsesReceived || failed > 0) {
            log.error()
                    .attr("failed", failed)
                    .attr("allResponsesReceived", allResponsesReceived)
                    .log("WebSocket producer finished with publish failures");
            return 1;
        }
        return 0;
    }

    @VisibleForTesting
    long getTotalMessagesSent() {
        return totalMessagesSent.sum();
    }

    @VisibleForTesting
    long getMessagesFailed() {
        return messagesFailed.sum();
    }

    @SuppressWarnings("unchecked")
    static IMessageFormatter getMessageFormatter(String formatterClass) {
        try {
            ClassLoader classLoader = PerformanceClient.class.getClassLoader();
            Class clz = classLoader.loadClass(formatterClass);
            return (IMessageFormatter) clz.getDeclaredConstructor().newInstance();
        } catch (Exception e) {
            if (PerfClientUtils.hasInterruptedException(e)) {
                Thread.currentThread().interrupt();
            }
            throw new IllegalArgumentException("Failed to load message formatter " + formatterClass, e);
        }
    }

    @Override
    public void run() throws Exception {
        loadArguments();
        PerfClientUtils.printJVMInformation(log);
        long start = System.nanoTime();
        Thread shutdownHookThread = PerfClientUtils.addShutdownHook(() -> {
            printAggregatedThroughput(start);
            printAggregatedStats();
        });
        try {
            runPerformanceTest();
        } finally {
            PerfClientUtils.removeAndRunShutdownHook(shutdownHookThread);
        }
    }

    private class Tuple {
        private WebSocketClient produceClient;
        private ClientUpgradeRequest produceRequest;
        private SimpleTestProducerSocket produceSocket;

        public Tuple(WebSocketClient produceClient, ClientUpgradeRequest produceRequest,
                SimpleTestProducerSocket produceSocket) {
            this.produceClient = produceClient;
            this.produceRequest = produceRequest;
            this.produceSocket = produceSocket;
        }

        public SimpleTestProducerSocket getSocket() {
            return produceSocket;
        }

    }

    private void printAggregatedThroughput(long start) {
        double elapsed = (System.nanoTime() - start) / 1e9;
        double rate = totalMessagesSent.sum() / elapsed;
        double throughput = totalBytesSent.sum() / elapsed / 1024 / 1024 * 8;
        log.infof("Aggregated throughput stats --- %d records sent --- %.3f msg/s --- %.3f Mbit/s",
                totalMessagesSent.sum(), rate, throughput);
    }

    private void printAggregatedStats() {
        Histogram reportHistogram = recorder.getIntervalHistogram();

        log.infof("Aggregated latency stats --- Latency: mean: %7.3f ms"
                        + " - med: %d - 95pct: %d - 99pct: %d"
                        + " - 99.9pct: %d - 99.99pct: %d"
                        + " - 99.999pct: %d - Max: %d",
                reportHistogram.getMean(),
                reportHistogram.getValueAtPercentile(50),
                reportHistogram.getValueAtPercentile(95),
                reportHistogram.getValueAtPercentile(99),
                reportHistogram.getValueAtPercentile(99.9),
                reportHistogram.getValueAtPercentile(99.99),
                reportHistogram.getValueAtPercentile(99.999),
                reportHistogram.getMaxValue());
    }

}
