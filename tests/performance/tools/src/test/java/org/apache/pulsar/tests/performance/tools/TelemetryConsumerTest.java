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
package org.apache.pulsar.tests.performance.tools;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import org.HdrHistogram.EncodableHistogram;
import org.HdrHistogram.Histogram;
import org.HdrHistogram.HistogramLogReader;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.PulsarClientException;
import org.testng.annotations.Test;

public class TelemetryConsumerTest {
    private static final int PAYLOAD_BYTES = 64;
    private static final String SEGMENT = "segment://public/default/iot-0/0000-7fff-";

    @Test
    public void listsTheSlowMessagesThatTheLatencyLogHas() throws Exception {
        Path output = Files.createTempDirectory("application");
        try {
            TelemetryConsumer.Application application = new TelemetryConsumer.Application(scenario(60_000), 0, output,
                    output, "run");
            long now = System.currentTimeMillis();
            long slow = now - 600_000;
            // The warmup's slow message isn't measured
            assertThat(receive(application, 1, 0, false, slow, 0)).isTrue();
            assertThat(receive(application, 1, 1, true, slow, 1)).isTrue();
            // Delivered again, to another pod
            assertThat(receive(application, 1, 1, true, slow, 2)).isTrue();
            assertThat(receive(application, 1, 2, true, now, 3)).isTrue();
            // Ahead of the device's message before it, which is late: both are first receipts
            assertThat(receive(application, 2, 1, true, slow, 4)).isTrue();
            assertThat(receive(application, 2, 0, true, slow, 5)).isTrue();

            // Not every message of the scenario
            assertThat(application.finish()).isFalse();

            List<String> lines = Files.readAllLines(output.resolve(SlowMessages.FILE_NAME));
            assertThat(lines).hasSize(4);
            assertThat(lines.get(1)).startsWith(SEGMENT + "1,1,");
            assertThat(lines.get(2)).startsWith(SEGMENT + "4,4,");
            assertThat(lines.get(3)).startsWith(SEGMENT + "5,5,");
            for (String line : lines.subList(1, 4)) {
                String[] columns = line.split(",");
                assertThat(Long.parseLong(columns[3])).isBetween(now, System.currentTimeMillis());
                assertThat(Long.parseLong(columns[3]) - Long.parseLong(columns[2])).isEqualTo(slow);
            }
            assertThat(Files.readString(output.resolve("application-summary.json")))
                    .contains("\"slowMessages\": {\"thresholdMillis\": 60000, \"messages\": 3, \"listed\": 3}");
            Histogram latency = latency(output.resolve("application-latency.hdr"));
            assertThat(latency.getTotalCount()).isEqualTo(4);
            assertThat(latency.getCountBetweenValues(60_000_000, latency.getMaxValue())).isEqualTo(3);
        } finally {
            delete(output);
        }
    }

    @Test
    public void listsNothingWithoutTheOption() throws Exception {
        Path output = Files.createTempDirectory("application");
        try {
            TelemetryConsumer.Application application = new TelemetryConsumer.Application(scenario(null), 0, output,
                    output, "run");
            assertThat(receive(application, 1, 0, true, System.currentTimeMillis() - 600_000, 0)).isTrue();
            application.finish();
            assertThat(output.resolve(SlowMessages.FILE_NAME)).doesNotExist();
            assertThat(Files.readString(output.resolve("application-summary.json"))).doesNotContain("slowMessages");
        } finally {
            delete(output);
        }
    }

    @Test(timeOut = 30_000)
    public void receivesAtTheLateApplicationsPaceUntilTheConsumerCloses() throws Exception {
        AtomicBoolean stopping = new AtomicBoolean();
        List<Message<byte[]>> received = new ArrayList<>();
        long[] times = new long[41];
        // 41 messages at 200 per second, the first one at once
        Throwable failure = receiveAtPace(41, new ReceivePace(200, System.nanoTime()), stopping, message -> {
            times[received.size()] = System.nanoTime();
            received.add(message);
            stopping.set(received.size() == 41);
        });
        // 40 times 5 ms, less the 5 ms that a thread may be ahead. The 50 timeouts before each message don't count for
        // the pace: with them, it would take more than 10 s
        assertThat(times[40] - times[0]).isBetween(TimeUnit.MILLISECONDS.toNanos(190), TimeUnit.SECONDS.toNanos(5));
        assertThat(received).hasSize(41).doesNotHaveDuplicates().doesNotContainNull();
        assertThat(failure).isNull();
    }

    @Test(timeOut = 30_000)
    public void reportsWhyReceivingAtAPaceEndedEarly() throws Exception {
        // The consumer closed although the application isn't closing its pods
        assertThat(receiveAtPace(3, new ReceivePace(1_000, System.nanoTime()), new AtomicBoolean(), message -> { }))
                .isInstanceOf(PulsarClientException.AlreadyClosedException.class);
        IllegalStateException invalid = new IllegalStateException("invalid message");
        assertThat(receiveAtPace(3, new ReceivePace(1_000, System.nanoTime()), new AtomicBoolean(), message -> {
            throw invalid;
        })).isSameAs(invalid);
    }

    @Test
    public void receivesNothingUnpacedWhenTheApplicationStops() throws Exception {
        List<Message<byte[]>> received = new ArrayList<>();
        assertThat(receiveAtPace(3, new ReceivePace(1_000, System.nanoTime()), new AtomicBoolean(true), received::add))
                .isNull();
        assertThat(received).isEmpty();
        // While it receives: the one in work is the last one
        AtomicBoolean stopping = new AtomicBoolean();
        assertThat(receiveAtPace(3, new ReceivePace(1_000, System.nanoTime()), stopping, message -> {
            received.add(message);
            stopping.set(true);
        })).isNull();
        assertThat(received).hasSize(1);
        // While it waits for a message
        AtomicBoolean waiting = new AtomicBoolean();
        Consumer<byte[]> consumer = mock();
        when(consumer.receive(anyInt(), any())).thenAnswer(call -> {
            waiting.set(true);
            return null;
        }).thenReturn(mock());
        TelemetryConsumer.Application.receiveAtPace(consumer, (source, message) -> received.add(message),
                new ReceivePace(1_000, System.nanoTime()), waiting, new AtomicReference<>());
        assertThat(received).hasSize(1);
    }

    // The failure after receiving from a consumer that has the messages, each after 50 timeouts without one, and closes
    private static Throwable receiveAtPace(int messages, ReceivePace pace, AtomicBoolean stopping,
                                           java.util.function.Consumer<Message<byte[]>> process) throws Exception {
        List<Message<byte[]>> available = new ArrayList<>();
        for (int i = 0; i < messages; i++) {
            available.add(mock());
        }
        Consumer<byte[]> consumer = mock();
        int[] calls = new int[1];
        when(consumer.receive(anyInt(), any())).thenAnswer(call -> {
            int next = calls[0] / 51;
            if (next == messages) {
                throw new PulsarClientException.AlreadyClosedException("closed");
            }
            return calls[0]++ % 51 < 50 ? null : available.get(next);
        });
        AtomicReference<Throwable> failure = new AtomicReference<>();
        TelemetryConsumer.Application.receiveAtPace(consumer, (source, message) -> process.accept(message), pace,
                stopping, failure);
        return failure.get();
    }

    // Each from a segment of the pod's number
    private static boolean receive(TelemetryConsumer.Application application, long device, long sequence,
                                   boolean measured, long publishEpochMs, int podIndex) {
        Message<byte[]> message = mock();
        MessageId messageId = mock();
        when(message.getData()).thenReturn(TelemetryMessage.encode(device, sequence, measured, PAYLOAD_BYTES));
        when(message.getKey()).thenReturn(TelemetryMessage.stringKey(device));
        when(message.getPublishTime()).thenReturn(publishEpochMs);
        when(message.getTopicName()).thenReturn(SEGMENT + podIndex);
        when(message.getMessageId()).thenReturn(messageId);
        return application.receivedScalable(message, podIndex, null, System.nanoTime());
    }

    private static Histogram latency(Path log) throws Exception {
        Histogram all = new Histogram(PerformanceTool.MAX_LATENCY_MICROS, 3);
        try (HistogramLogReader reader = new HistogramLogReader(log.toFile())) {
            EncodableHistogram interval;
            while ((interval = reader.nextIntervalHistogram()) != null) {
                all.add((Histogram) interval);
            }
        }
        return all;
    }

    private static void delete(Path directory) throws Exception {
        try (Stream<Path> files = Files.list(directory)) {
            for (Path file : files.toList()) {
                Files.delete(file);
            }
        }
        Files.delete(directory);
    }

    private static IotScenario scenario(Integer slowMessageMillis) {
        return new IotScenario("pulsar://localhost:6650", new IotScenario.Warmup(0, 0, 1, 0),
                new IotScenario.Measurement(1, 1_000), 100, new IotScenario.Payload(PAYLOAD_BYTES),
                new IotScenario.Devices(10, IotScenario.Devices.STRING_KEYS),
                new IotScenario.Gateways(1, new IotScenario.Producer(1, 1, 100, true, true, null), null, 1),
                new IotScenario.Topics(1, "topic://public/default/iot-", null, null, new IotScenario.Scalable(2)),
                new IotScenario.Applications(1, 6, "app-", new IotScenario.Client(1, 1), null, null, null, null,
                        false, null, null, null, 1, null, IotScenario.Applications.STREAM_CONSUMER, null, null, null,
                        false, null, null, slowMessageMillis, null), null, 300);
    }
}
