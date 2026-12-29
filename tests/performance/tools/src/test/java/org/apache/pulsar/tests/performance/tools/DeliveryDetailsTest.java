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
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.impl.BatchMessageIdImpl;
import org.testng.annotations.Test;

public class DeliveryDetailsTest {
    private static final String TOPIC = "segment://public/default/iot-0/0000-7fff-0";

    private static MessageId id(long sequence) {
        return new BatchMessageIdImpl(3, 10, -1, (int) sequence);
    }

    // System.nanoTime() often returns the same value twice in a row, and then the order of two steps isn't known.
    // So the helpers wait for its next value before and after each step, also for the steps between their calls
    private static long nextNanos() {
        long before = System.nanoTime();
        long nanos = before;
        while (nanos == before) {
            Thread.onSpinWait();
            nanos = System.nanoTime();
        }
        return nanos;
    }

    private static void receive(DeliveryDetails.Recent thread, long sequence) {
        thread.received(7, sequence, id(sequence), nextNanos());
        nextNanos();
    }

    private static void receiveDuplicate(DeliveryDetails details, DeliveryDetails.Recent thread, long sequence) {
        long nanos = nextNanos();
        thread.received(7, sequence, id(sequence), nanos);
        details.add(DeliveryDetails.Kind.DUPLICATE, TOPIC, 7, sequence, id(sequence), 1, nanos, 0, thread);
        nextNanos();
    }

    // The rows without the header
    private static List<List<String>> written(DeliveryDetails details) throws Exception {
        details.close();
        Path file = Files.createTempDirectory("delivery-details").resolve(DeliveryDetails.FILE_NAME);
        details.write(file);
        if (!Files.exists(file)) {
            return List.of();
        }
        List<String> lines = Files.readAllLines(file);
        List<List<String>> rows = lines.stream().skip(1).map(line -> Arrays.asList(line.split(",", -1))).toList();
        assertThat(rows).allSatisfy(row -> assertThat(row).hasSameSizeAs(lines.get(0).split(",")));
        return rows;
    }

    // The outcome, and the first delivery's sequence, message ID and pod
    private static List<String> first(List<String> row) {
        return List.of(row.get(1), row.get(5), row.get(6), row.get(7));
    }

    private static void acknowledge(DeliveryDetails.Recent thread) {
        nextNanos();
        thread.acknowledging();
        nextNanos();
        thread.acknowledged();
        nextNanos();
    }

    @Test
    public void tellsWhatThePodBeforeHadDone() throws Exception {
        DeliveryDetails details = new DeliveryDetails(4);
        DeliveryDetails.Recent second = details.thread(1, new DeliveryDetails.PodClose());
        // Acknowledged before the second delivery, and it closed only after that
        DeliveryDetails.PodClose closesLater = new DeliveryDetails.PodClose();
        DeliveryDetails.Recent wentOn = details.thread(0, closesLater);
        receive(wentOn, 1);
        acknowledge(wentOn);
        receiveDuplicate(details, second, 1);
        closesLater.begin();
        // The call goes on while the second one comes
        DeliveryDetails.Recent calling = details.thread(0, new DeliveryDetails.PodClose());
        receive(calling, 2);
        calling.acknowledging();
        receiveDuplicate(details, second, 2);
        calling.acknowledged();
        // The call fails, which ends the thread
        DeliveryDetails.Recent failed = details.thread(0, new DeliveryDetails.PodClose());
        receive(failed, 3);
        failed.acknowledging();
        failed.ended();
        receiveDuplicate(details, second, 3);
        // Still running without an acknowledgment, when the details end
        DeliveryDetails.Recent running = details.thread(0, new DeliveryDetails.PodClose());
        receive(running, 4);
        receiveDuplicate(details, second, 4);
        acknowledge(second);
        assertThat(written(details)).extracting(row -> row.get(1)).containsExactly("WENT_ON", "ACKNOWLEDGING",
                "ACKNOWLEDGING", "UNKNOWN");
    }

    @Test
    public void tellsACrashFromAPodThatWentOnOrClosed() throws Exception {
        DeliveryDetails details = new DeliveryDetails(2);
        DeliveryDetails.PodClose close = new DeliveryDetails.PodClose();
        DeliveryDetails.Recent crashing = details.thread(0, close);
        DeliveryDetails.Recent next = details.thread(1, new DeliveryDetails.PodClose());
        for (long sequence = 1; sequence <= 2; sequence++) {
            receive(crashing, sequence);
            acknowledge(crashing);
        }
        // It has this one without an acknowledgment when it crashes
        receive(crashing, 3);
        receiveDuplicate(details, next, 1);
        close.crash();
        crashing.ended();
        receiveDuplicate(details, next, 2);
        receiveDuplicate(details, next, 3);
        acknowledge(next);
        List<List<String>> rows = written(details);
        assertThat(rows).extracting(row -> row.get(1)).containsExactly("WENT_ON", "CRASHED", "NEVER");
        // When the pod crashed
        assertThat(rows).allSatisfy(row -> assertThat(row.get(11)).isNotEmpty());
    }

    @Test
    public void doesNotTakeAnOlderDeliveryForTheDevicesLast() throws Exception {
        DeliveryDetails details = new DeliveryDetails(100_000);
        DeliveryDetails.Recent closed = details.thread(0, new DeliveryDetails.PodClose());
        receive(closed, 0);
        acknowledge(closed);
        closed.ended();
        DeliveryDetails.Recent running = details.thread(1, new DeliveryDetails.PodClose());
        receive(running, 1);
        // It forgets the message above
        for (int i = 0; i < 100; i++) {
            running.received(8, i, id(i), System.nanoTime());
        }
        DeliveryDetails.Recent next = details.thread(2, new DeliveryDetails.PodClose());
        long nanos = System.nanoTime();
        next.received(7, 3, id(3), nanos);
        details.add(DeliveryDetails.Kind.OUT_OF_ORDER, TOPIC, 7, 3, id(3), 2, nanos, 0, next);
        acknowledge(next);
        assertThat(written(details)).singleElement().satisfies(row -> {
            assertThat(row.get(1)).isEqualTo("UNKNOWN");
            assertThat(row.get(5)).isEmpty();
        });
    }

    @Test
    public void findsTheDeliveryOfAPodThatHasClosed() throws Exception {
        DeliveryDetails details = new DeliveryDetails(2);
        DeliveryDetails.PodClose close = new DeliveryDetails.PodClose();
        DeliveryDetails.Recent closing = details.thread(0, close);
        receive(closing, 1);
        acknowledge(closing);
        receive(closing, 2);
        close.begin();
        acknowledge(closing);
        receive(closing, 3);
        closing.ended();
        DeliveryDetails.Recent next = details.thread(1, new DeliveryDetails.PodClose());
        for (long sequence = 1; sequence <= 3; sequence++) {
            receiveDuplicate(details, next, sequence);
        }
        acknowledge(next);
        List<List<String>> rows = written(details);
        assertThat(rows).extracting(DeliveryDetailsTest::first).containsExactly(
                List.of("CLOSED_LATER", "1", "3:10:-1:1", "0"), List.of("CLOSING", "2", "3:10:-1:2", "0"),
                List.of("NEVER", "3", "3:10:-1:3", "0"));
        // The same message has the same ID, and the second pod's acknowledgment came after its duplicates
        assertThat(rows).allSatisfy(row -> {
            assertThat(row.get(13)).isEqualTo(row.get(6));
            assertThat(row.get(14)).isEqualTo("1");
            assertThat(row.get(17)).isNotEmpty();
        });
    }

    @Test
    public void hasAnAcknowledgmentThatComesAfterTheDuplicate() throws Exception {
        DeliveryDetails details = new DeliveryDetails(2);
        DeliveryDetails.PodClose close = new DeliveryDetails.PodClose();
        DeliveryDetails.Recent first = details.thread(0, close);
        receive(first, 1);
        DeliveryDetails.Recent second = details.thread(1, new DeliveryDetails.PodClose());
        receiveDuplicate(details, second, 1);
        acknowledge(second);
        // Longer than the search for the first delivery takes
        Thread.sleep(100);
        close.begin();
        acknowledge(first);
        assertThat(written(details)).singleElement().satisfies(row ->
                assertThat(first(row)).containsExactly("ACKNOWLEDGED_LATER", "1", "3:10:-1:1", "0"));
    }

    @Test
    public void takesTheDeliveryThatCameFirstAsTheFirst() throws Exception {
        DeliveryDetails details = new DeliveryDetails(2);
        DeliveryDetails.Recent first = details.thread(0, new DeliveryDetails.PodClose());
        DeliveryDetails.Recent second = details.thread(1, new DeliveryDetails.PodClose());
        long nanos = System.nanoTime();
        first.received(7, 1, id(1), nanos);
        second.received(7, 1, id(1), nanos + 1_000);
        // The application counted the second one first, so that the first one is the duplicate
        details.add(DeliveryDetails.Kind.DUPLICATE, TOPIC, 7, 1, id(1), 0, nanos, 3, first);
        first.ended();
        second.ended();
        assertThat(written(details)).singleElement().satisfies(row -> {
            assertThat(first(row)).containsExactly("NEVER", "1", "3:10:-1:1", "0");
            assertThat(row.get(14)).isEqualTo("1");
            // The first one's count isn't the second one's
            assertThat(row.get(4)).isEmpty();
        });
    }

    @Test
    public void givesTheDevicesLastDeliveryBeforeAMessageOutOfOrder() throws Exception {
        DeliveryDetails details = new DeliveryDetails(2);
        long nanos = System.nanoTime();
        details.thread(0, new DeliveryDetails.PodClose()).received(7, 4, id(4), nanos);
        DeliveryDetails.Recent thread = details.thread(1, new DeliveryDetails.PodClose());
        thread.received(7, 5, id(5), nanos + 1);
        thread.received(8, 9, id(9), nanos + 2);
        thread.received(7, 8, id(8), nanos + 3);
        details.add(DeliveryDetails.Kind.OUT_OF_ORDER, TOPIC, 7, 8, id(8), 1, nanos + 3, 1, thread);
        thread.received(7, 9, id(9), nanos + 4);
        thread.ended();
        assertThat(written(details)).singleElement().satisfies(row -> {
            assertThat(row.subList(0, 5)).containsExactly("OUT_OF_ORDER", "NEVER", TOPIC, "7", "1");
            assertThat(first(row)).containsExactly("NEVER", "5", "3:10:-1:5", "1");
            assertThat(row.subList(12, 15)).containsExactly("8", "3:10:-1:8", "1");
        });
    }

    @Test
    public void keepsTheThreadsThatEndedLast() throws Exception {
        DeliveryDetails details = new DeliveryDetails(2);
        DeliveryDetails.Recent oldest = details.thread(0, new DeliveryDetails.PodClose());
        receive(oldest, 1);
        for (int restart = 0; restart < 3; restart++) {
            details.thread(1, new DeliveryDetails.PodClose()).ended();
        }
        oldest.ended();
        DeliveryDetails.Recent next = details.thread(0, new DeliveryDetails.PodClose());
        receiveDuplicate(details, next, 1);
        next.ended();
        assertThat(written(details)).singleElement().satisfies(row -> assertThat(row.get(1)).isEqualTo("NEVER"));
    }

    @Test
    public void isBoundedAndHasMessagesOfUnknownPods() throws Exception {
        assertThat(written(new DeliveryDetails(1))).isEmpty();
        DeliveryDetails details = new DeliveryDetails(1);
        DeliveryDetails.Recent recent = details.thread(0, new DeliveryDetails.PodClose());
        for (int i = 0; i < 20_000; i++) {
            recent.received(7, i, id(i), System.nanoTime());
        }
        // Too long ago, and without the deliveries of its own thread, as with the v4 client
        for (int i = 0; i < 200; i++) {
            details.add(DeliveryDetails.Kind.DUPLICATE, TOPIC, 7, 5, id(5), 3, System.nanoTime(), 0, null);
        }
        List<List<String>> rows = written(details);
        assertThat(rows).hasSize(DeliveryDetails.MAX_DETAILS);
        assertThat(rows.get(0).get(1)).isEqualTo("UNKNOWN");
        assertThat(rows.get(0).subList(5, 12)).containsOnly("");
        assertThat(rows.get(0).subList(12, 15)).containsExactly("5", "3:10:-1:5", "3");
    }

    @Test
    public void neverMixesUpDeliveriesWhileTheirPlacesAreTaken() throws Exception {
        for (int round = 0; round < 50; round++) {
            // The shortest history, of 16 deliveries, which the first thread fills again and again
            DeliveryDetails details = new DeliveryDetails(100_000);
            DeliveryDetails.Recent first = details.thread(0, new DeliveryDetails.PodClose());
            DeliveryDetails.Recent second = details.thread(1, new DeliveryDetails.PodClose());
            CyclicBarrier start = new CyclicBarrier(2);
            List<Throwable> failures = new ArrayList<>();
            Thread receiving = new Thread(() -> {
                try {
                    start.await();
                    // As fast as it can, without the helpers' waits
                    for (int i = 0; i < 20_000; i++) {
                        first.received(7, i, id(i), System.nanoTime());
                        first.acknowledging();
                        first.acknowledged();
                    }
                } catch (Exception e) {
                    failures.add(e);
                }
            });
            receiving.start();
            start.await();
            for (int i = 0; i < DeliveryDetails.MAX_DETAILS; i++) {
                long sequence = Math.max(0, first.lastSequence());
                long nanos = System.nanoTime();
                second.received(7, sequence, id(sequence), nanos);
                details.add(DeliveryDetails.Kind.DUPLICATE, TOPIC, 7, sequence, id(sequence), 1, nanos, 0, second);
                second.acknowledging();
                second.acknowledged();
            }
            receiving.join();
            first.ended();
            second.ended();
            assertThat(failures).isEmpty();
            assertThat(written(details)).hasSize(DeliveryDetails.MAX_DETAILS).allSatisfy(row -> {
                // Every message was acknowledged. One whose place was taken too early is unknown, not another one
                assertThat(row.get(1)).isNotIn("NEVER", "CLOSING", "CLOSED_LATER");
                if (!row.get(5).isEmpty()) {
                    assertThat(row.get(5)).isEqualTo(row.get(12));
                    assertThat(row.get(6)).isEqualTo("3:10:-1:" + row.get(5)).isEqualTo(row.get(13));
                }
            });
        }
    }
}
