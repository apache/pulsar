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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * How a {@code produce} run ends, against a fake client whose sends complete at once. A run with a
 * message limit or a test duration must return as soon as its test threads are done, not at the next
 * tick of its 10 s reporting interval, and only once they have closed their clients.
 */
public class PerformanceProducerEndOfRunTest {

    @Test(timeOut = 30000)
    public void returnsOnceTheMessagesAreSent() throws Exception {
        FakeProducer producer = new FakeProducer();
        producer.arguments.numMessages = 100;

        long elapsedMillis = timeRun(producer);

        assertThat(producer.sends).as("messages sent").hasValue(100);
        assertThat(producer.clientsClosed).as("clients closed").hasValue(2);
        assertThat(producer.closesInterrupted).as("client closes interrupted").hasValue(0);
        assertThat(elapsedMillis).as("run time in ms").isLessThan(5000);
    }

    @Test(timeOut = 30000)
    public void returnsOnceTheTestDurationIsOver() throws Exception {
        FakeProducer producer = new FakeProducer();
        producer.arguments.testTime = 1;

        long elapsedMillis = timeRun(producer);

        assertThat(producer.sends.get()).as("messages sent").isPositive();
        assertThat(producer.clientsClosed).as("clients closed").hasValue(2);
        assertThat(producer.closesInterrupted).as("client closes interrupted").hasValue(0);
        assertThat(elapsedMillis).as("run time in ms").isBetween(1000L, 5000L);
    }

    @Test(timeOut = 30000)
    public void failsAfterBothClientsCloseWhenOneProducerCannotStart() {
        FakeProducer producer = new FakeProducer();
        producer.arguments.numMessages = 10;
        producer.firstProducerFailure = new IllegalStateException("Producer creation failed");

        assertThatThrownBy(producer::run).hasRootCause(producer.firstProducerFailure);
        assertThat(producer.sends).as("messages sent by the other thread").hasValue(5);
        assertThat(producer.clientsClosed).hasValue(2);
        assertThat(producer.closesInterrupted).hasValue(0);
    }

    @Test(timeOut = 30000)
    public void failsAfterProducerCreationWhenTheMessageKeyModeIsInvalid() {
        FakeProducer producer = new FakeProducer();
        producer.arguments.numMessages = 10;
        producer.arguments.messageKeyGenerationMode = "invalid";

        assertThatThrownBy(producer::run).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("messageKeyGenerationMode");
        assertThat(producer.sends).hasValue(0);
        assertThat(producer.clientsClosed).hasValue(2);
    }

    @Test(timeOut = 30000)
    public void ignoresWorkerInterruptEvenWhenTheExceptionLosesItsCause() throws Exception {
        FakeProducer producer = new FakeProducer();
        producer.arguments.numMessages = 10;
        producer.interruptDuringClientCreation = true;

        producer.run();

        assertThat(producer.sends).hasValue(0);
    }

    @DataProvider
    public Object[][] messageLimits() {
        // Below the number of test threads, and not a multiple of it.
        return new Object[][] {{5, 10}, {10, 3}};
    }

    /** The threads' shares of {@code -m} add up to it, and no thread runs without a limit. */
    @Test(dataProvider = "messageLimits", timeOut = 30000)
    public void sendsTheConfiguredNumberOfMessages(int numMessages, int numTestThreads) throws Exception {
        FakeProducer producer = new FakeProducer();
        producer.arguments.numMessages = numMessages;
        producer.arguments.numTestThreads = numTestThreads;
        // Ends the test threads that do not stop at the message limit.
        producer.arguments.testTime = 1;

        producer.run();

        assertThat(producer.sends).as("messages sent").hasValue(numMessages);
    }

    /** At 5 msg/s, each of the 10 threads sends its first message at once and its second one 2 s later. */
    @Test(timeOut = 30000)
    public void keepsToARateBelowTheNumberOfThreads() throws Exception {
        FakeProducer producer = new FakeProducer();
        producer.arguments.msgRate = 5;
        producer.arguments.numTestThreads = 10;
        producer.arguments.numMessages = 20;

        long elapsedMillis = timeRun(producer);

        assertThat(producer.sends).as("messages sent").hasValue(20);
        assertThat(elapsedMillis).as("run time in ms").isGreaterThanOrEqualTo(2000);
    }

    @DataProvider
    public Object[][] runLimits() {
        // The message limit and the test duration in seconds.
        return new Object[][] {{10, 0}, {0, 1}};
    }

    /**
     * At 1 msg/s, each of the 10 threads sends its first message at once and then waits 10 s for its second
     * one. The run ends during that wait, without another message. The acknowledgements arrive after the
     * wait has started, as from a real broker.
     */
    @Test(dataProvider = "runLimits", timeOut = 30000)
    public void endsWhileTheThreadsWaitForTheirNextMessage(int numMessages, int testTime) throws Exception {
        FakeProducer producer = lowRateProducer();
        producer.arguments.numMessages = numMessages;
        producer.arguments.testTime = testTime;

        long elapsedMillis = timeRun(producer);

        assertThat(producer.sends).as("messages sent").hasValue(10);
        assertThat(elapsedMillis).as("run time in ms").isLessThan(5000);
    }

    /** Ctrl-C interrupts the test threads in the same way. */
    @Test(timeOut = 30000)
    public void stopsOnAnInterruptWhileTheThreadsWaitForTheirNextMessage() throws Exception {
        FakeProducer producer = lowRateProducer();
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            executor.submit(() -> timeRun(producer));
            Awaitility.await().untilAsserted(() -> assertThat(producer.sends).hasValue(10));
        } finally {
            executor.shutdownNow();
        }

        assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).as("run ended").isTrue();
        assertThat(producer.sends).as("messages sent").hasValue(10);
    }

    private static FakeProducer lowRateProducer() {
        FakeProducer producer = new FakeProducer();
        producer.arguments.msgRate = 1;
        producer.arguments.numTestThreads = 10;
        producer.ackDelayMillis = 200;
        return producer;
    }

    private static long timeRun(FakeProducer producer) throws Exception {
        long start = System.nanoTime();
        producer.run();
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
    }

    /** Two test threads, each with its own client, and no transactions. */
    private static final class FakeProducer extends PerformanceProducerBase<Object, Object, Void> {
        // A close that takes a while, like a real client's, so that an interrupt would land in it.
        private static final long CLOSE_MILLIS = 500;

        private final AtomicInteger sends = new AtomicInteger();
        private final AtomicInteger clientsClosed = new AtomicInteger();
        private final AtomicInteger closesInterrupted = new AtomicInteger();
        private Throwable firstProducerFailure;
        private boolean interruptDuringClientCreation;
        private long ackDelayMillis;

        FakeProducer() {
            super(new PerformanceProducer());
            arguments.topics = List.of("my-topic");
            arguments.numTestThreads = 2;
            arguments.msgRate = 10_000;
        }

        @Override
        protected Object createClient() {
            if (interruptDuringClientCreation) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Client creation interrupted");
            }
            return new Object();
        }

        @Override
        protected void closeClient(Object client) {
            try {
                Thread.sleep(CLOSE_MILLIS);
                clientsClosed.incrementAndGet();
            } catch (InterruptedException e) {
                closesInterrupted.incrementAndGet();
                Thread.currentThread().interrupt();
            }
        }

        @Override
        protected CompletableFuture<Object> createProducerAsync(Object client, int producerId, String topic) {
            if (producerId == 0 && firstProducerFailure != null) {
                return CompletableFuture.failedFuture(firstProducerFailure);
            }
            return CompletableFuture.completedFuture(new Object());
        }

        @Override
        protected Void newTransaction(Object client) {
            return null;
        }

        @Override
        protected CompletableFuture<Void> commitTransaction(Void transaction) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        protected CompletableFuture<Void> abortTransaction(Void transaction) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        protected CompletableFuture<?> sendMessage(Object producer, byte[] payload, Void transaction,
                                                   String key, Long deliverAfterSeconds) {
            sends.incrementAndGet();
            CompletableFuture<Object> ack = new CompletableFuture<>();
            return ackDelayMillis > 0
                    ? ack.completeOnTimeout(null, ackDelayMillis, TimeUnit.MILLISECONDS)
                    : CompletableFuture.completedFuture(null);
        }

        @Override
        protected boolean isAlreadyClosedException(Throwable cause) {
            return false;
        }
    }
}
