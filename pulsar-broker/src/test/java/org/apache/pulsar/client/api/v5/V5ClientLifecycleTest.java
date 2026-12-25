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
package org.apache.pulsar.client.api.v5;

import static org.assertj.core.api.Assertions.assertThat;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import java.lang.reflect.Field;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.apache.pulsar.client.api.v5.config.TransactionPolicy;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.assertj.core.api.SoftAssertions;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Coverage for V5 {@link PulsarClient} lifecycle entry points that the
 * existing test suite doesn't exercise: {@link PulsarClient#closeAsync()},
 * {@link PulsarClient#shutdown()}, and {@link PulsarClient#newTransactionAsync()}.
 *
 * <p>The synchronous {@code close()} and {@code newTransaction()} are already
 * exercised heavily by every other V5 test (close via {@code @Cleanup} /
 * {@code @AfterClass}, transactions via {@link V5TransactionTest}). The async /
 * shutdown variants share most of the v4 plumbing, but had no direct coverage
 * — these tests pin the contract.
 */
public class V5ClientLifecycleTest extends V5ClientBaseTest {

    @Test
    public void testCloseAsyncCompletes() throws Exception {
        PulsarClient client = newV5Client();
        Object v4Client = readField(client, "v4Client");
        assertTrue(v4Client instanceof PulsarClientImpl,
                "expected v4Client to be a PulsarClientImpl, got " + v4Client.getClass());

        client.closeAsync().get(10, java.util.concurrent.TimeUnit.SECONDS);
        assertTrue(((PulsarClientImpl) v4Client).isClosed(),
                "underlying v4 client must be closed after closeAsync()");
    }

    @Test
    public void testShutdownDelegatesToV4() throws Exception {
        // shutdown() is the v4 "fast" path: stops executors and releases connections
        // without waiting for pending operations. The contract for V5 here is just
        // "delegate to v4 without throwing"; observable post-shutdown behaviour
        // is v4's responsibility and is exercised by the v4 test suite. This
        // test pins the V5 → v4 delegation.
        PulsarClient client = newV5Client();
        client.shutdown();
        // Calling shutdown() again must remain side-effect-free and not throw.
        client.shutdown();
    }

    @Test
    public void testNewTransactionAsyncReturnsOpenTransaction() throws Exception {
        // Need a client with transactions enabled — the shared v5Client doesn't.
        PulsarClient client = track(PulsarClient.builder()
                .serviceUrl(getBrokerServiceUrl())
                .transactionPolicy(TransactionPolicy.builder().timeout(Duration.ofMinutes(1)).build())
                .build());

        Transaction txn = client.newTransactionAsync()
                .get(10, java.util.concurrent.TimeUnit.SECONDS);
        assertNotNull(txn, "newTransactionAsync() future must resolve to a Transaction");
        assertEquals(txn.state(), Transaction.State.OPEN,
                "freshly opened transaction must be in OPEN state");
        // Clean up — abort to leave no dangling txn on the broker.
        txn.abort();
    }

    @DataProvider(name = "consumersAndCloses")
    public Object[][] consumersAndCloses() {
        return new Object[][]{
                {"queue", "close"},
                {"namespaceQueue", "close"},
                {"stream", "close"},
                {"namespaceStream", "close"},
                {"checkpoint", "close"},
                {"stream", "closeAsync"},
                {"stream", "shutdown"},
        };
    }

    /** Closing the client must end the pending receives of its consumers, as closing the consumer does. */
    @Test(dataProvider = "consumersAndCloses")
    public void testClosingClientFailsPendingReceives(String consumerType, String closeMethod) throws Exception {
        String topic = newScalableTopic(1);
        PulsarClient client = newV5Client();
        ReceiveCalls consumer = subscribe(client, consumerType, topic);

        Map<String, Future<?>> receives = new LinkedHashMap<>();
        consumer.asyncReceives().forEach((name, receive) -> receives.put(name, receive.get()));
        FutureTask<Message<String>> blockingReceive = new FutureTask<>(consumer.blockingReceive());
        receives.put("receive()", blockingReceive);
        Thread receiver = new Thread(blockingReceive, "blocked-receiver");
        receiver.setDaemon(true);
        receiver.start();
        try {
            Awaitility.await().until(() -> receiver.getState() == Thread.State.WAITING);

            switch (closeMethod) {
                case "close" -> client.close();
                case "closeAsync" -> client.closeAsync().get(10, TimeUnit.SECONDS);
                case "shutdown" -> client.shutdown();
                default -> throw new IllegalArgumentException(closeMethod);
            }

            SoftAssertions.assertSoftly(softly -> receives.forEach((name, receive) ->
                    softly.assertThat(receive).as(name).failsWithin(Duration.ofSeconds(10))
                            .withThrowableOfType(ExecutionException.class)
                            .withCauseInstanceOf(PulsarClientException.AlreadyClosedException.class)));

            // The consumer is closed: receiving again fails, and closing it again does nothing.
            assertThat(consumer.asyncReceives().get("async receive()").get()).failsWithin(Duration.ofSeconds(10))
                    .withThrowableOfType(ExecutionException.class)
                    .withCauseInstanceOf(PulsarClientException.AlreadyClosedException.class);
            assertThat(consumer.close().get()).succeedsWithin(Duration.ofSeconds(10));
        } finally {
            receiver.interrupt();
        }
    }

    /** The receive methods and the close of a consumer, whatever its type. */
    private record ReceiveCalls(Callable<Message<String>> blockingReceive,
                                Map<String, Supplier<CompletableFuture<?>>> asyncReceives,
                                Supplier<CompletableFuture<Void>> close) {
    }

    private ReceiveCalls subscribe(PulsarClient client, String consumerType, String topic) throws Exception {
        Duration timeout = Duration.ofMinutes(5);
        switch (consumerType) {
            case "queue", "namespaceQueue" -> {
                QueueConsumerBuilder<String> builder = client.newQueueConsumer(Schema.string()).subscriptionName("sub");
                QueueConsumer<String> consumer = (consumerType.equals("queue")
                        ? builder.topic(topic) : builder.namespace(getNamespace())).subscribe();
                return new ReceiveCalls(consumer::receive,
                        Map.of("async receive()", () -> consumer.async().receive()),
                        () -> consumer.async().close());
            }
            case "stream", "namespaceStream" -> {
                StreamConsumerBuilder<String> builder =
                        client.newStreamConsumer(Schema.string()).subscriptionName("sub");
                StreamConsumer<String> consumer = (consumerType.equals("stream")
                        ? builder.topic(topic) : builder.namespace(getNamespace())).subscribe();
                return new ReceiveCalls(consumer::receive,
                        Map.of("async receive()", () -> consumer.async().receive(),
                                "async receive(timeout)", () -> consumer.async().receive(timeout),
                                "async receiveMulti()", () -> consumer.async().receiveMulti(10, timeout)),
                        () -> consumer.async().close());
            }
            case "checkpoint" -> {
                CheckpointConsumer<String> consumer = client.newCheckpointConsumer(Schema.string())
                        .topic(topic).startPosition(Checkpoint.earliest()).create();
                return new ReceiveCalls(consumer::receive,
                        Map.of("async receive()", () -> consumer.async().receive(),
                                "async receive(timeout)", () -> consumer.async().receive(timeout),
                                "async receiveMulti()", () -> consumer.async().receiveMulti(10, timeout)),
                        () -> consumer.async().close());
            }
            default -> throw new IllegalArgumentException(consumerType);
        }
    }

    // --- Helpers ---

    private static Object readField(Object target, String name) throws Exception {
        Field f = target.getClass().getDeclaredField(name);
        f.setAccessible(true);
        return f.get(target);
    }
}
