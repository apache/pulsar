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
package org.apache.pulsar.broker.service;

import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.pulsar.broker.intercept.BrokerInterceptorWithClassLoader;
import org.apache.pulsar.broker.intercept.MockBrokerInterceptor;
import org.apache.pulsar.broker.testcontext.PulsarTestContext;
import org.apache.pulsar.client.api.ProducerConsumerBase;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.common.nar.NarClassLoader;
import org.awaitility.Awaitility;
import org.mockito.Mockito;
import org.testng.annotations.AfterClass;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class BrokerInterceptorProducerCloseOrderingTest extends ProducerConsumerBase {

    @BeforeClass(alwaysRun = true)
    @Override
    public void setup() throws Exception {
        conf.setSystemTopicEnabled(false);
        conf.setTopicLevelPoliciesEnabled(false);
        enableBrokerInterceptor = true;
        super.internalSetup();
        super.producerBaseSetup();
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @AfterMethod(alwaysRun = true)
    public void resetInterceptor() {
        ProducerCloseOrderingBrokerInterceptor.reset();
    }

    @Override
    protected void customizeMainPulsarTestContextBuilder(PulsarTestContext.Builder pulsarTestContextBuilder) {
        NarClassLoader narClassLoader = Mockito.mock(NarClassLoader.class,
                delegatesTo(new URLClassLoader(new URL[0], getClass().getClassLoader())));
        pulsarTestContextBuilder.brokerInterceptor(
                new BrokerInterceptorWithClassLoader(new ProducerCloseOrderingBrokerInterceptor(), narClassLoader));
    }

    @Test(timeOut = 60_000)
    public void testProducerClosedAfterMessageProducedOnGracefulCloseWithPendingAck() throws Exception {
        String topic = "persistent://public/default/producer-close-ordering-" + UUID.randomUUID();
        var clientProducer = pulsarClient.newProducer(Schema.STRING).topic(topic).create();
        Producer brokerProducer = pulsar.getBrokerService().getTopicReference(topic).orElseThrow()
                .getProducers().values().iterator().next();

        // Hold the bookie add response so the publish stays pending without blocking the connection's event loop:
        // MessagePublishContext.run() is not queued until the gate opens.
        CompletableFuture<Void> addResponseGate = pulsarTestContext.getMockBookKeeper().addEntryResponseGate();
        CompletableFuture<?> inFlight;
        CompletableFuture<Void> closeFuture;
        try {
            inFlight = clientProducer.sendAsync("payload");
            Awaitility.await().until(() -> brokerProducer.getPendingPublishAcks() == 1);

            // The close request is processed while the ack is still pending, so the broker defers closeNow
            closeFuture = clientProducer.closeAsync();
            Awaitility.await().until(brokerProducer::isClosed);
            assertEquals(brokerProducer.getPendingPublishAcks(), 1);
            assertFalse(closeFuture.isDone());
            assertTrue(ProducerCloseOrderingBrokerInterceptor.LIFECYCLE_EVENTS.isEmpty());
        } finally {
            // Always release the gate: left armed on the shared mock BookKeeper, it would hang later tests and cleanup
            addResponseGate.complete(null);
        }
        inFlight.get(30, TimeUnit.SECONDS);
        closeFuture.get(30, TimeUnit.SECONDS);

        Awaitility.await().untilAsserted(() -> assertEquals(ProducerCloseOrderingBrokerInterceptor.LIFECYCLE_EVENTS,
                List.of(ProducerCloseOrderingBrokerInterceptor.MESSAGE_PRODUCED,
                        ProducerCloseOrderingBrokerInterceptor.PRODUCER_CLOSED)));
    }

    @Test(timeOut = 30_000)
    public void testGracefulCloseWhenMessageProducedThrows() throws Exception {
        ProducerCloseOrderingBrokerInterceptor.FAIL_MESSAGE_PRODUCED.set(true);
        String topic = "persistent://public/default/producer-close-msg-fail-" + UUID.randomUUID();
        var clientProducer = pulsarClient.newProducer(Schema.STRING).topic(topic).create();
        clientProducer.send("payload");
        clientProducer.closeAsync().get(10, TimeUnit.SECONDS);
    }

    /** Records the order of {@code messageProduced} and {@code producerClosed}; can make messageProduced throw. */
    static final class ProducerCloseOrderingBrokerInterceptor extends MockBrokerInterceptor {

        static final String MESSAGE_PRODUCED = "messageProduced";
        static final String PRODUCER_CLOSED = "producerClosed";

        static final List<String> LIFECYCLE_EVENTS = new CopyOnWriteArrayList<>();
        static final AtomicBoolean FAIL_MESSAGE_PRODUCED = new AtomicBoolean(false);

        static void reset() {
            LIFECYCLE_EVENTS.clear();
            FAIL_MESSAGE_PRODUCED.set(false);
        }

        @Override
        public void producerClosed(ServerCnx cnx, Producer producer, Map<String, String> metadata) {
            LIFECYCLE_EVENTS.add(PRODUCER_CLOSED);
        }

        @Override
        public void messageProduced(ServerCnx cnx, Producer producer, long startTimeNs, long ledgerId, long entryId,
                                    Topic.PublishContext publishContext) {
            if (FAIL_MESSAGE_PRODUCED.get()) {
                throw new RuntimeException("fail messageProduced");
            }
            LIFECYCLE_EVENTS.add(MESSAGE_PRODUCED);
        }
    }
}
