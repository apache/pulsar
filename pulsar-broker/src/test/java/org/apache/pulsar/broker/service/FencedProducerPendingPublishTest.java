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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import lombok.Cleanup;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerAccessMode;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException.ProducerFencedException;
import org.apache.pulsar.client.api.Reader;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.impl.ClientCnx;
import org.apache.pulsar.client.impl.ProducerImpl;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class FencedProducerPendingPublishTest extends BrokerTestBase {

    @BeforeClass
    @Override
    protected void setup() throws Exception {
        baseSetup();
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        internalCleanup();
    }

    @DataProvider(name = "fencedAccessMode")
    public static Object[][] fencedAccessMode() {
        return new Object[][] {
                { ProducerAccessMode.Shared },
                { ProducerAccessMode.Exclusive },
                { ProducerAccessMode.ExclusiveWithFencing },
        };
    }

    @Test(dataProvider = "fencedAccessMode")
    public void testFencingAnswersPendingPublishOfFencedProducer(ProducerAccessMode fencedAccessMode)
            throws Exception {
        String fencedTopic = "persistent://" + newTopicName();
        String otherTopic = "persistent://" + newTopicName();

        @Cleanup
        PulsarClient fencedClient = PulsarClient.builder().serviceUrl(pulsar.getBrokerServiceUrl()).build();
        ProducerImpl<String> fenced = (ProducerImpl<String>) fencedClient.newProducer(Schema.STRING)
                .topic(fencedTopic)
                .accessMode(fencedAccessMode)
                .enableBatching(false)
                .create();
        ProducerImpl<String> otherProducer = (ProducerImpl<String>) fencedClient.newProducer(Schema.STRING)
                .topic(otherTopic)
                .enableBatching(false)
                .create();
        fenced.send("before-fencing");
        ClientCnx cnx = fenced.getClientCnx();
        assertThat(otherProducer.getClientCnx()).as("connection of the producer on the other topic").isSameAs(cnx);
        AbstractTopic brokerTopic = (AbstractTopic) pulsar.getBrokerService().getTopicReference(fencedTopic)
                .orElseThrow();
        var brokerFenced = brokerTopic.getProducers().get(fenced.getProducerName());

        CompletableFuture<Void> bookKeeperAck = pulsarTestContext.getMockBookKeeper().addEntryResponseGate();
        CompletableFuture<MessageId> pending = fenced.sendAsync("pending-at-fencing");
        Awaitility.await().untilAsserted(() ->
                assertThat(brokerFenced.getPendingPublishAcks()).as("pending publishes of the fenced producer")
                        .isEqualTo(1L));

        @Cleanup
        PulsarClient fencingClient = PulsarClient.builder().serviceUrl(pulsar.getBrokerServiceUrl()).build();
        @Cleanup
        Producer<String> fencing = fencingClient.newProducer(Schema.STRING)
                .topic(fencedTopic)
                .accessMode(ProducerAccessMode.ExclusiveWithFencing)
                .create();
        var brokerFencing = brokerTopic.getProducers().get(fencing.getProducerName());
        assertThat(brokerFencing).as("producer that fenced").isNotNull();

        CompletableFuture<MessageId> afterFencing = fenced.sendAsync("after-fencing");
        // The broker handles the messages of a connection in order, so it has handled the message above when it
        // answers the message below
        otherProducer.send("after-fencing");
        // An error for the message of the fenced producer would make the client reconnect that producer now
        Awaitility.await().during(500, TimeUnit.MILLISECONDS).atMost(5, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(fenced.isConnected()).as("fenced producer is connected while its publish is pending")
                        .isTrue());
        assertThat(pending).as("publish that is pending at the fencing, before its BookKeeper ack").isNotDone();
        bookKeeperAck.complete(null);

        assertThat(pending)
                .as("publish that was pending at the fencing")
                .succeedsWithin(10, TimeUnit.SECONDS);
        if (fencedAccessMode != ProducerAccessMode.Shared) {
            assertThat(afterFencing)
                    .as("publish of the fenced producer after the fencing")
                    .failsWithin(10, TimeUnit.SECONDS)
                    .withThrowableOfType(ExecutionException.class)
                    .withCauseInstanceOf(ProducerFencedException.class);
        }
        assertThat(brokerTopic.getProducers().get(fencing.getProducerName()))
                .as("producer that fenced, after the reconnect of the fenced producer")
                .isSameAs(brokerFencing);
        assertThat(otherProducer.getClientCnx()).as("connection of the producer on the other topic").isSameAs(cnx);
        assertThat(cnx.ctx().channel().isActive()).as("connection of the fenced producer is active").isTrue();

        @Cleanup
        Reader<String> reader = pulsarClient.newReader(Schema.STRING)
                .topic(fencedTopic)
                .startMessageId(MessageId.earliest)
                .create();
        List<String> stored = new ArrayList<>();
        while (reader.hasMessageAvailable()) {
            Message<String> message = reader.readNext(10, TimeUnit.SECONDS);
            assertThat(message).as("message on the topic of the fenced producer").isNotNull();
            stored.add(message.getValue());
        }
        assertThat(stored).as("messages on the topic of the fenced producer")
                .containsExactly("before-fencing", "pending-at-fencing");
    }

    @Test
    public void testProducerFencedBeforeItsCreateResponseDoesNotTakeTheTopicBack() throws Exception {
        String topicName = "persistent://" + newTopicName();
        pulsarClient.newProducer(Schema.STRING).topic(topicName).create().close();
        var topics = pulsar.getBrokerService().getTopics();
        AbstractTopic brokerTopic = spy((AbstractTopic) topics.get(topicName).join().orElseThrow());
        // Holds the result of the first add. The producer is on the topic then, and its connection has not got the
        // task that answers the create request.
        CompletableFuture<Void> createResponseGate = new CompletableFuture<>();
        AtomicBoolean firstAdd = new AtomicBoolean(true);
        doAnswer(invocation -> {
            @SuppressWarnings("unchecked")
            CompletableFuture<Optional<Long>> added =
                    (CompletableFuture<Optional<Long>>) invocation.callRealMethod();
            return firstAdd.compareAndSet(true, false)
                    ? added.thenCombine(createResponseGate, (epoch, ignore) -> epoch)
                    : added;
        }).when(brokerTopic).addProducer(any(), any());
        topics.put(topicName, CompletableFuture.completedFuture(Optional.of(brokerTopic)));

        @Cleanup
        PulsarClient fencedClient = PulsarClient.builder().serviceUrl(pulsar.getBrokerServiceUrl()).build();
        CompletableFuture<Producer<String>> fencedCreated = fencedClient.newProducer(Schema.STRING)
                .topic(topicName)
                .accessMode(ProducerAccessMode.ExclusiveWithFencing)
                .enableBatching(false)
                .createAsync();
        Awaitility.await().untilAsserted(() ->
                assertThat(brokerTopic.getProducers()).as("producers on the topic").hasSize(1));

        @Cleanup
        PulsarClient fencingClient = PulsarClient.builder().serviceUrl(pulsar.getBrokerServiceUrl()).build();
        @Cleanup
        Producer<String> fencing = fencingClient.newProducer(Schema.STRING)
                .topic(topicName)
                .accessMode(ProducerAccessMode.ExclusiveWithFencing)
                .create();
        var brokerFencing = brokerTopic.getProducers().get(fencing.getProducerName());
        assertThat(brokerFencing).as("producer that fenced").isNotNull();

        createResponseGate.complete(null);

        // The create fails when the client handles the close command before it completes the create. Otherwise the
        // send fails, when the broker has rejected the reconnect of the fenced producer.
        assertThat(fencedCreated.thenCompose(fenced -> fenced.sendAsync("after-fencing")))
                .as("create and send of the producer that was fenced before its create response")
                .failsWithin(10, TimeUnit.SECONDS)
                .withThrowableOfType(ExecutionException.class)
                .withCauseInstanceOf(ProducerFencedException.class);
        assertThat(brokerTopic.getProducers().get(fencing.getProducerName()))
                .as("producer that fenced, after the reconnect of the fenced producer")
                .isSameAs(brokerFencing);
        fencing.send("after-fencing");
    }
}
