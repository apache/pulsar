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
package org.apache.pulsar.client.impl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import io.netty.buffer.ByteBuf;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.client.api.InjectedClientCnxClientBuilder;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.impl.metrics.InstrumentProvider;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker-impl")
public class ConsumerUnsubscribeDisconnectTest extends SharedPulsarBaseTest {

    @DataProvider
    public Object[][] disconnectedBySeek() {
        return new Object[][] {{false}, {true}};
    }

    @Test(timeOut = 60000, dataProvider = "disconnectedBySeek")
    public void testConsumerReconnectsWhenUnsubscribeFailsAfterDisconnect(boolean disconnectedBySeek)
            throws Exception {
        String topic = newTopicName();
        // Each gate holds one request in the client until the gate is completed
        Queue<CompletableFuture<Void>> gates = new ConcurrentLinkedQueue<>();
        ClientBuilderImpl builder = (ClientBuilderImpl) PulsarClient.builder().serviceUrl(getBrokerServiceUrl());
        @Cleanup
        PulsarClient client = InjectedClientCnxClientBuilder.create(builder, (configuration, eventLoopGroup) ->
                new ClientCnx(InstrumentProvider.NOOP, configuration, eventLoopGroup) {
                    @Override
                    CompletableFuture<ProducerResponse> sendRequestWithId(ByteBuf cmd, long requestId) {
                        CompletableFuture<Void> gate = gates.poll();
                        return gate == null ? super.sendRequestWithId(cmd, requestId)
                                : gate.thenCompose(__ -> super.sendRequestWithId(cmd, requestId));
                    }
                });
        @Cleanup
        ConsumerImpl<String> consumer = (ConsumerImpl<String>) client.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("sub")
                .subscribe();
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic).create();

        CompletableFuture<Void> seekGate = new CompletableFuture<>();
        CompletableFuture<Void> seekFuture = CompletableFuture.completedFuture(null);
        if (disconnectedBySeek) {
            gates.add(seekGate);
            seekFuture = consumer.seekAsync(MessageId.earliest);
        }
        CompletableFuture<Void> unsubscribeGate = new CompletableFuture<>();
        gates.add(unsubscribeGate);
        CompletableFuture<Void> unsubscribeFuture = consumer.unsubscribeAsync();
        assertThat(gates).as("requests that were not sent").isEmpty();

        // The broker closes the consumer before it receives the unsubscribe
        if (disconnectedBySeek) {
            seekGate.complete(null);
        } else {
            admin.topics().unload(topic);
        }
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(consumer.getClientCnx()).as("connection after the disconnect").isNull());
        unsubscribeGate.complete(null);
        assertThatThrownBy(() -> unsubscribeFuture.get(10, TimeUnit.SECONDS))
                .hasMessageContaining("Consumer not found");

        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(consumer.isConnected()).as("consumer is connected again").isTrue());
        assertThat(seekFuture).as("seek that disconnected the consumer").succeedsWithin(10, TimeUnit.SECONDS);
        producer.send("message");
        Message<String> message = consumer.receive(10, TimeUnit.SECONDS);
        assertThat(message).as("message sent after the reconnection").isNotNull();
        assertThat(message.getValue()).isEqualTo("message");
    }
}
