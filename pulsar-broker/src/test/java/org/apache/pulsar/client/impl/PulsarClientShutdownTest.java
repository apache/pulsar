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
import static org.assertj.core.api.SoftAssertions.assertSoftly;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Messages;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Reader;
import org.apache.pulsar.client.api.Schema;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker-impl")
public class PulsarClientShutdownTest extends SharedPulsarBaseTest {

    @DataProvider
    public Object[][] partitioned() {
        return new Object[][]{{false}, {true}};
    }

    @Test(dataProvider = "partitioned", timeOut = 30000)
    public void testShutdownCompletesPendingReceiveAndAckReceipt(boolean partitioned) throws Exception {
        String topic = newTopicName();
        if (partitioned) {
            admin.topics().createPartitionedTopic(topic, 2);
        }
        try (PulsarClient client = newPulsarClient();
             Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                     .topic(topic).enableBatching(false).create()) {
            Consumer<String> consumer = client.newConsumer(Schema.STRING)
                    .topic(topic).subscriptionName("sub")
                    .isAckReceiptEnabled(true)
                    .acknowledgmentGroupTime(1, TimeUnit.HOURS)
                    .subscribe();
            producer.send("msg");
            Message<String> message = consumer.receive(10, TimeUnit.SECONDS);
            assertThat(message).isNotNull();
            CompletableFuture<Void> receipt = consumer.acknowledgeAsync(message);
            CompletableFuture<Message<String>> receive = consumer.receiveAsync();
            assertThat(receipt).isNotDone();
            assertThat(receive).isNotDone();

            client.shutdown();

            assertSoftly(softly -> {
                softly.assertThat(receive).as("pending receive").isCompletedExceptionally();
                // The broker may have acknowledged the group before the connection closed.
                softly.assertThat(receipt).as("grouped ack receipt").isDone();
            });
        }
    }

    @Test(dataProvider = "partitioned", timeOut = 30000)
    public void testShutdownWhileReceiveExecutorIsBusy(boolean partitioned) throws Exception {
        String topic = newTopicName();
        if (partitioned) {
            admin.topics().createPartitionedTopic(topic, 2);
        }
        try (PulsarClient client = newPulsarClient()) {
            ConsumerBase<byte[]> consumer = (ConsumerBase<byte[]>) client.newConsumer()
                    .topic(topic).subscriptionName("sub").subscribe();
            CompletableFuture<Message<byte[]>> pending = consumer.receiveAsync();
            // Keep the executor busy after it registers the first receive until shutdownNow interrupts it.
            CountDownLatch busy = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            consumer.internalPinnedExecutor.execute(() -> {
                busy.countDown();
                try {
                    release.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            try {
                assertThat(busy.await(10, TimeUnit.SECONDS)).isTrue();
                CompletableFuture<Message<byte[]>> queued = consumer.receiveAsync();
                CompletableFuture<Messages<byte[]>> batch = consumer.batchReceiveAsync();

                client.shutdown();

                // Closing must report the same failure whether or not the receive task has run yet.
                assertThat(List.of(pending, queued, batch)).allSatisfy(receive ->
                        assertThat(receive).failsWithin(Duration.ZERO).withThrowableThat().havingCause()
                                .isInstanceOf(PulsarClientException.AlreadyClosedException.class)
                                .withMessageContaining("cleaning and closing the consumers"));
            } finally {
                release.countDown();
            }
        }
    }

    @Test(timeOut = 30000)
    public void testShutdownFailsPendingReadAndSend() throws Exception {
        String topic = newTopicName();
        try (PulsarClient client = newPulsarClient()) {
            Reader<String> reader = client.newReader(Schema.STRING)
                    .topic(topic).startMessageId(MessageId.latest).create();
            Producer<String> producer = client.newProducer(Schema.STRING)
                    .topic(topic).enableBatching(true)
                    .batchingMaxPublishDelay(1, TimeUnit.HOURS)
                    .create();
            CompletableFuture<Message<String>> read = reader.readNextAsync();
            CompletableFuture<MessageId> send = producer.sendAsync("buffered");
            assertThat(read).isNotDone();
            assertThat(send).isNotDone();

            client.shutdown();

            assertSoftly(softly -> {
                softly.assertThat(read).as("pending read").isCompletedExceptionally();
                softly.assertThat(send).as("buffered send").isCompletedExceptionally();
            });
        }
    }
}
