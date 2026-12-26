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
package org.apache.pulsar.broker.service.persistent;

import static org.assertj.core.api.Assertions.assertThat;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerConsumerBase;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class DedupChunkedMessagesTest extends ProducerConsumerBase {
    @BeforeMethod
    @Override
    protected void setup() throws Exception {
        conf.setBrokerDeduplicationEnabled(true);
        super.internalSetup();
        super.producerBaseSetup();
    }

    @AfterMethod(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @DataProvider
    public Object[][] blockIfQueueFull() {
        return new Object[][] {{true}, {false}};
    }

    @Test(dataProvider = "blockIfQueueFull", timeOut = 120_000)
    public void messagesOfTwoThreadsAreReceived(boolean blockIfQueueFull) throws Exception {
        String topic = "persistent://my-property/my-ns/chunks-" + blockIfQueueFull;
        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic).subscriptionName("sub").subscribe();
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).enableBatching(false).enableChunking(true)
                .chunkMaxMessageSize(2000).maxPendingMessages(5000).blockIfQueueFull(blockIfQueueFull)
                .sendTimeout(0, TimeUnit.SECONDS).create();
        List<CompletableFuture<MessageId>> large = new ArrayList<>();
        List<CompletableFuture<MessageId>> small = new ArrayList<>();
        Thread thread = new Thread(() -> {
            for (int i = 0; i < 6; i++) {
                large.add(producer.sendAsync(("large-" + i + "|" + "x".repeat(100_000)).getBytes()));
            }
        });
        thread.start();
        for (int i = 0; i < 12; i++) {
            small.add(producer.sendAsync(("small-" + i + "|").getBytes()));
            Thread.sleep(3);
        }
        thread.join();

        Set<String> received = new HashSet<>();
        Message<byte[]> message;
        while (received.size() < 18 && (message = consumer.receive(15, TimeUnit.SECONDS)) != null) {
            received.add(new String(message.getData()).split("\\|")[0]);
            consumer.acknowledge(message);
        }
        assertThat(received).hasSize(18);
        assertThat(large).allMatch(CompletableFuture::isDone);
        assertThat(small).allMatch(CompletableFuture::isDone);
    }

    @Test(timeOut = 120_000)
    public void concurrentChunkedSendersWithSmallQueue() throws Exception {
        String topic = "persistent://my-property/my-ns/chunks-small-queue";
        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic).subscriptionName("sub").subscribe();
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).enableBatching(false).enableChunking(true)
                .chunkMaxMessageSize(1000).maxPendingMessages(2).blockIfQueueFull(true)
                .sendTimeout(0, TimeUnit.SECONDS).create();
        int numThreads = 4;
        int messagesPerThread = 2;
        ExecutorService executor = Executors.newFixedThreadPool(numThreads);
        try {
            List<CompletableFuture<MessageId>> sends = new ArrayList<>();
            for (int t = 0; t < numThreads; t++) {
                int threadId = t;
                for (int i = 0; i < messagesPerThread; i++) {
                    int messageId = i;
                    sends.add(CompletableFuture.supplyAsync(() -> {
                        try {
                            return producer.send(("message-" + threadId + "-" + messageId + "|"
                                    + "x".repeat(20_000)).getBytes());
                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                    }, executor));
                }
            }
            CompletableFuture.allOf(sends.toArray(new CompletableFuture[0])).get(60, TimeUnit.SECONDS);
            Set<String> received = new HashSet<>();
            int expected = numThreads * messagesPerThread;
            Message<byte[]> message;
            while (received.size() < expected && (message = consumer.receive(30, TimeUnit.SECONDS)) != null) {
                received.add(new String(message.getData()).split("\\|")[0]);
                consumer.acknowledge(message);
            }
            assertThat(received).hasSize(expected);
        } finally {
            executor.shutdownNow();
        }
    }
}
