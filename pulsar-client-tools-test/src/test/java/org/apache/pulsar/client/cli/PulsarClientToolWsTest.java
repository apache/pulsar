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
package org.apache.pulsar.client.cli;

import static org.apache.pulsar.broker.BrokerTestUtil.spyWithClassAndConstructorArgs;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import lombok.Cleanup;
import org.apache.pulsar.broker.service.BrokerTestBase;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.metadata.impl.ZKMetadataStore;
import org.apache.pulsar.websocket.WebSocketService;
import org.apache.pulsar.websocket.service.ProxyServer;
import org.apache.pulsar.websocket.service.WebSocketProxyConfiguration;
import org.apache.pulsar.websocket.service.WebSocketServiceStarter;
import org.awaitility.Awaitility;
import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

public class PulsarClientToolWsTest extends BrokerTestBase {

    private ProxyServer proxyServer;
    private WebSocketService service;

    // The tests share a broker and a WebSocket proxy: each one uses a topic of its own
    @BeforeClass
    @Override
    protected void setup() throws Exception {
        super.baseSetup();

        WebSocketProxyConfiguration config = new WebSocketProxyConfiguration();
        config.setWebServicePort(Optional.of(0));
        config.setClusterName("test");
        config.setConfigurationMetadataStoreUrl(GLOBAL_DUMMY_VALUE);
        service = spyWithClassAndConstructorArgs(WebSocketService.class, config);
        doReturn(registerCloseable(new ZKMetadataStore(mockZooKeeperGlobal))).when(service)
                .createConfigMetadataStore(anyString(), anyInt(), anyBoolean());
        proxyServer = new ProxyServer(config);
        WebSocketServiceStarter.start(proxyServer, service);
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        if (service != null) {
            service.close();
        }
        if (proxyServer != null) {
            proxyServer.stop();
        }
        super.internalCleanup();
    }

    @Test(timeOut = 30000)
    public void testWebSocketNonDurableSubscriptionMode() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("serviceUrl", pulsar.getBrokerServiceUrl());
        properties.setProperty("useTls", "false");

        final String topicName = "persistent://my-property/my-ns/topic-" + UUID.randomUUID();

        int numberOfMessages = 10;
        {
            @Cleanup("shutdown")
            ExecutorService executor = Executors.newSingleThreadExecutor();
            CompletableFuture<Void> future = new CompletableFuture<>();
            executor.execute(() -> {
                try {
                    PulsarClientTool pulsarClientToolConsumer = new PulsarClientTool(properties);
                    String[] args = {"consume", "-t", "Exclusive", "-s", "sub-name", "-n",
                            Integer.toString(numberOfMessages), "--hex", "-m", "NonDurable", "-r", "30", topicName};
                    Assert.assertEquals(pulsarClientToolConsumer.run(args), 0);
                    future.complete(null);
                } catch (Throwable t) {
                    future.completeExceptionally(t);
                }
            });

            // Make sure subscription has been created
            Awaitility.await()
                    .pollInterval(Duration.ofMillis(200))
                    .ignoreExceptions().untilAsserted(() -> {
                Assert.assertEquals(admin.topics().getSubscriptions(topicName).size(), 1);
            });

            PulsarClientTool pulsarClientToolProducer = new PulsarClientTool(properties);

            String[] args = {"produce", "--messages", "Have a nice day", "-n", Integer.toString(numberOfMessages), "-r",
                    "20", "-p", "key1=value1", "-p", "key2=value2", "-k", "partition_key", topicName};
            Assert.assertEquals(pulsarClientToolProducer.run(args), 0);
            future.get();
            Assert.assertFalse(future.isCompletedExceptionally());
        }

        // A persistent:// topic uses the v4 client, which really creates a non-durable subscription,
        // so it is removed once the consumer disconnects.
        Awaitility.await()
                .ignoreExceptions().untilAsserted(() -> {
            Assert.assertEquals(admin.topics().getSubscriptions(topicName).size(), 0);
        });
    }

    @Test(timeOut = 30000)
    public void testWebSocketDurableSubscriptionMode() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("serviceUrl", pulsar.getBrokerServiceUrl());
        properties.setProperty("useTls", "false");

        final String topicName = "persistent://my-property/my-ns/topic-" + UUID.randomUUID();

        int numberOfMessages = 10;
        {
            @Cleanup("shutdown")
            ExecutorService executor = Executors.newSingleThreadExecutor();
            CompletableFuture<Void> future = new CompletableFuture<>();
            executor.execute(() -> {
                try {
                    PulsarClientTool pulsarClientToolConsumer = new PulsarClientTool(properties);
                    String[] args = {"consume", "-t", "Exclusive", "-s", "sub-name", "-n",
                            Integer.toString(numberOfMessages), "--hex", "-m", "Durable", "-r", "30", topicName};
                    Assert.assertEquals(pulsarClientToolConsumer.run(args), 0);
                    future.complete(null);
                } catch (Throwable t) {
                    future.completeExceptionally(t);
                }
            });

            // Make sure subscription has been created
            Awaitility.await()
                    .pollInterval(Duration.ofMillis(200))
                    .ignoreExceptions().untilAsserted(() -> {
                Assert.assertEquals(admin.topics().getSubscriptions(topicName).size(), 1);
            });

            PulsarClientTool pulsarClientToolProducer = new PulsarClientTool(properties);

            String[] args = {"produce", "--messages", "Have a nice day", "-n", Integer.toString(numberOfMessages), "-r",
                    "20", "-p", "key1=value1", "-p", "key2=value2", "-k", "partition_key", topicName};
            Assert.assertEquals(pulsarClientToolProducer.run(args), 0);
            future.get();
            Assert.assertFalse(future.isCompletedExceptionally());
        }

        //wait for close
        Thread.sleep(2000);
        List<String> subscriptions = admin.topics().getSubscriptions(topicName);
        Assert.assertNotNull(subscriptions);
        Assert.assertEquals(subscriptions.size(), 1);
    }

    @Test(timeOut = 30000)
    public void testWebSocketReader() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("serviceUrl", pulsar.getBrokerServiceUrl());
        properties.setProperty("useTls", "false");

        final String topicName = "persistent://my-property/my-ns/topic-" + UUID.randomUUID();

        int numberOfMessages = 10;
        {
            @Cleanup("shutdown")
            ExecutorService executor = Executors.newSingleThreadExecutor();
            CompletableFuture<Void> future = new CompletableFuture<>();
            executor.execute(() -> {
                try {
                    PulsarClientTool pulsarClientToolReader = new PulsarClientTool(properties);
                    String[] args = {"read", "-m", "latest", "-n", Integer.toString(numberOfMessages), "--hex", "-r",
                            "30", topicName};
                    Assert.assertEquals(pulsarClientToolReader.run(args), 0);
                    future.complete(null);
                } catch (Throwable t) {
                    future.completeExceptionally(t);
                }
            });

            // Make sure subscription has been created
            Awaitility.await()
                    .pollInterval(Duration.ofMillis(200))
                    .ignoreExceptions().untilAsserted(() -> {
                Assert.assertEquals(admin.topics().getSubscriptions(topicName).size(), 1);
                Assert.assertTrue(admin.topics().getSubscriptions(topicName).get(0).startsWith("reader-"));
            });

            PulsarClientTool pulsarClientToolProducer = new PulsarClientTool(properties);

            String[] args = {"produce", "--messages", "Have a nice day", "-n", Integer.toString(numberOfMessages), "-r",
                    "20", "-p", "key1=value1", "-p", "key2=value2", "-k", "partition_key", topicName};
            Assert.assertEquals(pulsarClientToolProducer.run(args), 0);
            future.get();
            Assert.assertFalse(future.isCompletedExceptionally());
        }

        Awaitility.await()
                .ignoreExceptions().untilAsserted(() -> {
            Assert.assertEquals(admin.topics().getSubscriptions(topicName).size(), 0);
        });
    }

    private Properties webSocketProperties() {
        Properties properties = new Properties();
        properties.setProperty("serviceUrl",
                "ws://localhost:" + proxyServer.getListenPortHTTP().get() + "/");
        properties.setProperty("useTls", "false");
        return properties;
    }

    private static String runCapturingStdout(Properties properties, String... args) {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        PrintStream originalOut = System.out;
        System.setOut(new PrintStream(output, true, StandardCharsets.UTF_8));
        try {
            Assert.assertEquals(new PulsarClientTool(properties).run(args), 0);
        } finally {
            System.setOut(originalOut);
        }
        return output.toString(StandardCharsets.UTF_8);
    }

    @Test(timeOut = 30000)
    public void testWebSocketConsumeNumMessagesDoesNotConsumeExtraBacklog() throws Exception {
        final String topicName = "persistent://my-property/my-ns/ws-consume-n-" + UUID.randomUUID();
        final String subscription = "my-sub";
        admin.topics().createNonPartitionedTopic(topicName);
        admin.topics().createSubscription(topicName, subscription, MessageId.earliest);

        final int numberOfMessages = 100;
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topicName)
                .enableBatching(false)
                .create();
        for (int i = 0; i < numberOfMessages; i++) {
            producer.send("message-" + i);
        }

        String output = runCapturingStdout(webSocketProperties(),
                "consume", "-s", subscription, "-n", "1", topicName);
        Assert.assertTrue(output.contains("message-0") || output.contains(
                Base64.getEncoder().encodeToString("message-0".getBytes(StandardCharsets.UTF_8))), output);

        Awaitility.await().untilAsserted(() -> Assert.assertEquals(
                admin.topics().getStats(topicName).getSubscriptions().get(subscription).getMsgBacklog(),
                numberOfMessages - 1));
    }

    @Test(timeOut = 30000)
    public void testWebSocketConsumeRateAndNumMessagesBoundBacklog() throws Exception {
        final String topicName = "persistent://my-property/my-ns/ws-consume-r-" + UUID.randomUUID();
        final String subscription = "my-sub";
        admin.topics().createNonPartitionedTopic(topicName);
        admin.topics().createSubscription(topicName, subscription, MessageId.earliest);

        final int numberOfMessages = 100;
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topicName)
                .enableBatching(false)
                .create();
        for (int i = 0; i < numberOfMessages; i++) {
            producer.send("message-" + i);
        }

        runCapturingStdout(webSocketProperties(),
                "consume", "-s", subscription, "-n", "2", "-r", "2", topicName);

        Awaitility.await().untilAsserted(() -> Assert.assertEquals(
                admin.topics().getStats(topicName).getSubscriptions().get(subscription).getMsgBacklog(),
                numberOfMessages - 2));
    }

    @Test(timeOut = 30000)
    public void testWebSocketReaderReadsOnlyRequestedMessages() throws Exception {
        final String topicName = "persistent://my-property/my-ns/ws-read-n-" + UUID.randomUUID();
        admin.topics().createNonPartitionedTopic(topicName);

        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topicName)
                .enableBatching(false)
                .create();
        for (int i = 0; i < 5; i++) {
            producer.send("ws-read-" + i);
        }

        String output = runCapturingStdout(webSocketProperties(),
                "read", "-m", "earliest", "-n", "2", topicName);
        for (int i = 0; i < 2; i++) {
            String encoded = Base64.getEncoder().encodeToString(("ws-read-" + i).getBytes(StandardCharsets.UTF_8));
            Assert.assertTrue(output.contains(encoded), output);
        }
        String third = Base64.getEncoder().encodeToString("ws-read-2".getBytes(StandardCharsets.UTF_8));
        Assert.assertFalse(output.contains(third), output);
    }
}
