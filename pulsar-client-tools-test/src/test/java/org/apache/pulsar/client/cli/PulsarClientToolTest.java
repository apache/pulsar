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

import static org.assertj.core.api.Assertions.assertThat;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import lombok.AllArgsConstructor;
import lombok.Cleanup;
import lombok.NoArgsConstructor;
import org.apache.pulsar.broker.service.BrokerTestBase;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProxyProtocol;
import org.apache.pulsar.client.api.Reader;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.impl.BatchMessageIdImpl;
import org.apache.pulsar.common.policies.data.ScalableSubscriptionType;
import org.apache.pulsar.common.policies.data.TenantInfoImpl;
import org.apache.pulsar.common.schema.KeyValue;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.awaitility.Awaitility;
import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class PulsarClientToolTest extends BrokerTestBase {

    // The tests share a broker: each one uses topics of its own
    @BeforeClass
    @Override
    public void setup() throws Exception {
        super.baseSetup();
    }

    @AfterClass(alwaysRun = true)
    @Override
    public void cleanup() throws Exception {
        super.internalCleanup();
    }

    @Test
    public void testInitialization() throws InterruptedException, ExecutionException, PulsarAdminException {

        Properties properties = new Properties();
        properties.setProperty("serviceUrl", pulsar.getBrokerServiceUrl());
        properties.setProperty("useTls", "false");
        properties.setProperty("memoryLimit", "10M");

        String tenantName = UUID.randomUUID().toString();

        TenantInfoImpl tenantInfo = createDefaultTenantInfo();
        admin.tenants().createTenant(tenantName, tenantInfo);
        admin.namespaces().createNamespace(tenantName + "/ns");

        String topicName = String.format("persistent://%s/ns/topic", tenantName);

        int numberOfMessages = 10;

        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newSingleThreadExecutor();

        CompletableFuture<Void> future = new CompletableFuture<Void>();
        executor.execute(() -> {
            PulsarClientTool pulsarClientToolConsumer;
            try {
                pulsarClientToolConsumer = new PulsarClientTool(properties);
                String[] args = { "consume", "-t", "Exclusive", "-s", "sub-name", "-n",
                        Integer.toString(numberOfMessages), "--hex", "-r", "30", topicName };
                Assert.assertEquals(pulsarClientToolConsumer.run(args), 0);
                Assert.assertEquals(pulsarClientToolConsumer.rootParams.memoryLimit, 10 * 1024 * 1024);
                future.complete(null);
            } catch (Throwable t) {
                future.completeExceptionally(t);
            }
        });
        Awaitility.await()
                .ignoreExceptions()
                .until(()->admin.topics().getSubscriptions(topicName).size() == 1);

        PulsarClientTool pulsarClientToolProducer = new PulsarClientTool(properties);

        String[] args = { "produce", "--messages", "Have a nice day", "-n", Integer.toString(numberOfMessages), "-r",
                "20", "-p", "key1=value1", "-p", "key2=value2", "-k", "partition_key", topicName };
        Assert.assertEquals(pulsarClientToolProducer.run(args), 0);
        Assert.assertEquals(pulsarClientToolProducer.rootParams.memoryLimit, 10 * 1024 * 1024);

        future.get();
    }

    @Test(timeOut = 20000)
    public void testNonDurableSubscribe() throws Exception {

        Properties properties = new Properties();
        properties.setProperty("serviceUrl", pulsar.getBrokerServiceUrl());
        properties.setProperty("useTls", "false");

        final String topicName = getTopicWithRandomSuffix("non-durable");
        admin.topics().createNonPartitionedTopic(topicName);

        int numberOfMessages = 10;
        @Cleanup("shutdownNow")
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
        retryStrategically((test) -> {
            try {
                return admin.topics().getSubscriptions(topicName).size() == 1;
            } catch (Exception e) {
                return false;
            }
        }, 10, 500);

        assertEquals(admin.topics().getSubscriptions(topicName).size(), 1);
        PulsarClientTool pulsarClientToolProducer = new PulsarClientTool(properties);

        String[] args = {"produce", "--messages", "Have a nice day", "-n", Integer.toString(numberOfMessages), "-r",
                "20", "-p", "key1=value1", "-p", "key2=value2", "-k", "partition_key", topicName};
        Assert.assertEquals(pulsarClientToolProducer.run(args), 0);
        Assert.assertFalse(future.isCompletedExceptionally());
        future.get();

        // A persistent:// topic uses the v4 client, which really creates a non-durable
        // subscription, so it disappears once the consumer disconnects.
        Awaitility.await()
                .ignoreExceptions()
                .atMost(Duration.ofMillis(20000))
                .until(() -> admin.topics().getSubscriptions(topicName).isEmpty());
    }

    /**
     * The V5 client counterpart of {@link #testNonDurableSubscribe()}: the V5 client has no
     * non-durable subscription mode, so {@code --subscription-mode NonDurable} falls back to a durable
     * subscription (with a warning), which persists after the consumer disconnects.
     */
    @Test(timeOut = 60000)
    public void testNonDurableSubscribeFallsBackToDurableWithV5Client() throws Exception {

        Properties properties = new Properties();
        properties.setProperty("serviceUrl", pulsar.getBrokerServiceUrl());
        properties.setProperty("useTls", "false");

        final String topicName = getTopicWithRandomSuffix("non-durable-v5");
        admin.topics().createNonPartitionedTopic(topicName);

        int numberOfMessages = 10;
        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newSingleThreadExecutor();
        CompletableFuture<Void> future = new CompletableFuture<>();
        executor.execute(() -> {
            try {
                PulsarClientTool pulsarClientToolConsumer = new PulsarClientTool(properties);
                String[] args = {"consume", "--client-api", "V5", "-t", "Exclusive", "-s", "sub-name", "-n",
                        Integer.toString(numberOfMessages), "--hex", "-m", "NonDurable", "-r", "30", topicName};
                Assert.assertEquals(pulsarClientToolConsumer.run(args), 0);
                future.complete(null);
            } catch (Throwable t) {
                future.completeExceptionally(t);
            }
        });

        // Make sure subscription has been created
        retryStrategically((test) -> {
            try {
                return admin.topics().getSubscriptions(topicName).size() == 1;
            } catch (Exception e) {
                return false;
            }
        }, 10, 500);

        assertEquals(admin.topics().getSubscriptions(topicName).size(), 1);
        PulsarClientTool pulsarClientToolProducer = new PulsarClientTool(properties);

        String[] args = {"produce", "--messages", "Have a nice day", "-n", Integer.toString(numberOfMessages),
                "-r", "20", "-p", "key1=value1", "-p", "key2=value2", "-k", "partition_key", topicName};
        Assert.assertEquals(pulsarClientToolProducer.run(args), 0);
        Assert.assertFalse(future.isCompletedExceptionally());
        future.get();

        assertEquals(admin.topics().getSubscriptions(topicName).size(), 1);
    }

    /**
     * A v4-client capability: the V5 {@code QueueConsumer} cannot seek to a timestamp.
     * {@code --start-timestamp} must skip everything published before the boundary even though the
     * subscription starts at {@code Earliest}, and {@code --end-timestamp} must stop the loop at the
     * boundary before the requested message count is reached.
     */
    @Test(timeOut = 60000)
    public void testConsumeStartAndEndTimestamp() throws Exception {
        Properties properties = initializeToolProperties();

        final String topicName = getTopicWithRandomSuffix("timestamp-v4");
        admin.topics().createNonPartitionedTopic(topicName);

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName)
                .enableBatching(false).create();
        producer.send("before-1".getBytes(StandardCharsets.UTF_8));
        producer.send("before-2".getBytes(StandardCharsets.UTF_8));

        final long boundary = lastPublishTime(topicName);
        // Publish times have millisecond resolution, so let the clock pass the boundary to make the
        // next two messages strictly newer than it.
        Awaitility.await()
                .pollDelay(Duration.ZERO)
                .pollInterval(Duration.ofMillis(1))
                .until(() -> System.currentTimeMillis() > boundary);
        producer.send("after-1".getBytes(StandardCharsets.UTF_8));
        producer.send("after-2".getBytes(StandardCharsets.UTF_8));

        // --start-timestamp seeks past the two older messages, even though the subscription starts
        // at Earliest.
        String seekOutput = runCapturingStdout(properties, "consume", "-s", "start-sub",
                "-p", "Earliest", "-n", "2", "-stp", Long.toString(boundary + 1), topicName);
        assertThat(seekOutput).contains("after-1", "after-2")
                .doesNotContain("before-1", "before-2");

        // --end-timestamp stops the loop at the boundary, so only the two older messages are
        // consumed even though four were requested.
        String endOutput = runCapturingStdout(properties, "consume", "-s", "end-sub",
                "-p", "Earliest", "-n", "4", "-etp", Long.toString(boundary), topicName);
        assertThat(endOutput).contains("before-1", "before-2")
                .doesNotContain("after-1", "after-2");
    }

    /** Publish time of the last message currently on the topic, read with the v4 client. */
    private long lastPublishTime(String topicName) throws Exception {
        @Cleanup
        Reader<byte[]> reader = pulsarClient.newReader().topic(topicName)
                .startMessageId(MessageId.earliest).create();
        long publishTime = 0L;
        while (reader.hasMessageAvailable()) {
            publishTime = reader.readNext().getPublishTime();
        }
        return publishTime;
    }

    private static String runCapturingStdout(Properties properties, String... args) {
        ByteArrayOutputStream consoleOutput = new ByteArrayOutputStream();
        PrintStream originalOut = System.out;
        System.setOut(new PrintStream(consoleOutput, true, StandardCharsets.UTF_8));
        try {
            assertEquals(new PulsarClientTool(properties).run(args), 0);
        } finally {
            System.setOut(originalOut);
        }
        return consoleOutput.toString(StandardCharsets.UTF_8);
    }

    @Test(timeOut = 60000)
    public void testDurableSubscribe() throws Exception {

        Properties properties = new Properties();
        properties.setProperty("serviceUrl", pulsar.getBrokerServiceUrl());
        properties.setProperty("useTls", "false");

        final String topicName = getTopicWithRandomSuffix("durable");

        int numberOfMessages = 10;
        @Cleanup("shutdownNow")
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
                .atMost(Duration.ofMillis(60000))
                .ignoreExceptions()
                .until(() -> admin.topics().getSubscriptions(topicName).size() == 1);

        PulsarClientTool pulsarClientToolProducer = new PulsarClientTool(properties);

        String[] args = {"produce", "--messages", "Have a nice day", "-n", Integer.toString(numberOfMessages), "-r",
                "20", "-p", "key1=value1", "-p", "key2=value2", "-k", "partition_key", topicName};
        Assert.assertEquals(pulsarClientToolProducer.run(args), 0);

        try {
            future.get(10, TimeUnit.SECONDS);
        } catch (Exception e) {
            Assert.fail("consumer was unable to receive messages", e);
        }
    }

    @DataProvider(name = "clientApis")
    public static Object[][] clientApis() {
        // null: the client picked from the persistent:// topic (the v4 client).
        return new Object[][]{{null}, {"V5"}};
    }

    /** {@code args} with {@code --client-api clientApi} inserted after the command name. */
    private static String[] withClientApi(String clientApi, String... args) {
        if (clientApi == null) {
            return args;
        }
        List<String> result = new ArrayList<>(Arrays.asList(args));
        result.addAll(1, List.of("--client-api", clientApi));
        return result.toArray(new String[0]);
    }

    @Test(timeOut = 20000, dataProvider = "clientApis")
    public void testRead(String clientApi) throws Exception {
        Properties properties = new Properties();
        properties.setProperty("serviceUrl", pulsar.getBrokerServiceUrl());
        properties.setProperty("useTls", "false");

        final String topicName = getTopicWithRandomSuffix("reader");
        admin.topics().createNonPartitionedTopic(topicName);

        int numberOfMessages = 10;
        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newSingleThreadExecutor();
        CompletableFuture<Void> future = new CompletableFuture<>();
        executor.execute(() -> {
            try {
                PulsarClientTool pulsarClientToolReader = new PulsarClientTool(properties);
                String[] args = withClientApi(clientApi, "read", "-m", "latest", "-n",
                        Integer.toString(numberOfMessages), "--hex", "-r", "30", topicName);
                assertEquals(pulsarClientToolReader.run(args), 0);
                future.complete(null);
            } catch (Throwable t) {
                future.completeExceptionally(t);
            }
        });

        // Make sure subscription has been created
        retryStrategically((test) -> {
            try {
                return admin.topics().getSubscriptions(topicName).size() == 1;
            } catch (Exception e) {
                return false;
            }
        }, 10, 500);

        assertEquals(admin.topics().getSubscriptions(topicName).size(), 1);
        assertTrue(admin.topics().getSubscriptions(topicName).get(0).startsWith("reader-"));
        PulsarClientTool pulsarClientToolProducer = new PulsarClientTool(properties);

        String[] args = {"produce", "--messages", "Have a nice day", "-n", Integer.toString(numberOfMessages), "-r",
                "20", "-p", "key1=value1", "-p", "key2=value2", "-k", "partition_key", topicName};
        assertEquals(pulsarClientToolProducer.run(args), 0);
        assertFalse(future.isCompletedExceptionally());
        future.get();

        Awaitility.await()
                .ignoreExceptions()
                .atMost(Duration.ofMillis(20000))
                .until(()->admin.topics().getSubscriptions(topicName).size() == 0);
    }

    @Test(timeOut = 30000, dataProvider = "clientApis")
    public void testAutoConsumeSchema(String clientApi) throws Exception {
        Properties properties = new Properties();
        properties.setProperty("serviceUrl", pulsar.getBrokerServiceUrl());
        properties.setProperty("useTls", "false");

        final String topicName = getTopicWithRandomSuffix("auto-consume");
        admin.topics().createNonPartitionedTopic(topicName);

        // Produce a JSON-schema message with the v4 client so the topic carries a real schema; the
        // CLI then consumes it with `-st auto_consume`, exercising the generic-record path of the client.
        @Cleanup
        Producer<TestKey> producer = pulsarClient.newProducer(Schema.JSON(TestKey.class))
                .topic(topicName).create();
        producer.send(new TestKey("my-key", Integer.MAX_VALUE));

        ByteArrayOutputStream consoleOutput = new ByteArrayOutputStream();
        PrintStream originalOut = System.out;
        System.setOut(new PrintStream(consoleOutput, true, StandardCharsets.UTF_8));
        try {
            PulsarClientTool pulsarClientToolConsumer = new PulsarClientTool(properties);
            String[] args = withClientApi(clientApi, "consume", "-s", "sub-name", "-n", "1", "-st",
                    "auto_consume", "-p", "Earliest", topicName);
            Assert.assertEquals(pulsarClientToolConsumer.run(args), 0);
        } finally {
            System.setOut(originalOut);
        }

        String output = consoleOutput.toString(StandardCharsets.UTF_8);
        assertTrue(output.contains("keyA"), output);
        assertTrue(output.contains("my-key"), output);
        assertTrue(output.contains("keyB"), output);
        assertTrue(output.contains(Integer.toString(Integer.MAX_VALUE)), output);
    }

    @Test(timeOut = 20000, dataProvider = "clientApis")
    public void testEncryption(String clientApi) throws Exception {
        Properties properties = new Properties();
        properties.setProperty("serviceUrl", pulsar.getBrokerServiceUrl());
        properties.setProperty("useTls", "false");

        final String topicName = getTopicWithRandomSuffix("encryption");
        admin.topics().createNonPartitionedTopic(topicName);
        final String keyUriBase = "file:../pulsar-broker/src/test/resources/certificate/";
        final int numberOfMessages = 10;

        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newSingleThreadExecutor();
        CompletableFuture<Void> future = new CompletableFuture<>();
        executor.execute(() -> {
            try {
                PulsarClientTool pulsarClientToolConsumer = new PulsarClientTool(properties);
                String[] args = withClientApi(clientApi, "consume", "-s", "sub-name", "-n",
                        Integer.toString(numberOfMessages), "-ekv", keyUriBase + "private-key.client-rsa.pem",
                        topicName);
                Assert.assertEquals(pulsarClientToolConsumer.run(args), 0);
                future.complete(null);
            } catch (Throwable t) {
                future.completeExceptionally(t);
            }
        });

        // Make sure subscription has been created
        Awaitility.await()
                .atMost(Duration.ofMillis(20000))
                .ignoreExceptions()
                .until(() -> admin.topics().getSubscriptions(topicName).size() == 1);

        PulsarClientTool pulsarClientToolProducer = new PulsarClientTool(properties);
        String[] args = withClientApi(clientApi, "produce", "-m", "Have a nice day", "-n",
                Integer.toString(numberOfMessages), "-ekn", "my-app-key", "-ekv",
                keyUriBase + "public-key.client-rsa.pem", topicName);
        Assert.assertEquals(pulsarClientToolProducer.run(args), 0);

        try {
            future.get(10, TimeUnit.SECONDS);
        } catch (Exception e) {
            Assert.fail("consumer was unable to decrypt messages", e);
        }
    }

    @Test(timeOut = 20000, dataProvider = "clientApis")
    public void testProduceFailsOnMissingMessageFile(String clientApi) throws Exception {
        String topic = getTopicWithRandomSuffix("missing-message-file");
        admin.topics().createNonPartitionedTopic(topic);
        @Cleanup("delete")
        File dir = Files.createTempDirectory("produce").toFile();
        String missingFile = new File(dir, "missing").getAbsolutePath();

        String[] args = withClientApi(clientApi, "produce", "-m", "hello", "-f", missingFile, topic);
        assertThat(new PulsarClientTool(initializeToolProperties()).run(args)).isEqualTo(-1);
        assertThat(admin.topics().getStats(topic).getMsgInCounter()).isZero();
    }

    @Test(timeOut = 60000)
    public void testProduceWithChunking() throws Exception {
        String topic = "topic://" + newTopicName();
        admin.scalableTopics().createScalableTopic(topic, 1);
        admin.scalableTopics().createSubscription(topic, "sub", ScalableSubscriptionType.QUEUE);
        Properties properties = new Properties();
        properties.setProperty("serviceUrl", pulsar.getBrokerServiceUrl());
        @Cleanup("delete")
        File payload = Files.createTempFile("chunking", ".bin").toFile();
        Files.write(payload.toPath(), new byte[conf.getMaxMessageSize() + 1]);

        String[] args = {"produce", "--chunking", "-f", payload.getAbsolutePath(), topic};
        assertThat(new PulsarClientTool(properties).run(args)).isZero();
        assertThat(admin.scalableTopics().getStats(topic).getSubscriptions().get("sub").getMsgBacklog()).isEqualTo(2);
    }

    // Longer timeout than the other cases: this test forces an immediate burst of async sends
    // through the V5 producer right after create(), which can race the scalable-topic segment
    // layout becoming active and retry with exponential backoff before the first batch lands.
    @Test(timeOut = 60000)
    public void testDisableBatching() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("serviceUrl", pulsar.getBrokerServiceUrl());
        properties.setProperty("useTls", "false");

        final String topicName = getTopicWithRandomSuffix("disable-batching");
        // `numberOfMessages` should be an even number, because we set `batchNum` as 2, make sure batch and non batch
        // messages in the same batch
        final int numberOfMessages = 6;
        final int batchNum = 2;

        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topicName).subscriptionName("sub").subscribe();

        PulsarClientTool pulsarClientTool1 = new PulsarClientToolForceBatchNum(properties, topicName, batchNum);
        // PulsarClientToolForceBatchNum wraps the V5 client builder, so use the V5 client.
        String[] args1 = {"produce", "--client-api", "V5", "-m", "batched", "-n", Integer.toString(numberOfMessages),
                topicName};
        Assert.assertEquals(pulsarClientTool1.run(args1), 0);

        PulsarClientTool pulsarClientTool2 = new PulsarClientToolForceBatchNum(properties, topicName, batchNum);
        String[] args2 = {"produce", "--client-api", "V5", "-m", "non-batched", "-n",
                Integer.toString(numberOfMessages), "-db", topicName};
        Assert.assertEquals(pulsarClientTool2.run(args2), 0);

        for (int i = 0; i < numberOfMessages * 2; i++) {
            Message<byte[]> msg = consumer.receive(10, TimeUnit.SECONDS);
            Assert.assertNotNull(msg);
            if (i < numberOfMessages) {
                Assert.assertEquals(new String(msg.getData()), "batched");
                Assert.assertTrue(msg.getMessageId() instanceof BatchMessageIdImpl);
            } else {
                Assert.assertEquals(new String(msg.getData()), "non-batched");
                Assert.assertFalse(msg.getMessageId() instanceof BatchMessageIdImpl);
            }
        }
    }

    @Test(timeOut = 20000)
    public void testArgs() throws Exception {
        PulsarClientTool pulsarClientTool = new PulsarClientTool(new Properties());
        final String url = "pulsar+ssl://localhost:6651";
        final String authPlugin = "org.apache.pulsar.client.impl.auth.AuthenticationTls";
        final String authParams = String.format("tlsCertFile:%s,tlsKeyFile:%s", getTlsFileForClient("admin.cert"),
                getTlsFileForClient("admin.key-pk8"));
        final String message = "test msg";
        final int numberOfMessages = 1;
        final String topicName = getTopicWithRandomSuffix("test-topic");
        final String memoryLimitArg = "10M";

        String[] args = {"--url", url,
                "--auth-plugin", authPlugin,
                "--auth-params", authParams,
                "--tlsTrustCertsFilePath", CA_CERT_FILE_PATH,
                "--memory-limit", memoryLimitArg,
                "produce", "-m", message,
                "-n", Integer.toString(numberOfMessages), topicName};
        pulsarClientTool.getCommander().parseArgs(args);
        assertEquals(pulsarClientTool.rootParams.getTlsTrustCertsFilePath(), CA_CERT_FILE_PATH);
        assertEquals(pulsarClientTool.rootParams.getAuthParams(), authParams);
        assertEquals(pulsarClientTool.rootParams.getAuthPluginClassName(), authPlugin);
        assertEquals(pulsarClientTool.rootParams.getMemoryLimit(), 10 * 1024 * 1024);
        assertEquals(pulsarClientTool.rootParams.getServiceURL(), url);
        assertNull(pulsarClientTool.rootParams.getProxyServiceURL());
        assertNull(pulsarClientTool.rootParams.getProxyProtocol());
    }

    @Test(timeOut = 20000)
    public void testMemoryLimitArgShortName() throws Exception {
        PulsarClientTool pulsarClientTool = new PulsarClientTool(new Properties());
        final String url = "pulsar+ssl://localhost:6651";
        final String authPlugin = "org.apache.pulsar.client.impl.auth.AuthenticationTls";
        final String authParams = String.format("tlsCertFile:%s,tlsKeyFile:%s", getTlsFileForClient("admin.cert"),
                getTlsFileForClient("admin.key-pk8"));
        final String message = "test msg";
        final int numberOfMessages = 1;
        final String topicName = getTopicWithRandomSuffix("test-topic");
        final String memoryLimitArg = "10M";

        String[] args = {"--url", url,
                "--auth-plugin", authPlugin,
                "--auth-params", authParams,
                "--tlsTrustCertsFilePath", CA_CERT_FILE_PATH,
                "-ml", memoryLimitArg,
                "produce", "-m", message,
                "-n", Integer.toString(numberOfMessages), topicName};
        pulsarClientTool.getCommander().parseArgs(args);
        assertEquals(pulsarClientTool.rootParams.getMemoryLimit(), 10 * 1024 * 1024);
    }

    @Test
    public void testParsingProxyServiceUrlAndProxyProtocolFromProperties() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("proxyServiceUrl", "pulsar+ssl://my-proxy-pulsar:4443");
        properties.setProperty("proxyProtocol", "SNI");
        PulsarClientTool pulsarClientTool = new PulsarClientTool(properties);
        final String url = "pulsar+ssl://localhost:6651";
        final String message = "test msg";
        final int numberOfMessages = 1;
        final String topicName = getTopicWithRandomSuffix("test-topic");

        String[] args = {"--url", url,
                "produce", "-m", message,
                "-n", Integer.toString(numberOfMessages), topicName};
        pulsarClientTool.getCommander().parseArgs(args);
        assertEquals(pulsarClientTool.rootParams.getServiceURL(), url);
        assertEquals(pulsarClientTool.rootParams.getProxyServiceURL(), "pulsar+ssl://my-proxy-pulsar:4443");
        assertEquals(pulsarClientTool.rootParams.getProxyProtocol(), ProxyProtocol.SNI);
    }

    @Test
    public void testSendMultipleMessage() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("serviceUrl", pulsar.getBrokerServiceUrl());
        properties.setProperty("useTls", "false");

        final String topicName = getTopicWithRandomSuffix("test-multiple-msg");

        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topicName).subscriptionName("sub").subscribe();

        PulsarClientTool pulsarClientTool = new PulsarClientTool(properties);
        String[] args1 = {"produce", "-m", "msg0", "-m", "msg1,msg2", topicName};
        Assert.assertEquals(pulsarClientTool.run(args1), 0);

        for (int i = 0; i < 3; i++) {
            Message<byte[]> msg = consumer.receive(10, TimeUnit.SECONDS);
            Assert.assertNotNull(msg);
            Assert.assertEquals(new String(msg.getData()), "msg" + i);
        }
    }

    private static String getTopicWithRandomSuffix(String localNameBase) {
        return String.format("persistent://prop/ns-abc/%s-%s", localNameBase, UUID.randomUUID().toString());
    }


    @Test(timeOut = 20000)
    public void testProducePartitioningKey() throws Exception {

        Properties properties = initializeToolProperties();

        final String topicName = getTopicWithRandomSuffix("key-topic");

        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topicName).subscriptionName("sub").subscribe();

        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newSingleThreadExecutor();
        CompletableFuture<Void> future = new CompletableFuture<>();
        executor.execute(() -> {
            try {
                PulsarClientTool pulsarClientToolConsumer = new PulsarClientTool(properties);
                String[] args = {"produce", "-m", "test", "-k", "partition-key1", topicName};
                Assert.assertEquals(pulsarClientToolConsumer.run(args), 0);
                future.complete(null);
            } catch (Throwable t) {
                future.completeExceptionally(t);
            }
        });
        final Message<byte[]> message = consumer.receive(10, TimeUnit.SECONDS);
        assertNotNull(message);
        assertTrue(message.hasKey());
        Assert.assertEquals(message.getKey(), "partition-key1");
    }

    @NoArgsConstructor
    @AllArgsConstructor
    public static class TestKey {
        public String keyA;
        public int keyB;

    }

    // KeyValue schema production has no V5 equivalent, so it only works with the v4 client, which
    // `produce` picks for a persistent:// topic.
    @Test(timeOut = 60000)
    public void testProduceKeyValueSchemaInlineValue() throws Exception {

        Properties properties = initializeToolProperties();

        final String topicName = getTopicWithRandomSuffix("key-topic");


        @Cleanup
        Consumer<KeyValue<TestKey, String>> consumer = pulsarClient.newConsumer(Schema.KeyValue(Schema.JSON(
                TestKey.class), Schema.STRING)).topic(topicName).subscriptionName("sub").subscribe();

        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newSingleThreadExecutor();
        CompletableFuture<Void> future = new CompletableFuture<>();
        final Schema<TestKey> keySchema = Schema.JSON(TestKey.class);

        executor.execute(() -> {
            try {
                PulsarClientTool pulsarClientToolConsumer = new PulsarClientTool(properties);
                String[] args = {"produce",
                        "-kvet", "inline",
                        "-ks", String.format("json:%s", keySchema.getSchemaInfo().getSchemaDefinition()),
                        "-kvk", ObjectMapperFactory.getMapper().writer().writeValueAsString(
                                new TestKey("my-key", Integer.MAX_VALUE)),
                        "-vs", "string",
                        "-m", "test",
                        topicName};
                Assert.assertEquals(pulsarClientToolConsumer.run(args), 0);
                future.complete(null);
            } catch (Throwable t) {
                future.completeExceptionally(t);
            }
        });
        // Surface a produce failure as itself rather than as a null message below.
        future.get();
        final Message<KeyValue<TestKey, String>> message = consumer.receive(10, TimeUnit.SECONDS);
        assertNotNull(message);
        assertFalse(message.hasKey());
        Assert.assertEquals(message.getValue().getKey().keyA, "my-key");
        Assert.assertEquals(message.getValue().getKey().keyB, Integer.MAX_VALUE);
        Assert.assertEquals(message.getValue().getValue(), "test");
    }

    @DataProvider(name = "keyValueKeySchema")
    public static Object[][] keyValueKeySchema() {
        return new Object[][]{
                {"json"},
                {"avro"}
        };
    }

    // As above: KeyValue schema production uses the v4 client.
    @Test(dataProvider = "keyValueKeySchema", timeOut = 60000)
    public void testProduceKeyValueSchemaFileValue(String schema) throws Exception {

        Properties properties = initializeToolProperties();

        final String topicName = getTopicWithRandomSuffix("key-topic");



        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newSingleThreadExecutor();
        CompletableFuture<Void> future = new CompletableFuture<>();
        File file = Files.createTempFile("", "").toFile();
        final Schema<TestKey> keySchema;
        if (schema.equals("json")) {
           keySchema = Schema.JSON(TestKey.class);
        } else if (schema.equals("avro")) {
            keySchema = Schema.AVRO(TestKey.class);
        } else {
            throw new IllegalStateException();
        }


        Files.write(file.toPath(), keySchema.encode(new TestKey("my-key", Integer.MAX_VALUE)));

        @Cleanup
        Consumer<KeyValue<TestKey, String>> consumer =
                pulsarClient.newConsumer(Schema.KeyValue(keySchema, Schema.STRING))
                .topic(topicName).subscriptionName("sub").subscribe();

        executor.execute(() -> {
            try {
                PulsarClientTool pulsarClientToolConsumer = new PulsarClientTool(properties);
                String[] args = {"produce",
                        "-k", "partitioning-key",
                        "-kvet", "inline",
                        "-ks", String.format("%s:%s", schema, keySchema.getSchemaInfo().getSchemaDefinition()),
                        "-kvkf", file.getAbsolutePath(),
                        "-vs", "string",
                        "-m", "test",
                        topicName};
                Assert.assertEquals(pulsarClientToolConsumer.run(args), 0);
                future.complete(null);
            } catch (Throwable t) {
                future.completeExceptionally(t);
            }
        });
        // Surface a produce failure as itself rather than as a null message below.
        future.get();
        final Message<KeyValue<TestKey, String>> message = consumer.receive(10, TimeUnit.SECONDS);
        assertNotNull(message);
        // -k should not be considered
        assertFalse(message.hasKey());
        Assert.assertEquals(message.getValue().getKey().keyA, "my-key");
        Assert.assertEquals(message.getValue().getKey().keyB, Integer.MAX_VALUE);
    }

    private Properties initializeToolProperties() {
        Properties properties = new Properties();
        properties.setProperty("serviceUrl", pulsar.getBrokerServiceUrl());
        properties.setProperty("useTls", "false");
        return properties;
    }

}
