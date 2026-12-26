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
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import com.google.common.collect.Sets;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.client.api.CompressionType;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageRoutingMode;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.client.impl.MessageImpl;
import org.apache.pulsar.client.impl.ProducerBuilderImpl;
import org.apache.pulsar.client.impl.conf.ProducerConfigurationData;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.common.policies.data.TenantInfoImpl;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;
import picocli.CommandLine;

/**
 * End-to-end coverage of the v4-client path of the {@code produce}, {@code consume} and {@code read}
 * perf commands, which is what a {@code persistent://} topic selects. The verification side uses the
 * v4 SDK client provided by the base test.
 */
@CustomLog
public class PerformanceV4CommandsTest extends MockedPulsarServiceBaseTest {
    private final String testTenant = "prop-xyz";
    private final String testNamespace = "ns1";
    private final String myNamespace = testTenant + "/" + testNamespace;
    private final String testTopic = "persistent://" + myNamespace + "/test-";

    private final AtomicInteger lastExitCode = new AtomicInteger(0);
    private volatile CountDownLatch exitLatch;

    // The tests share a broker: each one uses topics of its own, and waits for the perf command it runs to end
    @BeforeClass
    @Override
    protected void setup() throws Exception {
        super.internalSetup();
        admin.clusters().createCluster("test", ClusterData.builder().serviceUrl(pulsar.getWebServiceAddress()).build());
        TenantInfoImpl tenantInfo = new TenantInfoImpl(Sets.newHashSet("role1", "role2"), Sets.newHashSet("test"));
        admin.tenants().createTenant(testTenant, tenantInfo);
        admin.namespaces().createNamespace(myNamespace, Sets.newHashSet("test"));
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @BeforeMethod
    public void setExitProcedure() {
        exitLatch = new CountDownLatch(1);
        lastExitCode.set(0);
        PerfClientUtils.setExitProcedure(code -> {
            log.info().attr("code", code).log("Perf tool requested JVM exit");
            lastExitCode.set(code);
            exitLatch.countDown();
        });
    }

    @AfterMethod(alwaysRun = true)
    public void checkExitCode() {
        assertThat(lastExitCode.get()).as("perf tool JVM exit code").isZero();
    }

    @Test(timeOut = 60000)
    public void testProduceV4() throws Exception {
        String topic = testTopic + UUID.randomUUID();
        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic).subscriptionName("sub")
                .subscriptionType(SubscriptionType.Shared).subscribe();

        Thread thread = runCommand(new PerformanceProducer(),
                "%s -r 100 -u %s -m 10", topic, pulsar.getBrokerServiceUrl());

        for (int i = 0; i < 10; i++) {
            Message<byte[]> message = consumer.receive(30, TimeUnit.SECONDS);
            assertThat(message).as("message %d produced by produce", i).isNotNull();
            consumer.acknowledge(message);
        }
        stop(thread);
    }

    @Test(timeOut = 120000)
    public void testProduceV4CreatesPartitions() throws Exception {
        String topic = testTopic + UUID.randomUUID();
        Thread thread = runCommand(new PerformanceProducer(),
                "%s -r 100 -u %s -au %s -m 10 -np 10",
                topic, pulsar.getBrokerServiceUrl(), pulsar.getWebServiceAddress());
        thread.join();

        assertThat(admin.topics().getPartitionedTopicMetadata(topic).partitions).isEqualTo(10);
    }

    @DataProvider
    public Object[][] runLimits() {
        // The option that limits the run, and the number of messages it sends at least.
        return new Object[][] {{"-m 10", 10}, {"-time 1", 1}};
    }

    /** A run ends at its limit, with all of its messages sent, also with more isolated clients than producers. */
    @Test(dataProvider = "runLimits", timeOut = 90000)
    public void testProduceV4EndsWithMoreIsolatedClientsThanProducers(String limit, int minMessages)
            throws Exception {
        String topic = testTopic + UUID.randomUUID();
        admin.topics().createNonPartitionedTopic(topic);

        Thread thread = runCommand(new PerformanceProducer(),
                "%s -r 100 -u %s -n 1 --isolated-clients 2 %s", topic, pulsar.getBrokerServiceUrl(), limit);
        try {
            thread.join(TimeUnit.SECONDS.toMillis(20));
            assertThat(thread.isAlive()).as("produce %s is still running", limit).isFalse();
        } finally {
            stop(thread);
        }

        assertThat(admin.topics().getStats(topic).getMsgInCounter())
                .as("messages sent with %s", limit)
                .isGreaterThanOrEqualTo(minMessages);
    }

    /**
     * {@code --max-outstanding}, {@code --max-outstanding-across-partitions} and round-robin
     * partition routing have no equivalent on the V5 producer builder, and being able to drive them
     * is one of the reasons the v4 client is still driven by {@code produce}. They are not observable from outside the
     * client, so assert on the configuration the command builds.
     */
    @Test(timeOut = 60000)
    public void testProduceV4WiresTheProducerKnobsThatV5CannotExpress() {
        PerformanceProducerV4 command = new PerformanceProducerV4(
                parse(new PerformanceProducer(), "-o", "500", "-p", "1000", "-db", "-z", "LZ4", "my-topic"));

        ProducerBuilderImpl<byte[]> builder =
                (ProducerBuilderImpl<byte[]>) command.createProducerBuilder(pulsarClient, 0, "my-topic");
        ProducerConfigurationData conf = builder.getConf();

        assertThat(conf.getMaxPendingMessages()).isEqualTo(500);
        assertThat(conf.getMaxPendingMessagesAcrossPartitions()).isEqualTo(1000);
        assertThat(conf.getMessageRoutingMode()).isEqualTo(MessageRoutingMode.RoundRobinPartition);
        assertThat(conf.isBatchingEnabled()).isFalse();
        assertThat(conf.getCompressionType()).isEqualTo(CompressionType.LZ4);
        assertThat(conf.isBlockIfQueueFull()).isTrue();
    }

    /**
     * {@code --delay-range} accepts any range, so a drawn delay of {@code 0} is a delay the user
     * asked for: the message must still be marked with a delivery time. Distinguishing that from
     * "no delay flag given" is why the delay is carried as a nullable value rather than a number
     * whose zero means "none".
     */
    @Test(timeOut = 60000)
    public void testProduceV4MarksAMessageEvenWhenTheDrawnDelayIsZero() throws Exception {
        String topic = testTopic + UUID.randomUUID();
        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic).subscriptionName("sub")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest).subscribe();
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).enableBatching(false).create();

        // "0,1" is the only draw ThreadLocalRandom can make, so this is deterministic.
        PerformanceProducerV4 delayed =
                new PerformanceProducerV4(parse(new PerformanceProducer(), "-dr", "0,1", topic));
        assertThat(delayed.nextDeliverAfterSeconds()).isEqualTo(0L);
        delayed.sendMessage(producer, "delayed".getBytes(), null, null, delayed.nextDeliverAfterSeconds()).get();

        PerformanceProducerV4 plain = new PerformanceProducerV4(parse(new PerformanceProducer(), topic));
        plain.sendMessage(producer, "plain".getBytes(), null, null, plain.nextDeliverAfterSeconds()).get();

        // Arrival order is publish order here: the subscription is Exclusive, and
        // PersistentDispatcherSingleActiveConsumer does not override trackDelayedDelivery, so a
        // delivery time never routes the message through the delayed-delivery tracker.
        MessageImpl<byte[]> first = (MessageImpl<byte[]>) consumer.receive(30, TimeUnit.SECONDS);
        MessageImpl<byte[]> second = (MessageImpl<byte[]>) consumer.receive(30, TimeUnit.SECONDS);

        assertThat(new String(first.getData(), StandardCharsets.UTF_8)).isEqualTo("delayed");
        assertThat(first.getDeliverAtTime())
                .as("a zero delay drawn from --delay-range must still mark the message")
                .isPositive();
        assertThat(new String(second.getData(), StandardCharsets.UTF_8)).isEqualTo("plain");
        assertThat(second.getDeliverAtTime())
                .as("a message sent without --delay/--delay-range must carry no delivery time")
                .isZero();
    }

    /** Chunking and batching are mutually exclusive on the v4 producer; chunking wins. */
    @Test(timeOut = 60000)
    public void testProduceV4ChunkingDisablesBatching() {
        PerformanceProducerV4 command = new PerformanceProducerV4(parse(new PerformanceProducer(), "-ch", "my-topic"));

        ProducerBuilderImpl<byte[]> builder =
                (ProducerBuilderImpl<byte[]>) command.createProducerBuilder(pulsarClient, 0, "my-topic");
        ProducerConfigurationData conf = builder.getConf();

        assertThat(conf.isChunkingEnabled()).isTrue();
        assertThat(conf.isBatchingEnabled()).isFalse();
    }

    @Test(timeOut = 120000)
    public void testConsumeV4() throws Exception {
        String topic = testTopic + UUID.randomUUID();
        String subscription = "sub-" + UUID.randomUUID();
        // Create the subscription up front so the messages published below are within its backlog.
        pulsarClient.newConsumer().topic(topic).subscriptionName(subscription)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest).subscribe().close();
        publish(topic, 50);

        Thread thread = runCommand(new PerformanceConsumer(),
                "%s -u %s -m 50 -ss %s -sp Earliest", topic, pulsar.getBrokerServiceUrl(), subscription);

        assertThat(exitLatch.await(60, TimeUnit.SECONDS))
                .as("consume must finish once it has consumed --num-messages")
                .isTrue();
        stop(thread);

        // Every consumed message was acknowledged except the one that tripped --num-messages: the
        // run ends there without acking it, exactly as `consume` does. The exit latch is released
        // before the client is closed, and acks are grouped on a delay, so wait for the flush.
        Awaitility.await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(admin.topics().getStats(topic).getSubscriptions().get(subscription).getMsgBacklog())
                        .as("consume must acknowledge what it consumed")
                        .isLessThanOrEqualTo(1));
    }

    @Test(timeOut = 120000)
    public void testReadV4() throws Exception {
        String topic = testTopic + UUID.randomUUID();
        publish(topic, 20);

        Thread thread = runCommand(new PerformanceReader(),
                "%s -u %s -n 20 -m earliest", topic, pulsar.getBrokerServiceUrl());

        assertThat(exitLatch.await(60, TimeUnit.SECONDS))
                .as("read must finish once it has read --num-messages")
                .isTrue();
        stop(thread);
    }

    @Test(timeOut = 120000)
    public void testReadV4Tombstone() throws Exception {
        String topic = testTopic + UUID.randomUUID();
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).create();
        producer.newMessage().value(null).send();

        Thread thread = runCommand(new PerformanceReader(),
                "%s -u %s -n 1 -m earliest", topic, pulsar.getBrokerServiceUrl());

        assertThat(exitLatch.await(60, TimeUnit.SECONDS))
                .as("read must count a tombstone message")
                .isTrue();
        stop(thread);
    }

    /**
     * The {@code lid:eid} start message id is a v4-reader capability that the V5 client rejects,
     * because the V5 CheckpointConsumer has no equivalent.
     *
     * <p>Starts from the id of the <em>last</em> published message, which the v4 reader treats as
     * exclusive, so nothing is available until one more message is published. A reader that ignored
     * the start id and read from the beginning would satisfy {@code -n 1} immediately, which is what
     * makes this assert the position rather than merely that the argument was accepted.
     */
    @Test(timeOut = 120000)
    public void testReadV4StartsFromASpecificMessageId() throws Exception {
        String topic = testTopic + UUID.randomUUID();
        MessageIdImpl lastId = (MessageIdImpl) publish(topic, 20).get(19);
        String startMessageId = lastId.getLedgerId() + ":" + lastId.getEntryId();

        Thread thread = runCommand(new PerformanceReader(),
                "%s -u %s -n 1 -m %s", topic, pulsar.getBrokerServiceUrl(), startMessageId);

        assertThat(exitLatch.await(10, TimeUnit.SECONDS))
                .as("read must start after the given message id, so the 20 earlier messages "
                        + "must not satisfy --num-messages")
                .isFalse();

        publish(topic, 1);

        assertThat(exitLatch.await(60, TimeUnit.SECONDS))
                .as("read must read the message published after the given message id")
                .isTrue();
        stop(thread);
    }

    /** The V5 CheckpointConsumer cannot express a {@code lid:eid} start; the v4 reader can. */
    @Test(timeOut = 30000)
    public void testReadAcceptsASpecificMessageIdOnlyWithTheV4Client() {
        PerformanceReader scalable = parse(new PerformanceReader(), "-m", "1:2", "topic://a/b/c");
        assertThatThrownBy(scalable::validate)
                .as("the V5 client must reject the v4 'lid:eid' start message id")
                .hasMessageContaining("lid:eid");

        PerformanceReader overridden = parse(new PerformanceReader(), "--client-api", "V5", "-m", "1:2",
                "persistent://a/b/c");
        assertThatThrownBy(overridden::validate).hasMessageContaining("lid:eid");

        // Same arguments on a persistent:// topic select the v4 reader, which accepts them.
        PerformanceReader persistent = parse(new PerformanceReader(), "-m", "1:2", "persistent://a/b/c");
        assertThatCode(persistent::validate).doesNotThrowAnyException();
    }

    private static <T> T parse(T command, String... args) {
        new CommandLine(command).setCaseInsensitiveEnumValuesAllowed(true).parseArgs(args);
        return command;
    }

    private List<MessageId> publish(String topic, int numMessages) throws Exception {
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).create();
        List<MessageId> ids = new ArrayList<>(numMessages);
        for (int i = 0; i < numMessages; i++) {
            ids.add(producer.send(("message-" + i).getBytes()));
        }
        return ids;
    }

    private Thread runCommand(CmdBase command, String argFormat, Object... argValues) {
        String[] args = String.format(argFormat, argValues).split(" ");
        Thread thread = new Thread(() -> {
            try {
                command.run(args);
            } catch (Exception e) {
                log.error().exception(e).log("Perf command failed");
            }
        }, command.getClass().getSimpleName());
        thread.start();
        return thread;
    }

    private void stop(Thread thread) throws InterruptedException {
        thread.interrupt();
        thread.join(TimeUnit.SECONDS.toMillis(30));
    }
}
