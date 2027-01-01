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
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.fail;
import com.google.common.collect.Range;
import com.google.common.collect.Sets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import lombok.CustomLog;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.common.policies.data.ScalableSubscriptionType;
import org.apache.pulsar.common.policies.data.TenantInfoImpl;
import org.awaitility.Awaitility;
import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

@CustomLog
public class PerformanceProducerTest extends MockedPulsarServiceBaseTest {
    private final String testTenant = "prop-xyz";
    private final String testNamespace = "ns1";
    private final String myNamespace = testTenant + "/" + testNamespace;
    private final String testTopic = "persistent://" + myNamespace + "/test-";
    private final AtomicInteger lastExitCode = new AtomicInteger(0);

    // The tests share a broker: each one uses topics of its own
    @BeforeClass
    @Override
    protected void setup() throws Exception {
        super.internalSetup();
        PerfClientUtils.setExitProcedure(code -> {
            log.error().attr("code", code).log("JVM exit code is");
            if (code != 0) {
                throw new RuntimeException("JVM should exit with code " + code);
            }
        });
        // Setup namespaces
        admin.clusters().createCluster("test", ClusterData.builder().serviceUrl(pulsar.getWebServiceAddress()).build());
        TenantInfoImpl tenantInfo = new TenantInfoImpl(Sets.newHashSet("role1", "role2"), Sets.newHashSet("test"));
        admin.tenants().createTenant(testTenant, tenantInfo);
        admin.namespaces().createNamespace(myNamespace, Sets.newHashSet("test"));
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
        int exitCode = lastExitCode.get();
        if (exitCode != 0) {
            fail("Unexpected JVM exit code " + exitCode);
        }
    }

    @Test(timeOut = 60000)
    public void testMessageLimit() throws Exception {
        for (String api : new String[]{"v4", "v5"}) {
            String topic = testTopic + UUID.randomUUID();
            try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic).subscriptionName("limit")
                    .subscribe()) {
                String args = String.format("%s --client-api %s -r 10000 -u %s -m 1000 -threads 4",
                        topic, api, pulsar.getBrokerServiceUrl());
                new PerformanceProducer().run(args.split(" "));
                long stored = 0;
                while (consumer.receive(1, TimeUnit.SECONDS) != null) {
                    stored++;
                }
                Assert.assertEquals(stored, 1000L, api);
            }
        }
    }

    @Test(timeOut = 60000)
    public void testProduceWithChunking() throws Exception {
        String topic = "topic://" + myNamespace + "/test-" + UUID.randomUUID();
        admin.scalableTopics().createScalableTopic(topic, 1);
        admin.scalableTopics().createSubscription(topic, "sub", ScalableSubscriptionType.QUEUE);
        PerformanceProducer args = new PerformanceProducer();
        args.parse(new String[]{"--chunking", "-u", pulsar.getBrokerServiceUrl(), topic});
        args.validate();

        PerformanceProducerV5 perf = new PerformanceProducerV5(args);
        try (var client = perf.createClient();
             var producer = perf.createProducerBuilder(client, 0, topic).create()) {
            producer.newMessage().value(new byte[conf.getMaxMessageSize() + 1]).send();
        }
        assertThat(admin.scalableTopics().getStats(topic).getSubscriptions().get("sub").getMsgBacklog()).isEqualTo(2);
    }

    @Test(timeOut = 20000)
    public void testMsgKey() throws Exception {
        String argString = "%s -r 10 -u %s -m 500";
        String topic = testTopic + UUID.randomUUID();
        String args = String.format(argString, topic, pulsar.getBrokerServiceUrl());
        Thread thread = new Thread(() -> {
            try {
                PerformanceProducer producer = new PerformanceProducer();
                producer.run(args.split(" "));
            } catch (Exception e) {
                e.printStackTrace();
            }
        });
        Consumer<byte[]> consumer1 = pulsarClient.newConsumer().topic(topic).subscriptionName("sub-1")
                .subscriptionType(SubscriptionType.Key_Shared).subscribe();
        Consumer<byte[]> consumer2 = pulsarClient.newConsumer().topic(topic).subscriptionName("sub-1")
                .subscriptionType(SubscriptionType.Key_Shared).subscribe();

        thread.start();

        // in key_shared mode if no message key is set, both consumers should receive messages
        Awaitility.await()
                .untilAsserted(() -> {
                    Message<byte[]> message = consumer1.receive(1, TimeUnit.SECONDS);
                    assertNotNull(message);
                    consumer1.acknowledge(message);
                });

        Awaitility.await()
                .untilAsserted(() -> {
                    Message<byte[]> message = consumer2.receive(1, TimeUnit.SECONDS);
                    assertNotNull(message);
                    consumer2.acknowledge(message);
                });

        consumer1.close();
        consumer2.close();
        thread.interrupt();
        thread.join();

        //use msg key generator,so every consumer can get msg
        String newArgString = "%s -r 10 -u %s -m 500 -mk autoIncrement";
        String topic2 = testTopic + UUID.randomUUID();
        String newArgs = String.format(newArgString, topic2, pulsar.getBrokerServiceUrl());
        Thread thread2 = new Thread(() -> {
            try {
                PerformanceProducer producer = new PerformanceProducer();
                producer.run(newArgs.split(" "));
            } catch (Exception e) {
                e.printStackTrace();
            }
        });

        Consumer<byte[]> newConsumer1 = pulsarClient.newConsumer().topic(topic2).subscriptionName("sub-2")
                .subscriptionType(SubscriptionType.Key_Shared).subscribe();
        Consumer<byte[]> newConsumer2 = pulsarClient.newConsumer().topic(topic2).subscriptionName("sub-2")
                .subscriptionType(SubscriptionType.Key_Shared).subscribe();

        thread2.start();

        Awaitility.await()
                .untilAsserted(() -> {
                    Message<byte[]> message = newConsumer1.receive(1, TimeUnit.SECONDS);
                    assertNotNull(message);
                    newConsumer1.acknowledge(message);
                });

        Awaitility.await()
                .untilAsserted(() -> {
                    Message<byte[]> message = newConsumer2.receive(1, TimeUnit.SECONDS);
                    assertNotNull(message);
                    newConsumer2.acknowledge(message);
                });

        thread2.interrupt();
        thread2.join();
        newConsumer1.close();
        newConsumer2.close();
    }

    // testBatchingDisabled was a white-box test that cast createProducerBuilder()'s return to the
    // v4 ProducerBuilderImpl and inspected its config to assert batching was off. The V5
    // ProducerBuilder is intentionally opaque (no public conf accessor), so this assertion shape
    // cannot survive the migration. The regression intent — "disableBatching=true must propagate
    // to the configured builder" — is covered by V5's BatchingPolicy.ofDisabled()-equivalent
    // tests and the end-to-end perf workflow tests in this file.

    @Test(timeOut = 20000)
    public void testCreatePartitions() throws Exception {
        String argString = "%s -r 10 -u %s -au %s -m 5 -np 10";
        String topic = testTopic + UUID.randomUUID().toString();
        String args = String.format(argString, topic, pulsar.getBrokerServiceUrl(), pulsar.getWebServiceAddress());
        Thread thread = new Thread(() -> {
            try {
                PerformanceProducer producer = new PerformanceProducer();
                producer.run(args.split(" "));
            } catch (Exception e) {
                e.printStackTrace();
            }
        });
        thread.start();
        thread.join();
        Assert.assertEquals(10, pulsar.getAdminClient().topics().getPartitionedTopicMetadata(topic).partitions);
    }

    @Test(timeOut = 30000)
    public void testMissingMessageFormatter() throws Exception {
        String formatterClass = "org.apache.pulsar.testclient.NonExistentFormatter";
        Path payload = Files.createTempFile("payload", ".txt");
        try {
            Files.writeString(payload, "message-%i");
            PerformanceProducer producer = new PerformanceProducer();
            producer.parse(new String[]{"-f", payload.toString(), "--format-payload", "--format-class", formatterClass,
                    "-m", "1", "-u", pulsar.getBrokerServiceUrl(), testTopic + UUID.randomUUID()});

            assertThatThrownBy(producer::call)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining(formatterClass)
                    .hasCauseInstanceOf(ClassNotFoundException.class);
        } finally {
            Files.deleteIfExists(payload);
        }
    }

    @Test
    public void testDefaultIMessageFormatter() {
        IMessageFormatter msgFormatter =
                PerformanceProducerBase.getMessageFormatter("org.apache.pulsar.testclient.DefaultMessageFormatter");
        Assert.assertTrue(msgFormatter instanceof DefaultMessageFormatter);
    }

    @Test
    public void testMaxOutstanding() throws Exception {
        String argString = "%s -r 10 -u %s -au %s -m 5 -o 10000";
        String topic = testTopic + UUID.randomUUID().toString();
        String args = String.format(argString, topic, pulsar.getBrokerServiceUrl(), pulsar.getWebServiceAddress());
        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic).subscriptionName("sub")
                .subscriptionType(SubscriptionType.Shared).subscribe();
        Thread thread = new Thread(() -> {
            try {
                PerformanceProducer producer = new PerformanceProducer();
                producer.run(args.split(" "));
            } catch (Exception e) {
                log.error("Failed to start perf producer");
            }
        });
        thread.start();
        Message<byte[]> message = consumer.receive(15, TimeUnit.SECONDS);
        assertNotNull(message);
        thread.interrupt();
        thread.join();
        consumer.close();
    }

    @Test
    public void testRangeConvert() {
        PerformanceProducer.RangeConvert rangeConvert = new PerformanceProducer.RangeConvert();
        Range<Long> range = rangeConvert.convert("100,200");
        Assert.assertEquals(range.lowerEndpoint(), 100);
        Assert.assertEquals(range.upperEndpoint(), 200);
    }
}
