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
package org.apache.pulsar.io;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import io.netty.util.HashedWheelTimer;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.delayed.DelayedDeliveryTracker;
import org.apache.pulsar.broker.delayed.DelayedDeliveryTrackerFactory;
import org.apache.pulsar.broker.delayed.InMemoryDelayedDeliveryTracker;
import org.apache.pulsar.broker.service.persistent.AbstractPersistentDispatcherMultipleConsumers;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.impl.MessageImpl;
import org.apache.pulsar.common.functions.FunctionConfig;
import org.apache.pulsar.common.functions.FunctionConfig.ProcessingGuarantees;
import org.apache.pulsar.common.io.SourceConfig;
import org.apache.pulsar.functions.LocalRunner;
import org.apache.pulsar.functions.api.Context;
import org.apache.pulsar.functions.api.Function;
import org.apache.pulsar.functions.api.Record;
import org.apache.pulsar.functions.api.utils.FunctionRecord.FunctionRecordBuilder;
import org.apache.pulsar.io.core.Source;
import org.apache.pulsar.io.core.SourceContext;
import org.awaitility.Awaitility;
import org.testng.annotations.Test;

// The tracker factory is selected at broker startup, so this test needs its own broker.
@Test(groups = "broker-io")
public class PulsarRecordDeliveryTimeE2ETest extends AbstractPulsarE2ETest {

    private static final String NAMESPACE = "record-delivery-time";
    private static final String SUBSCRIPTION = "shared";
    private static final long TICK_MILLIS = 1;
    private static final Duration TIMEOUT = Duration.ofSeconds(15);

    @Override
    protected void configureBroker(ServiceConfiguration brokerConfig) {
        brokerConfig.setDelayedDeliveryTrackerFactoryClassName(ClockedTrackerFactory.class.getName());
        brokerConfig.setDelayedDeliveryTickTimeMillis(TICK_MILLIS);
        brokerConfig.setDelayedDeliveryDeliverAtTimeStrict(true);
    }

    @Test
    public void testSourceScheduledDelivery() throws Exception {
        String output = createOutputTopic();
        ClockedTrackerFactory tracker = trackerFactory();
        long deliverAt = tracker.now.get().plusSeconds(1).toEpochMilli();
        SourceRecord invalid = new SourceRecord("invalid", Optional.of(-1L), new CompletableFuture<>());
        SourceRecord immediate = new SourceRecord("immediate", Optional.empty(), new CompletableFuture<>());
        SourceRecord scheduled = new SourceRecord("scheduled", Optional.of(deliverAt), new CompletableFuture<>());
        SourceConfig sourceConfig = SourceConfig.builder()
                .tenant(tenant)
                .namespace(NAMESPACE)
                .name("delivery-source")
                .className(DeliverySource.class.getName())
                .topicName(output)
                .parallelism(1)
                .processingGuarantees(ProcessingGuarantees.ATLEAST_ONCE)
                .build();

        try (Consumer<String> consumer = subscribe(output);
                LocalRunner runner = localRunner().sourceConfig(sourceConfig).build()) {
            runner.start(false);
            DeliverySource.records.add(invalid);
            assertFalse(invalid.acknowledged().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS),
                    "The negative delivery timestamp should fail the record");

            DeliverySource.records.add(immediate);
            DeliverySource.records.add(scheduled);
            assertTrue(immediate.acknowledged().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS));
            assertTrue(scheduled.acknowledged().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS),
                    "The scheduled record should be acknowledged while the broker clock is still before deliverAt");
            assertEquals(admin.topics().getStats(output).getMsgInCounter(), 2L);

            assertReceived(consumer, "immediate", 0);
            assertScheduledDelivery(consumer, output, "scheduled", deliverAt);
        } finally {
            DeliverySource.records.clear();
        }
    }

    @Test
    public void testFunctionScheduledDelivery() throws Exception {
        String output = createOutputTopic();
        String input = "persistent://" + tenant + "/" + NAMESPACE + "/input";
        long deliverAt = trackerFactory().now.get().plusSeconds(1).toEpochMilli();
        FunctionConfig functionConfig = FunctionConfig.builder()
                .tenant(tenant)
                .namespace(NAMESPACE)
                .name("delivery-function")
                .className(DeliveryFunction.class.getName())
                .runtime(FunctionConfig.Runtime.JAVA)
                .parallelism(1)
                .processingGuarantees(ProcessingGuarantees.ATLEAST_ONCE)
                .inputs(List.of(input))
                .subscriptionPosition(SubscriptionInitialPosition.Earliest)
                .output(output)
                .userConfig(Map.of("deliverAt", deliverAt))
                .build();

        try (Consumer<String> consumer = subscribe(output);
                Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(input).create();
                LocalRunner runner = localRunner().functionConfig(functionConfig).build()) {
            runner.start(false);
            producer.send("overridden");
            producer.send("cleared");

            assertReceived(consumer, "cleared", 0);
            assertScheduledDelivery(consumer, output, "overridden", deliverAt);
        }
    }

    private String createOutputTopic() throws Exception {
        admin.namespaces().createNamespace(tenant + "/" + NAMESPACE);
        return "persistent://" + tenant + "/" + NAMESPACE + "/output";
    }

    private Consumer<String> subscribe(String output) throws Exception {
        return pulsarClient.newConsumer(Schema.STRING)
                .topic(output)
                .subscriptionName(SUBSCRIPTION)
                .subscriptionType(SubscriptionType.Shared)
                .subscribe();
    }

    @SuppressWarnings("deprecation")
    private LocalRunner.LocalRunnerBuilder localRunner() {
        return LocalRunner.builder()
                .brokerServiceUrl(pulsar.getBrokerServiceUrlTls())
                .clientAuthPlugin(workerConfig.getBrokerClientAuthenticationPlugin())
                .clientAuthParams(workerConfig.getBrokerClientAuthenticationParameters())
                .useTls(true)
                .tlsTrustCertFilePath(TLS_TRUST_CERT_FILE_PATH)
                .tlsAllowInsecureConnection(true);
    }

    private ClockedTrackerFactory trackerFactory() {
        return (ClockedTrackerFactory) pulsar.getBrokerService().getDelayedDeliveryTrackerFactory();
    }

    private void assertScheduledDelivery(Consumer<String> consumer, String topic, String value, long deliverAt)
            throws Exception {
        Awaitility.await().atMost(TIMEOUT).untilAsserted(() -> assertEquals(
                admin.topics().getStats(topic).getSubscriptions().get(SUBSCRIPTION).getMsgDelayed(), 1L));
        // Strict tracking uses the frozen clock as its cutoff, so this probe stays before the deadline.
        assertNull(consumer.receive(200, TimeUnit.MILLISECONDS));
        trackerFactory().now.set(Instant.ofEpochMilli(deliverAt));
        assertReceived(consumer, value, deliverAt);
    }

    private static void assertReceived(Consumer<String> consumer, String value, long deliverAt) throws Exception {
        MessageImpl<String> message = (MessageImpl<String>) consumer.receive((int) TIMEOUT.toSeconds(),
                TimeUnit.SECONDS);
        assertNotNull(message, "Missing output: " + value);
        assertEquals(message.getValue(), value);
        assertEquals(message.getDeliverAtTime(), deliverAt, "Wire delivery timestamp for " + value);
        consumer.acknowledge(message);
    }

    public static class DeliverySource implements Source<String> {
        private static final BlockingQueue<SourceRecord> records = new LinkedBlockingQueue<>();

        @Override
        public void open(Map<String, Object> config, SourceContext context) {
        }

        @Override
        public Record<String> read() throws InterruptedException {
            return records.take();
        }

        @Override
        public void close() {
        }
    }

    private record SourceRecord(String value, Optional<Long> deliverAt, CompletableFuture<Boolean> acknowledged)
            implements Record<String> {

        @Override
        public String getValue() {
            return value;
        }

        @Override
        public Optional<Long> getDeliverAtTime() {
            return deliverAt;
        }

        @Override
        public void ack() {
            acknowledged.complete(true);
        }

        @Override
        public void fail() {
            acknowledged.complete(false);
        }
    }

    public static class DeliveryFunction implements Function<String, Record<String>> {
        @Override
        public Record<String> process(String input, Context context) {
            long deliverAt = ((Number) context.getUserConfigValue("deliverAt").orElseThrow()).longValue();
            FunctionRecordBuilder<String> builder = context.newOutputRecordBuilder(Schema.STRING)
                    .deliverAtTime(deliverAt + TimeUnit.HOURS.toMillis(1));
            return builder.deliverAtTime("cleared".equals(input) ? null : deliverAt).value(input).build();
        }
    }

    public static class ClockedTrackerFactory implements DelayedDeliveryTrackerFactory {
        private final AtomicReference<Instant> now = new AtomicReference<>(Instant.now());
        private HashedWheelTimer timer;
        private ServiceConfiguration brokerConfig;

        @Override
        public void initialize(PulsarService pulsarService) {
            brokerConfig = pulsarService.getConfig();
            timer = new HashedWheelTimer(new DefaultThreadFactory("test-delayed-delivery"),
                    TICK_MILLIS, TimeUnit.MILLISECONDS);
        }

        @Override
        public DelayedDeliveryTracker newTracker(AbstractPersistentDispatcherMultipleConsumers dispatcher) {
            InstantSource clock = now::get;
            return new InMemoryDelayedDeliveryTracker(dispatcher, timer, TICK_MILLIS, clock.withZone(ZoneOffset.UTC),
                    brokerConfig.isDelayedDeliveryDeliverAtTimeStrict(), 0);
        }

        @Override
        public void close() {
            timer.stop();
        }
    }
}
