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

import static org.apache.pulsar.broker.BrokerTestUtil.spyWithClassAndConstructorArgs;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.util.MockClock;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.BrokerTestBase;
import org.apache.pulsar.broker.service.Topic;
import org.apache.pulsar.broker.service.TopicFactory;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.common.api.proto.ProducerAccessMode;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * Uses a dedicated broker because the topic factory that intercepts producer removal is set at broker startup.
 */
@Test(groups = "broker")
public class ProducerReconnectDeduplicationTest extends BrokerTestBase {

    @BeforeClass(alwaysRun = true)
    @Override
    protected void setup() throws Exception {
        conf.setBrokerDeduplicationEnabled(true);
        conf.setTopicFactoryClassName(LateRemovalTopicFactory.class.getName());
        super.baseSetup();
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @Test(timeOut = 60000)
    public void testLateProducerRemovalDoesNotExpireReconnectedProducer() throws Exception {
        MockClock clock = new MockClock();
        doReturn(clock).when(pulsar).getClock();
        PersistentTopic topic = createTopic();
        String producerName = "reconnecting-producer";

        CountDownLatch resumeOriginalProducerRemovalLatch = new CountDownLatch(1);
        ExecutorService executor = Executors.newSingleThreadExecutor(new DefaultThreadFactory("dedup-removal-test"));
        try {
            Future<?> removal = pauseProducerRemoval(topic, producerName, resumeOriginalProducerRemovalLatch, executor);
            try (var replacementProducer = createProducer(topic, producerName)) {
                var replacementBrokerProducer = topic.getProducers().get(producerName);
                Position originalPosition = sendAndVerifyDeduplication(topic, replacementProducer, 42);

                resumeOriginalProducerRemovalLatch.countDown();
                removal.get(10, TimeUnit.SECONDS);

                Long inactiveSince = topic.getMessageDeduplication().getInactiveProducers().get(producerName);
                advancePastInactivityTimeout(clock);
                topic.checkMessageDeduplicationInfo();

                // Capture the sequence before a retry can recreate a purged entry.
                long lastPublishedSequenceId = topic.getLastPublishedSequenceId(producerName);
                replacementProducer.newMessage().sequenceId(42).value("retry-after-purge").send();
                assertThat(topic.getProducers().get(producerName)).isNotNull().isSameAs(replacementBrokerProducer);
                assertThat(topic.getLastPosition()).as("The retry must not add another entry")
                        .isEqualTo(originalPosition);
                assertThat(lastPublishedSequenceId).isEqualTo(42L);
                assertThat(inactiveSince).isNull();
            }
        } finally {
            resumeRemovalAndShutdownExecutor(resumeOriginalProducerRemovalLatch, executor);
        }
    }

    @Test(timeOut = 60000)
    public void testLateProducerRemovalDoesNotRefreshInactivityTimestamp() throws Exception {
        MockClock clock = new MockClock();
        doReturn(clock).when(pulsar).getClock();
        PersistentTopic topic = createTopic();
        String producerName = "reconnecting-producer";
        Map<String, Long> inactiveProducers = topic.getMessageDeduplication().getInactiveProducers();

        CountDownLatch resumeOriginalProducerRemovalLatch = new CountDownLatch(1);
        ExecutorService executor = Executors.newSingleThreadExecutor(new DefaultThreadFactory("dedup-removal-test"));
        try {
            Future<?> removal = pauseProducerRemoval(topic, producerName, resumeOriginalProducerRemovalLatch, executor);
            try (var replacementProducer = createProducer(topic, producerName)) {
                assertThat(inactiveProducers).doesNotContainKey(producerName);
            }
            // Wait for the broker to mark the replacement producer inactive after close.
            Awaitility.await().until(() -> inactiveProducers.containsKey(producerName));
            long replacementInactiveSince = inactiveProducers.get(producerName);

            // Advance one millisecond so a timestamp overwrite by the late callback is observable.
            clock.advance(1, TimeUnit.MILLISECONDS);
            resumeOriginalProducerRemovalLatch.countDown();
            removal.get(10, TimeUnit.SECONDS);

            assertThat(inactiveProducers).containsEntry(producerName, replacementInactiveSince);
        } finally {
            resumeRemovalAndShutdownExecutor(resumeOriginalProducerRemovalLatch, executor);
        }
    }

    public static class LateRemovalTopicFactory implements TopicFactory {
        @Override
        public <T extends Topic> T create(String topic, ManagedLedger ledger, BrokerService brokerService,
                                          Class<T> topicClass) {
            if (topicClass != PersistentTopic.class) {
                return null;
            }
            return spyWithClassAndConstructorArgs(topicClass, topic, ledger, brokerService);
        }
    }

    private PersistentTopic createTopic() throws Exception {
        String topicName = "persistent://" + newTopicName();
        admin.topics().createNonPartitionedTopic(topicName);
        return (PersistentTopic) pulsar.getBrokerService().getOrCreateTopic(topicName).get(10, TimeUnit.SECONDS);
    }

    private static Future<?> pauseProducerRemoval(PersistentTopic topic, String producerName,
                                                  CountDownLatch resumeOriginalProducerRemovalLatch,
                                                  ExecutorService executor)
            throws Exception {
        // The client Producer is already imported.
        var originalProducer = mock(org.apache.pulsar.broker.service.Producer.class);
        when(originalProducer.getTopic()).thenReturn(topic);
        when(originalProducer.getProducerName()).thenReturn(producerName);
        when(originalProducer.getAccessMode()).thenReturn(ProducerAccessMode.Shared);
        topic.addProducer(originalProducer, new CompletableFuture<>()).get(10, TimeUnit.SECONDS);

        CountDownLatch originalProducerRemovedLatch = new CountDownLatch(1);
        // Pause only the original producer after its mapping has been removed, so its replacement can disconnect.
        doAnswer(invocation -> {
            originalProducerRemovedLatch.countDown();
            assertThat(resumeOriginalProducerRemovalLatch.await(30, TimeUnit.SECONDS))
                    .as("Removal was not resumed").isTrue();
            return invocation.callRealMethod();
        }).when(topic).handleProducerRemoved(same(originalProducer));

        // Producer registration can run concurrently with removal during a reconnect.
        Future<?> removal = executor.submit(() -> topic.removeProducer(originalProducer));
        assertThat(originalProducerRemovedLatch.await(10, TimeUnit.SECONDS))
                .as("Original producer removal did not reach the pause point").isTrue();
        return removal;
    }

    private Producer<String> createProducer(PersistentTopic topic, String producerName)
            throws PulsarClientException {
        return pulsarClient.newProducer(Schema.STRING)
                .topic(topic.getName())
                .producerName(producerName)
                .enableBatching(false)
                .create();
    }

    private static Position sendAndVerifyDeduplication(PersistentTopic topic, Producer<String> producer,
                                                       long sequenceId) throws PulsarClientException {
        producer.newMessage().sequenceId(sequenceId).value("original").send();
        Position originalPosition = topic.getLastPosition();
        producer.newMessage().sequenceId(sequenceId).value("retry-before-removal").send();
        assertThat(topic.getLastPosition()).isEqualTo(originalPosition);
        return originalPosition;
    }

    private void advancePastInactivityTimeout(MockClock clock) {
        int timeoutMinutes = conf.getBrokerDeduplicationProducerInactivityTimeoutMinutes();
        clock.advance(timeoutMinutes, TimeUnit.MINUTES);
        // The purge only removes records strictly older than the cutoff.
        clock.advance(1, TimeUnit.MILLISECONDS);
    }

    private static void resumeRemovalAndShutdownExecutor(CountDownLatch resumeOriginalProducerRemovalLatch,
                                                         ExecutorService executor)
            throws InterruptedException {
        resumeOriginalProducerRemovalLatch.countDown();
        executor.shutdownNow();
        assertThat(executor.awaitTermination(30, TimeUnit.SECONDS)).isTrue();
    }
}
