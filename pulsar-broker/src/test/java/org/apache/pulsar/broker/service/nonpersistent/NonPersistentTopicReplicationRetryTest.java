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
package org.apache.pulsar.broker.service.nonpersistent;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.BrokerTestBase;
import org.apache.pulsar.broker.service.Producer;
import org.apache.pulsar.broker.service.Topic;
import org.apache.pulsar.broker.service.TopicFactory;
import org.awaitility.Awaitility;
import org.mockito.Mockito;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class NonPersistentTopicReplicationRetryTest extends BrokerTestBase {

    @BeforeClass(alwaysRun = true)
    @Override
    protected void setup() throws Exception {
        conf.setTopicFactoryClassName(TestTopicFactory.class.getName());
        super.baseSetup();
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @DataProvider(name = "terminationOperations")
    public Object[][] terminationOperations() {
        return new Object[][] {{"close"}, {"delete"}};
    }

    @Test(dataProvider = "terminationOperations", timeOut = 30000)
    public void testFailedReplicationCheckStopsRetryingAfterTopicTerminated(String operation) throws Exception {
        String topicName = "non-persistent://prop/ns-abc/replication-retry-" + UUID.randomUUID();
        admin.lookups().lookupTopic(topicName);
        RetryTrackingNonPersistentTopic topic = (RetryTrackingNonPersistentTopic) pulsar.getBrokerService()
                .getTopic(topicName, true).get(10, TimeUnit.SECONDS).orElseThrow();
        try {
            topic.setFailReplicationCheck(true);
            assertThatThrownBy(() -> topic.checkReplicationAndRetryOnFailure().get(10, TimeUnit.SECONDS))
                    .hasRootCauseMessage("Injected replication check failure");

            if ("close".equals(operation)) {
                topic.close(true, true).get(10, TimeUnit.SECONDS);
            } else {
                topic.delete().get(10, TimeUnit.SECONDS);
            }
            assertThat(topic.isFenced()).isTrue();

            // The failed check scheduled a retry. Wait for it to run on the terminated topic.
            Awaitility.await().atMost(5, TimeUnit.SECONDS)
                    .until(() -> topic.getRetryAttemptsWhileFenced() >= 1);
            // A retry that was not stopped would schedule another one during this interval.
            String pastTense = "close".equals(operation) ? "closed" : "deleted";
            Thread.sleep(1500);
            assertThat(topic.getChecksWhileFenced())
                    .as("replication checks after the topic was %s", pastTense).isZero();
            assertThat(topic.getRetryAttemptsWhileFenced())
                    .as("retry attempts after the topic was %s", pastTense).isEqualTo(1);

            assertThat(topic.checkReplicationAndRetryOnFailure().get(10, TimeUnit.SECONDS)).isNull();
            assertThat(topic.getChecksWhileFenced()).isZero();
        } finally {
            topic.setFailReplicationCheck(false);
            if (!topic.isFenced()) {
                topic.close(true, true).get(10, TimeUnit.SECONDS);
            }
        }
    }

    @Test(timeOut = 30000)
    public void testFailedCloseUnfencesAndResumesReplicationRetry() throws Exception {
        String topicName = "non-persistent://prop/ns-abc/replication-retry-close-" + UUID.randomUUID();
        admin.lookups().lookupTopic(topicName);
        RetryTrackingNonPersistentTopic topic = (RetryTrackingNonPersistentTopic) pulsar.getBrokerService()
                .getTopic(topicName, true).get(10, TimeUnit.SECONDS).orElseThrow();
        CompletableFuture<Void> disconnectFuture = new CompletableFuture<>();
        Producer failingProducer = Mockito.mock(Producer.class);
        Mockito.doReturn(disconnectFuture).when(failingProducer).disconnect(Mockito.any());
        topic.getProducers().put("failing-producer", failingProducer);
        try {
            topic.setFailReplicationCheck(true);
            assertThatThrownBy(() -> topic.checkReplicationAndRetryOnFailure().get(10, TimeUnit.SECONDS))
                    .hasRootCauseMessage("Injected replication check failure");

            CompletableFuture<Void> closeFuture = topic.close(true, false);
            assertThat(topic.isFenced()).isTrue();
            // Let the scheduled retry run while the close is pending, so it is skipped because of the fence.
            Awaitility.await().atMost(5, TimeUnit.SECONDS)
                    .until(() -> topic.getRetryAttemptsWhileFenced() >= 1);
            int checksBeforeUnfence = topic.getReplicationChecks();

            disconnectFuture.completeExceptionally(new RuntimeException("Injected disconnect failure"));
            assertThatThrownBy(() -> closeFuture.get(10, TimeUnit.SECONDS))
                    .hasRootCauseMessage("Injected disconnect failure");
            assertThat(topic.isFenced()).isFalse();

            Awaitility.await().atMost(3, TimeUnit.SECONDS)
                    .until(() -> topic.getReplicationChecks() > checksBeforeUnfence);
            int checksAfterResume = topic.getReplicationChecks();
            // The resumed check failed again and must keep retrying.
            Awaitility.await().atMost(3, TimeUnit.SECONDS)
                    .until(() -> topic.getReplicationChecks() > checksAfterResume);
        } finally {
            topic.getProducers().remove("failing-producer");
            topic.setFailReplicationCheck(false);
            if (!topic.isFenced()) {
                topic.close(true, true).get(10, TimeUnit.SECONDS);
            }
        }
    }

    @Test(timeOut = 30000)
    public void testFailedDeleteUnfencesAndResumesReplicationRetry() throws Exception {
        String topicName = "non-persistent://prop/ns-abc/replication-retry-delete-" + UUID.randomUUID();
        admin.lookups().lookupTopic(topicName);
        RetryTrackingNonPersistentTopic topic = (RetryTrackingNonPersistentTopic) pulsar.getBrokerService()
                .getTopic(topicName, true).get(10, TimeUnit.SECONDS).orElseThrow();
        CompletableFuture<Void> deletePoliciesFuture = new CompletableFuture<>();
        topic.setDeleteTopicPoliciesFuture(deletePoliciesFuture);
        try {
            topic.setFailReplicationCheck(true);
            assertThatThrownBy(() -> topic.checkReplicationAndRetryOnFailure().get(10, TimeUnit.SECONDS))
                    .hasRootCauseMessage("Injected replication check failure");

            CompletableFuture<Void> deleteFuture = topic.delete();
            assertThat(topic.isFenced()).isTrue();
            // Let the scheduled retry run while the delete is pending, so it is skipped because of the fence.
            Awaitility.await().atMost(5, TimeUnit.SECONDS)
                    .until(() -> topic.getRetryAttemptsWhileFenced() >= 1);
            int checksBeforeUnfence = topic.getReplicationChecks();

            deletePoliciesFuture.completeExceptionally(new RuntimeException("Injected delete failure"));
            assertThatThrownBy(() -> deleteFuture.get(10, TimeUnit.SECONDS))
                    .hasRootCauseMessage("Injected delete failure");
            assertThat(topic.isFenced()).isFalse();

            Awaitility.await().atMost(3, TimeUnit.SECONDS)
                    .until(() -> topic.getReplicationChecks() > checksBeforeUnfence);
            int checksAfterResume = topic.getReplicationChecks();
            // The resumed check failed again and must keep retrying.
            Awaitility.await().atMost(3, TimeUnit.SECONDS)
                    .until(() -> topic.getReplicationChecks() > checksAfterResume);
        } finally {
            topic.setDeleteTopicPoliciesFuture(null);
            topic.setFailReplicationCheck(false);
            if (!topic.isFenced()) {
                topic.close(true, true).get(10, TimeUnit.SECONDS);
            }
        }
    }

    public static class TestTopicFactory implements TopicFactory {
        @Override
        public <T extends Topic> T create(String topic, ManagedLedger ledger, BrokerService brokerService,
                                          Class<T> topicClazz) {
            if (topicClazz != NonPersistentTopic.class) {
                return null;
            }
            return topicClazz.cast(new RetryTrackingNonPersistentTopic(topic, brokerService));
        }
    }

    private static class RetryTrackingNonPersistentTopic extends NonPersistentTopic {
        private final AtomicInteger replicationChecks = new AtomicInteger();
        private final AtomicInteger checksWhileFenced = new AtomicInteger();
        private final AtomicInteger retryAttemptsWhileFenced = new AtomicInteger();
        private final AtomicReference<CompletableFuture<Void>> deleteTopicPoliciesFuture = new AtomicReference<>();
        private volatile boolean failReplicationCheck;

        RetryTrackingNonPersistentTopic(String topic, BrokerService brokerService) {
            super(topic, brokerService);
        }

        void setFailReplicationCheck(boolean failReplicationCheck) {
            this.failReplicationCheck = failReplicationCheck;
        }

        void setDeleteTopicPoliciesFuture(CompletableFuture<Void> future) {
            deleteTopicPoliciesFuture.set(future);
        }

        int getReplicationChecks() {
            return replicationChecks.get();
        }

        int getChecksWhileFenced() {
            return checksWhileFenced.get();
        }

        int getRetryAttemptsWhileFenced() {
            return retryAttemptsWhileFenced.get();
        }

        @Override
        long getPolicyUpdateFailureRetryDelaySeconds() {
            return 1;
        }

        @Override
        public CompletableFuture<Void> checkReplication() {
            replicationChecks.incrementAndGet();
            if (isFenced()) {
                checksWhileFenced.incrementAndGet();
            }
            if (failReplicationCheck) {
                return CompletableFuture.failedFuture(new RuntimeException("Injected replication check failure"));
            }
            return super.checkReplication();
        }

        @Override
        CompletableFuture<Void> checkReplicationAndRetryOnFailure() {
            if (isFenced()) {
                retryAttemptsWhileFenced.incrementAndGet();
            }
            return super.checkReplicationAndRetryOnFailure();
        }

        @Override
        public CompletableFuture<Void> deleteTopicPolicies() {
            CompletableFuture<Void> future = deleteTopicPoliciesFuture.get();
            return future != null ? future : super.deleteTopicPolicies();
        }
    }
}
