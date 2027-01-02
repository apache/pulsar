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
package org.apache.pulsar.broker.service;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.pulsar.common.policies.data.BacklogQuota.BacklogQuotaType.destination_storage;
import static org.apache.pulsar.common.policies.data.BacklogQuota.BacklogQuotaType.message_age;
import static org.apache.pulsar.compaction.Compactor.COMPACTION_SUBSCRIPTION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import io.prometheus.metrics.core.metrics.Histogram;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo.LedgerInfo;
import org.apache.bookkeeper.mledger.util.MockClock;
import org.apache.pulsar.broker.service.persistent.PersistentMessageExpiryMonitor;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.service.persistent.PersistentTopicMetrics;
import org.apache.pulsar.broker.testcontext.PulsarTestContext;
import org.apache.pulsar.broker.testcontext.SpyConfig.SpyType;
import org.apache.pulsar.common.policies.data.BacklogQuota;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class BrokerServiceBacklogQuotaTest {

    @Test
    public void testBacklogQuotaDurationSkipsEmptyRound() throws Exception {
        try (PulsarTestContext context = PulsarTestContext.builderForNonStartableContext().build()) {
            Histogram duration = newDurationHistogram();
            context.getBrokerService().monitorBacklogQuota(duration);
            assertThat(duration.getCount()).isZero();
        }
    }

    @Test(timeOut = 30000)
    public void testBacklogQuotaDurationPreservesFractionalSeconds() throws Exception {
        try (PulsarTestContext context = PulsarTestContext.builderForNonStartableContext()
                .spyConfigCustomizer(spies -> spies.brokerService(SpyType.SPY))
                .build()) {
            BrokerService broker = context.getBrokerService();
            var clock = new MockClock();
            doReturn(clock).when(broker).getClock();
            Histogram duration = newDurationHistogram();
            try {
                PersistentTopic topic = addTopic(broker, "persistent://public/default/single");
                var pendingRead = new CompletableFuture<Void>();
                when(topic.updateOldPositionInfo()).thenReturn(pendingRead);

                broker.monitorBacklogQuota(duration);
                // Advance time while the read is pending. Whole-second conversion would report zero.
                clock.advance(250, MILLISECONDS);
                pendingRead.complete(null);

                assertThat(duration.getCount()).isEqualTo(1L);
                assertThat(duration.getSum()).isEqualTo(0.25);
            } finally {
                broker.getTopics().clear();
            }
        }
    }

    @Test(timeOut = 30000)
    public void testBacklogQuotaDurationRecordedOnceAfterAllTopics() throws Exception {
        try (PulsarTestContext context = PulsarTestContext.builderForNonStartableContext()
                .spyConfigCustomizer(spies -> spies.brokerService(SpyType.SPY))
                .build()) {
            BrokerService broker = context.getBrokerService();
            var clock = new MockClock();
            doReturn(clock).when(broker).getClock();
            Histogram duration = newDurationHistogram();
            try {
                PersistentTopic firstTopic = addTopic(broker, "persistent://public/default/first");
                PersistentTopic pendingTopic = addTopic(broker, "persistent://public/default/pending");
                var pendingRead = new CompletableFuture<Void>();
                when(firstTopic.updateOldPositionInfo()).thenAnswer(invocation -> {
                    // The round must include synchronous work done during topic traversal.
                    clock.advance(2, SECONDS);
                    return CompletableFuture.completedFuture(null);
                });
                when(pendingTopic.updateOldPositionInfo()).thenReturn(pendingRead);

                broker.monitorBacklogQuota(duration);
                verify(firstTopic).updateOldPositionInfo();
                verify(pendingTopic).updateOldPositionInfo();
                assertThat(duration.getCount()).as("one topic is still pending").isZero();

                clock.advance(250, MILLISECONDS);
                pendingRead.complete(null);
                assertThat(duration.getCount()).as("one completed round").isEqualTo(1L);
                assertThat(duration.getSum()).isEqualTo(2.25);
            } finally {
                broker.getTopics().clear();
            }
        }
    }

    @Test
    public void testSizeQuotaEnforcedBeforeBacklogAgeReadFails() throws Exception {
        try (PulsarTestContext context = PulsarTestContext.builderForNonStartableContext()
                .spyConfigCustomizer(spies -> spies.brokerService(SpyType.SPY))
                .build()) {
            PersistentTopic topic = mock(PersistentTopic.class);
            when(topic.isSizeBacklogExceeded()).thenReturn(true);
            CompletableFuture<Void> ageRead = new CompletableFuture<>();
            when(topic.updateOldPositionInfo()).thenReturn(ageRead);
            BacklogQuotaManager quotaManager = mock(BacklogQuotaManager.class);
            doReturn(quotaManager).when(context.getBrokerService()).getBacklogQuotaManager();

            CompletableFuture<Void> check = context.getBrokerService().checkBacklogQuota(topic);

            // Size eviction must run on the checker thread, before the storage callback can run.
            verify(quotaManager).handleExceededBacklogQuota(topic, destination_storage, false);
            assertThat(check).isNotDone();
            var failure = new ManagedLedgerException("Failed to read the oldest entry");
            ageRead.completeExceptionally(failure);
            assertThat(check).failsWithin(5, SECONDS)
                    .withThrowableOfType(ExecutionException.class).havingCause().isSameAs(failure);
        }
    }

    @DataProvider
    public Object[][] producerSizePolicies() {
        return new Object[][] {
                {BacklogQuota.RetentionPolicy.producer_exception},
                {BacklogQuota.RetentionPolicy.producer_request_hold}
        };
    }

    private static PersistentTopic topicOverSizeQuota(Producer producer, BacklogQuota.RetentionPolicy sizePolicy,
                                                       BacklogQuota.RetentionPolicy agePolicy) {
        PersistentTopic topic = mock(PersistentTopic.class);
        when(topic.isSizeBacklogExceeded()).thenReturn(true);
        when(topic.getBacklogQuota(destination_storage)).thenReturn(BacklogQuota.builder()
                .limitSize(1500).retentionPolicy(sizePolicy).build());
        when(topic.getBacklogQuota(message_age)).thenReturn(BacklogQuota.builder()
                .limitTime(60).retentionPolicy(agePolicy).build());
        when(topic.getManagedLedger()).thenReturn(mock(ManagedLedger.class));
        when(topic.getPersistentTopicMetrics()).thenReturn(new PersistentTopicMetrics());
        when(topic.getProducers()).thenReturn(Map.of("producer", producer));
        when(producer.disconnect()).thenReturn(CompletableFuture.completedFuture(null));
        when(topic.updateOldPositionInfo()).thenReturn(CompletableFuture.completedFuture(null));
        when(topic.checkTimeBacklogExceeded(false)).thenReturn(CompletableFuture.completedFuture(true));
        return topic;
    }

    @Test(dataProvider = "producerSizePolicies")
    public void testAgeEvictionRunsAfterProducerSizePolicy(BacklogQuota.RetentionPolicy sizePolicy)
            throws Exception {
        try (PulsarTestContext context = PulsarTestContext.builderForNonStartableContext().build()) {
            context.getConfig().setPreciseTimeBasedBacklogQuotaCheck(true);
            Producer producer = mock(Producer.class);
            PersistentTopic topic = topicOverSizeQuota(producer, sizePolicy,
                    BacklogQuota.RetentionPolicy.consumer_backlog_eviction);
            var subscription = mock(PersistentSubscription.class);
            var expiryMonitor = mock(PersistentMessageExpiryMonitor.class);
            when(topic.getSubscriptions()).thenReturn(Map.of("sub", subscription));
            when(subscription.getExpiryMonitor()).thenReturn(expiryMonitor);

            context.getBrokerService().checkBacklogQuota(topic).get(5, SECONDS);

            var order = inOrder(producer, expiryMonitor);
            order.verify(producer).disconnect();
            order.verify(expiryMonitor).expireMessages(54);
        }
    }

    @Test(dataProvider = "producerSizePolicies")
    public void testAgeEvictionSkipsExpiredLedgerAfterProducerSizePolicy(BacklogQuota.RetentionPolicy sizePolicy)
            throws Exception {
        try (PulsarTestContext context = PulsarTestContext.builderForNonStartableContext().build()) {
            Producer producer = mock(Producer.class);
            PersistentTopic topic = topicOverSizeQuota(producer, sizePolicy,
                    BacklogQuota.RetentionPolicy.consumer_backlog_eviction);
            ManagedLedger ledger = topic.getManagedLedger();
            ManagedCursor cursor = mock(ManagedCursor.class);
            var clock = Clock.fixed(Instant.ofEpochSecond(120), ZoneOffset.UTC);
            var closed = new LedgerInfo().setLedgerId(1).setTimestamp(SECONDS.toMillis(1));
            var open = new LedgerInfo().setLedgerId(2).setTimestamp(0);
            var nextPosition = PositionFactory.create(2, -1);
            when(ledger.getConfig()).thenReturn(new ManagedLedgerConfig().setClock(clock));
            when(ledger.getSlowestConsumer()).thenReturn(cursor);
            when(ledger.getLedgersInfo()).thenReturn(new TreeMap<>(Map.of(1L, closed, 2L, open)));
            when(ledger.getLedgerInfo(1)).thenReturn(CompletableFuture.completedFuture(closed));
            when(ledger.getLedgerInfo(2)).thenReturn(CompletableFuture.completedFuture(open));
            when(cursor.getName()).thenReturn("sub");
            when(cursor.getMarkDeletedPosition()).thenReturn(PositionFactory.create(1, -1), nextPosition);

            context.getBrokerService().checkBacklogQuota(topic).get(5, SECONDS);

            var order = inOrder(producer, cursor);
            order.verify(producer).disconnect();
            order.verify(cursor).markDelete(nextPosition, null);
        }
    }

    @Test(dataProvider = "producerSizePolicies")
    public void testProducerPoliciesDisconnectOnlyOnce(BacklogQuota.RetentionPolicy policy) throws Exception {
        try (PulsarTestContext context = PulsarTestContext.builderForNonStartableContext().build()) {
            Producer producer = mock(Producer.class);
            PersistentTopic topic = topicOverSizeQuota(producer, policy, policy);

            context.getBrokerService().checkBacklogQuota(topic).get(5, SECONDS);

            verify(producer).disconnect();
            verify(topic, never()).checkTimeBacklogExceeded(false);
        }
    }

    @DataProvider
    public Object[][] agePolicies() {
        return new Object[][] {
                {BacklogQuota.RetentionPolicy.consumer_backlog_eviction},
                {BacklogQuota.RetentionPolicy.producer_exception},
                {BacklogQuota.RetentionPolicy.producer_request_hold}
        };
    }

    @Test(dataProvider = "agePolicies")
    public void testAgeQuotaRunsWhenCompactionAloneExceedsSizeLimit(BacklogQuota.RetentionPolicy agePolicy)
            throws Exception {
        try (PulsarTestContext context = PulsarTestContext.builderForNonStartableContext().build()) {
            context.getConfig().setPreciseTimeBasedBacklogQuotaCheck(true);
            PersistentTopic topic = mock(PersistentTopic.class);
            ManagedLedger ledger = mock(ManagedLedger.class);
            ManagedCursor compaction = mock(ManagedCursor.class);
            ManagedCursor regular = mock(ManagedCursor.class);
            var regularPosition = PositionFactory.create(1, 10);
            var compactionSubscription = mock(PersistentSubscription.class);
            var regularSubscription = mock(PersistentSubscription.class);
            var expiryMonitor = mock(PersistentMessageExpiryMonitor.class);
            var metrics = new PersistentTopicMetrics();
            var quota = BacklogQuota.builder().limitSize(3000).limitTime(60)
                    .retentionPolicy(BacklogQuota.RetentionPolicy.consumer_backlog_eviction).build();

            when(topic.updateOldPositionInfo()).thenReturn(CompletableFuture.completedFuture(null));
            when(topic.checkTimeBacklogExceeded(false)).thenReturn(CompletableFuture.completedFuture(true));
            when(topic.isSizeBacklogExceeded()).thenReturn(true);
            when(topic.getBacklogQuota(destination_storage)).thenReturn(quota);
            when(topic.getBacklogQuota(message_age)).thenReturn(BacklogQuota.builder().limitTime(60)
                    .retentionPolicy(agePolicy).build());
            Producer producer = mock(Producer.class);
            when(topic.getProducers()).thenReturn(Map.of("producer", producer));
            when(producer.disconnect()).thenReturn(CompletableFuture.completedFuture(null));
            when(topic.getManagedLedger()).thenReturn(ledger);
            when(topic.getPersistentTopicMetrics()).thenReturn(metrics);
            when(topic.getSubscription(COMPACTION_SUBSCRIPTION)).thenReturn(compactionSubscription);
            when(topic.getSubscriptions()).thenReturn(Map.of(COMPACTION_SUBSCRIPTION, compactionSubscription,
                    "regular", regularSubscription));
            when(ledger.getSlowestConsumer()).thenReturn(compaction);
            when(ledger.getCursors()).thenReturn(List.of(compaction, regular));
            when(ledger.getEstimatedBacklogSize(regularPosition)).thenReturn(1000L);
            when(compaction.getName()).thenReturn(COMPACTION_SUBSCRIPTION);
            when(compaction.getMarkDeletedPosition()).thenReturn(PositionFactory.create(1, 0));
            when(compactionSubscription.getCursor()).thenReturn(compaction);
            when(regular.getName()).thenReturn("regular");
            when(regular.isDurable()).thenReturn(true);
            when(regular.getMarkDeletedPosition()).thenReturn(regularPosition);
            when(regularSubscription.getExpiryMonitor()).thenReturn(expiryMonitor);
            when(expiryMonitor.expireMessages(54)).thenReturn(true);

            context.getBrokerService().checkBacklogQuota(topic).get(5, SECONDS);

            if (agePolicy == BacklogQuota.RetentionPolicy.consumer_backlog_eviction) {
                verify(expiryMonitor).expireMessages(54);
            } else {
                verify(producer).disconnect();
            }
            assertThat(metrics.getBacklogQuotaMetrics().getSizeBasedBacklogQuotaExceededEvictionCount()).isZero();
        }
    }

    @Test
    public void testAgeQuotaRunsWhenBacklogIsBetweenEvictionTargetAndSizeLimit() throws Exception {
        try (PulsarTestContext context = PulsarTestContext.builderForNonStartableContext().build()) {
            context.getConfig().setPreciseTimeBasedBacklogQuotaCheck(true);
            PersistentTopic topic = mock(PersistentTopic.class);
            ManagedLedger ledger = mock(ManagedLedger.class);
            ManagedCursor compaction = mock(ManagedCursor.class);
            ManagedCursor regular = mock(ManagedCursor.class);
            var regularPosition = PositionFactory.create(1, 10);
            var compactionSubscription = mock(PersistentSubscription.class);
            var regularSubscription = mock(PersistentSubscription.class);
            var expiryMonitor = mock(PersistentMessageExpiryMonitor.class);
            var metrics = new PersistentTopicMetrics();
            var quota = BacklogQuota.builder().limitSize(3000).limitTime(60)
                    .retentionPolicy(BacklogQuota.RetentionPolicy.consumer_backlog_eviction).build();

            when(topic.updateOldPositionInfo()).thenReturn(CompletableFuture.completedFuture(null));
            when(topic.checkTimeBacklogExceeded(false)).thenReturn(CompletableFuture.completedFuture(true));
            when(topic.isSizeBacklogExceeded()).thenReturn(true);
            when(topic.getBacklogQuota(destination_storage)).thenReturn(quota);
            when(topic.getBacklogQuota(message_age)).thenReturn(quota);
            when(topic.getManagedLedger()).thenReturn(ledger);
            when(topic.getPersistentTopicMetrics()).thenReturn(metrics);
            when(topic.getSubscription(COMPACTION_SUBSCRIPTION)).thenReturn(compactionSubscription);
            when(topic.getSubscriptions()).thenReturn(Map.of(COMPACTION_SUBSCRIPTION, compactionSubscription,
                    "regular", regularSubscription));
            when(ledger.getSlowestConsumer()).thenReturn(compaction);
            when(ledger.getCursors()).thenReturn(List.of(compaction, regular));
            // Above the 90% eviction target (2700) but not above the configured size limit (3000).
            when(ledger.getEstimatedBacklogSize(regularPosition)).thenReturn(2800L);
            when(compaction.getName()).thenReturn(COMPACTION_SUBSCRIPTION);
            when(compaction.getMarkDeletedPosition()).thenReturn(PositionFactory.create(1, 0));
            when(compactionSubscription.getCursor()).thenReturn(compaction);
            when(regular.getName()).thenReturn("regular");
            when(regular.isDurable()).thenReturn(true);
            when(regular.getMarkDeletedPosition()).thenReturn(regularPosition);
            when(regularSubscription.getExpiryMonitor()).thenReturn(expiryMonitor);
            when(expiryMonitor.expireMessages(54)).thenReturn(true);

            context.getBrokerService().checkBacklogQuota(topic).get(5, SECONDS);

            verify(expiryMonitor).expireMessages(54);
            assertThat(metrics.getBacklogQuotaMetrics().getSizeBasedBacklogQuotaExceededEvictionCount()).isZero();
        }
    }

    @Test
    public void testPropagatesTimeQuotaFailure() throws Exception {
        try (PulsarTestContext context = PulsarTestContext.builderForNonStartableContext()
                .spyConfigCustomizer(spies -> spies.brokerService(SpyType.SPY))
                .build()) {
            PersistentTopic topic = mock(PersistentTopic.class);
            CompletableFuture<Boolean> timeQuotaExceeded = new CompletableFuture<>();
            when(topic.updateOldPositionInfo()).thenReturn(CompletableFuture.completedFuture(null));
            when(topic.checkTimeBacklogExceeded(false)).thenReturn(timeQuotaExceeded);

            BacklogQuotaManager quotaManager = mock(BacklogQuotaManager.class);
            doReturn(quotaManager).when(context.getBrokerService()).getBacklogQuotaManager();
            var failure = new RejectedExecutionException("Producer connection event loop is shut down");
            doThrow(failure).when(quotaManager).handleExceededBacklogQuota(
                    topic, message_age, context.getConfig().isPreciseTimeBasedBacklogQuotaCheck());

            CompletableFuture<Void> check = context.getBrokerService().checkBacklogQuota(topic);
            assertThat(check).as("quota check while the time quota decision is pending").isNotDone();

            timeQuotaExceeded.complete(true);
            assertThat(check).failsWithin(5, SECONDS)
                    .withThrowableOfType(ExecutionException.class).havingCause().isSameAs(failure);
        }
    }

    @Test
    public void testQuotaCheckReturnsFailedFutureWhenPositionUpdateThrows() throws Exception {
        try (PulsarTestContext context = PulsarTestContext.builderForNonStartableContext().build()) {
            PersistentTopic topic = mock(PersistentTopic.class);
            var failure = new IllegalStateException("Position update failed");
            when(topic.updateOldPositionInfo()).thenThrow(failure);

            CompletableFuture<Void> check = context.getBrokerService().checkBacklogQuota(topic);

            assertThat(check).as("quota check after position update throws")
                    .failsWithin(5, SECONDS)
                    .withThrowableOfType(ExecutionException.class).havingCause().isSameAs(failure);
        }
    }

    private static Histogram newDurationHistogram() {
        return Histogram.builder().name("quota_check_seconds").help("Quota check duration").build();
    }

    private static PersistentTopic addTopic(BrokerService broker, String topicName) {
        PersistentTopic topic = mock(PersistentTopic.class);
        when(topic.getName()).thenReturn(topicName);
        when(topic.checkTimeBacklogExceeded(false)).thenReturn(CompletableFuture.completedFuture(false));
        broker.getTopics().put(topicName, CompletableFuture.completedFuture(Optional.of(topic)));
        return topic;
    }
}
