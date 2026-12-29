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
package org.apache.pulsar.client.api.v5;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import com.google.common.collect.Sets;
import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.client.api.v5.config.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.v5.config.TransactionPolicy;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.common.api.proto.TxnAction;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.SystemTopicNames;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.common.policies.data.TenantInfoImpl;
import org.apache.pulsar.common.scalable.HashRange;
import org.apache.pulsar.common.scalable.SegmentTopicName;
import org.apache.pulsar.transaction.coordinator.TransactionCoordinatorID;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Recovery coverage for V5 transactions on scalable topics. Uses a single restartable broker
 * (the mock BookKeeper + metadata stores are reused across {@link #restartBroker()}, so segment
 * data and the {@code /txn} metadata layout survive a restart). After restart a segment topic is
 * reloaded cold, exercising {@code MetadataTransactionBuffer} / {@code MetadataPendingAckStore}
 * recovery: committed data must stay visible, aborted data must stay filtered, and committed
 * transactional acks must not be redelivered. Also covers the timeout sweep aborting a dangling
 * transaction.
 */
public class V5TransactionRecoveryTest extends MockedPulsarServiceBaseTest {

    private final String myNamespace = "pulsar/txn-recovery";

    private PulsarClient v5Client;

    @BeforeMethod
    @Override
    protected void setup() throws Exception {
        ServiceConfiguration config = getDefaultConf();
        config.setTransactionCoordinatorEnabled(true);
        config.setTopicLevelPoliciesEnabled(false);
        super.internalSetup(config);

        admin.clusters().createCluster("test",
                ClusterData.builder().serviceUrl(pulsar.getWebServiceAddress()).build());
        // SYSTEM_NAMESPACE's tenant IS "pulsar" (pulsar/system), which also owns myNamespace below.
        admin.tenants().createTenant(NamespaceName.SYSTEM_NAMESPACE.getTenant(),
                new TenantInfoImpl(Sets.newHashSet("appid1"), Sets.newHashSet("test")));
        admin.namespaces().createNamespace(myNamespace, Sets.newHashSet("test"));
        admin.namespaces().createNamespace(NamespaceName.SYSTEM_NAMESPACE.toString());
        pulsar.getPulsarResources().getNamespaceResources().getPartitionedTopicResources()
                .createPartitionedTopic(SystemTopicNames.TRANSACTION_COORDINATOR_ASSIGN,
                        new PartitionedTopicMetadata(1));

        v5Client = newV5Client(Duration.ofMinutes(2));
    }

    @AfterMethod(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        if (v5Client != null) {
            v5Client.close();
            v5Client = null;
        }
        super.internalCleanup();
    }

    private PulsarClient newV5Client(Duration txnTimeout) throws Exception {
        return PulsarClient.builder()
                .serviceUrl(pulsar.getBrokerServiceUrl())
                .transactionPolicy(TransactionPolicy.builder().timeout(txnTimeout).build())
                .build();
    }

    private String newScalableTopic(int numInitialSegments) throws Exception {
        String name = "topic://" + myNamespace + "/scalable-" + UUID.randomUUID().toString().substring(0, 8);
        admin.scalableTopics().createScalableTopic(name, numInitialSegments);
        return name;
    }

    @Test
    public void testDisableScalableTopicsAcrossRestart() throws Exception {
        assertThat(conf.isScalableTopicsEnabled()).isTrue();
        String topic = newScalableTopic(1);
        try (var producer = v5Client.newProducer(Schema.string()).topic(topic).create()) {
            producer.newMessage().value("before-disable").send();
        }
        var metadata = admin.scalableTopics().getMetadata(topic);
        var segmentInfo = metadata.getSegments().values().iterator().next();
        String segment = SegmentTopicName.fromParent(TopicName.get(topic),
                new HashRange(segmentInfo.getHashRange().getStart(), segmentInfo.getHashRange().getEnd()),
                segmentInfo.getSegmentId()).toString();
        assertThat(pulsar.getBrokerService().getTopicIfExists(segment).get()).isPresent();

        v5Client.close();
        restartBroker(config -> config.setScalableTopicsEnabled(false));
        assertThatThrownBy(() -> newV5Client(Duration.ofSeconds(10)))
                .hasMessageContaining("Broker does not support scalable-topics transactions");
        v5Client = PulsarClient.builder().serviceUrl(pulsar.getBrokerServiceUrl()).build();
        assertThat(pulsar.getPulsarResources().getScalableTopicResources()).isNull();
        assertThat(pulsar.getBrokerService().getScalableTopicService()).isNull();
        // The separate transaction setting must not override the feature-wide switch.
        assertThat(conf.isTransactionCoordinatorScalableTopicsEnabled()).isTrue();
        assertThat(pulsar.getTransactionCoordinatorV5()).isNull();
        assertThatThrownBy(() -> admin.transactions().getSlowScalableTransactions(null, 0, TimeUnit.SECONDS))
                .isInstanceOfSatisfying(PulsarAdminException.class, e -> assertThat(e.getStatusCode()).isEqualTo(503));
        assertThatThrownBy(() -> admin.transactions().getScalableTransactionMetadata(new TxnID(0, 0)))
                .isInstanceOfSatisfying(PulsarAdminException.class, e -> assertThat(e.getStatusCode()).isEqualTo(503));
        assertThatThrownBy(() -> admin.scalableTopics().getMetadata(topic))
                .isInstanceOf(PulsarAdminException.NotFoundException.class);
        assertThatThrownBy(() -> admin.scalableTopics().createScalableTopic(topic + "-new", 1))
                .isInstanceOf(PulsarAdminException.NotFoundException.class);
        for (String name : Set.of(topic, segment)) {
            assertThatThrownBy(() -> pulsar.getBrokerService().getTopicIfExists(name).get())
                    .hasCauseInstanceOf(BrokerServiceException.NotAllowedException.class)
                    .hasMessageContaining("Scalable topics are disabled");
            assertThatThrownBy(() -> admin.lookups().lookupTopic(name))
                    .isInstanceOf(PulsarAdminException.PreconditionFailedException.class)
                    .hasMessageContaining("Scalable topics are disabled");
        }
        assertThatThrownBy(() -> v5Client.newProducer(Schema.string()).topic(topic).create())
                .hasRootCauseInstanceOf(PulsarClientException.class)
                .hasMessageContaining("Scalable topics are disabled");
        assertThatThrownBy(() -> v5Client.newQueueConsumer(Schema.string()).topic(topic)
                .subscriptionName("queue").subscribe())
                .hasRootCauseInstanceOf(PulsarClientException.class)
                .hasMessageContaining("Scalable topics are disabled");
        assertThatThrownBy(() -> v5Client.newStreamConsumer(Schema.string()).topic(topic)
                .subscriptionName("stream").subscribe())
                .hasRootCauseInstanceOf(PulsarClientException.class)
                .hasMessageContaining("Scalable topics are disabled");
        assertThatThrownBy(() -> v5Client.newCheckpointConsumer(Schema.string()).topic(topic)
                .consumerGroup("checkpoint").create())
                .hasRootCauseInstanceOf(PulsarClientException.class)
                .hasMessageContaining("Scalable topics are disabled");
        // Ordinary topics remain available to the classic client while scalable topics are disabled.
        String regular = topic.replace("topic://", "persistent://") + "-regular";
        try (var producer = pulsarClient.newProducer().topic(regular).create()) {
            producer.send(new byte[] {1});
        }

        v5Client.close();
        restartBroker(config -> config.setScalableTopicsEnabled(true));
        v5Client = newV5Client(Duration.ofSeconds(10));
        assertThat(pulsar.getPulsarResources().getScalableTopicResources()).isNotNull();
        assertThat(pulsar.getBrokerService().getScalableTopicService()).isNotNull();
        assertThat(admin.scalableTopics().getMetadata(topic).getSegments().keySet())
                .isEqualTo(metadata.getSegments().keySet());
        try (var consumer = subscribe(topic, "after-enable")) {
            assertThat(consumer.receive(Duration.ofSeconds(10)).value()).isEqualTo("before-disable");
        }
    }

    private QueueConsumer<String> subscribe(String topic, String sub) throws Exception {
        return v5Client.newQueueConsumer(Schema.string())
                .topic(topic)
                .subscriptionName(sub)
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST)
                .subscribe();
    }

    /** Restart the broker (segment data + metadata survive) and rebuild the V5 client. */
    private void restartBrokerAndReconnect() throws Exception {
        v5Client.close();
        restartBroker();
        v5Client = newV5Client(Duration.ofMinutes(2));
    }

    @Test
    public void testPropertiesIdentifyOpenTransactionsAfterRestart() throws Exception {
        var properties = Map.of("job", "job-1", "attempt", "2", "owner", "application-label");
        var mutable = new HashMap<>(properties);
        var creation = v5Client.newTransactionAsync(mutable);
        mutable.clear();
        assertThat(creation.get().state()).isEqualTo(Transaction.State.OPEN);
        Transaction other = v5Client.newTransaction(Map.of("job", "job-2"));
        var open = admin.transactions().getSlowScalableTransactions(null, 1, TimeUnit.MINUTES);
        assertThat(open.values()).extracting(metadata -> metadata.properties)
                .containsExactlyInAnyOrder(properties, Map.of("job", "job-2"));
        other.abort();

        restartBrokerAndReconnect();

        var recovered = admin.transactions().getSlowScalableTransactionsAsync(null, 1, TimeUnit.MINUTES).get();
        assertThat(recovered.values()).singleElement().satisfies(metadata -> {
            assertThat(metadata.properties).isEqualTo(properties);
            assertThat(metadata.owner).isNotEqualTo("application-label");
            assertThat(metadata.status).isEqualTo("OPEN");
            assertThat(metadata.timeoutAt).isEqualTo(TimeUnit.MINUTES.toMillis(2));
            assertThat(metadata).isEqualTo(open.get(metadata.txnId));
        });
        assertThat(admin.transactions().getSlowScalableTransactions(null, 2, TimeUnit.MINUTES)).isEmpty();
    }

    @Test
    public void testScalableQueriesNeverFallBackToLegacyForOverlappingIds() throws Exception {
        var tcId = TransactionCoordinatorID.get(0);
        admin.lookups().lookupTopic(SystemTopicNames.TRANSACTION_COORDINATOR_ASSIGN.getPartition(0).toString());
        var legacy = pulsar.getTransactionMetadataStoreService();
        legacy.handleTcClientConnect(tcId).get();
        TxnID id = legacy.newTransaction(tcId, 60_000L, "legacy").get();
        assertThatThrownBy(() -> admin.transactions().getScalableTransactionMetadata(id))
                .isInstanceOf(PulsarAdminException.NotFoundException.class);
        assertThat(admin.transactions().getSlowScalableTransactions(null, 0, TimeUnit.SECONDS)).isEmpty();

        var properties = Map.of("owner", "legacy", "job", "scalable");
        var scalable = pulsar.getTransactionCoordinatorV5();
        assertThat(scalable.newTransaction(tcId, 60_000L, "scalable", properties).get()).isEqualTo(id);
        var metadata = admin.transactions().getScalableTransactionMetadataAsync(id).get();
        assertThat(metadata.owner).isEqualTo("scalable");
        assertThat(metadata.properties).isEqualTo(properties);
        assertThat(admin.transactions().getSlowScalableTransactions(0, 0, TimeUnit.SECONDS))
                .containsOnlyKeys(id.toString()).containsEntry(id.toString(), metadata);
        assertThat(admin.transactions().getSlowScalableTransactions(1, 0, TimeUnit.SECONDS)).isEmpty();
        assertThatThrownBy(() -> admin.transactions().getSlowScalableTransactions(-1, 0, TimeUnit.SECONDS))
                .isInstanceOf(PulsarAdminException.NotFoundException.class);
        assertThat(admin.transactions().getTransactionMetadata(id).owner).isEqualTo("legacy");
        assertThat(admin.transactions().getSlowTransactions(0, TimeUnit.SECONDS).get(id.toString()).owner)
                .isEqualTo("legacy");

        scalable.endTransaction(id, TxnAction.ABORT_VALUE).get();
        assertThat(admin.transactions().getSlowScalableTransactions(null, 0, TimeUnit.SECONDS)).isEmpty();
        var aborted = admin.transactions().getScalableTransactionMetadata(id);
        assertThat(aborted.status).isEqualTo("ABORTED");
        assertThat(aborted.properties).isEqualTo(properties);
        assertThat(admin.transactions().getTransactionMetadata(id).status).isEqualTo("OPEN");
    }

    @Test
    public void testCommittedMessagesVisibleAfterBrokerRestart() throws Exception {
        // Commit a transaction, then restart so the segment topic is reloaded cold. The transaction
        // buffer recovers from the /txn metadata and re-exposes the committed messages.
        String topic = newScalableTopic(2);
        @Cleanup
        Producer<String> producer = v5Client.newProducer(Schema.string()).topic(topic).create();

        Transaction txn = v5Client.newTransaction();
        Set<String> sent = new HashSet<>();
        for (int i = 0; i < 10; i++) {
            String v = "v-" + i;
            producer.newMessage().key("k-" + i).transaction(txn).value(v).send();
            sent.add(v);
        }
        txn.commit();
        producer.close();

        restartBrokerAndReconnect();

        @Cleanup
        QueueConsumer<String> consumer = subscribe(topic, "after-restart-sub");
        Set<String> got = new HashSet<>();
        for (int i = 0; i < sent.size(); i++) {
            Message<String> msg = consumer.receive(Duration.ofSeconds(15));
            assertNotNull(msg, "committed message #" + i + " must survive restart");
            got.add(msg.value());
            consumer.acknowledge(msg.id());
        }
        assertEquals(got, sent, "every committed message must be visible after recovery");
        assertNull(consumer.receive(Duration.ofMillis(500)), "no extra messages");
    }

    @Test
    public void testAbortedMessagesFilteredAfterBrokerRestart() throws Exception {
        // Abort a transaction and publish a non-transactional sentinel, then restart. Recovery must
        // rebuild the aborted set (from the durable ABORTED header / aborted records) so the aborted
        // messages stay filtered and only the sentinel is delivered.
        String topic = newScalableTopic(1);
        @Cleanup
        Producer<String> producer = v5Client.newProducer(Schema.string()).topic(topic).create();

        Transaction txn = v5Client.newTransaction();
        for (int i = 0; i < 5; i++) {
            producer.newMessage().transaction(txn).value("aborted-" + i).send();
        }
        txn.abort();
        producer.newMessage().value("sentinel").send();
        producer.close();

        restartBrokerAndReconnect();

        @Cleanup
        QueueConsumer<String> consumer = subscribe(topic, "after-restart-abort-sub");
        Message<String> msg = consumer.receive(Duration.ofSeconds(15));
        assertNotNull(msg, "the non-transactional sentinel must be delivered after restart");
        assertEquals(msg.value(), "sentinel", "aborted messages must stay filtered after recovery");
        consumer.acknowledge(msg.id());
        assertNull(consumer.receive(Duration.ofMillis(500)), "no aborted messages after the sentinel");
    }

    @Test
    public void testTransactionalAcksSurviveBrokerRestart() throws Exception {
        // Acknowledge messages inside a committed transaction, then restart. The pending-ack store
        // recovery (and the durable cursor) must keep them acknowledged — no redelivery.
        String topic = newScalableTopic(1);
        @Cleanup
        Producer<String> producer = v5Client.newProducer(Schema.string()).topic(topic).create();
        int n = 10;
        for (int i = 0; i < n; i++) {
            producer.newMessage().value("m-" + i).send();
        }

        // Acknowledge all inside the transaction, keeping the consumer open through commit so the
        // async ack operations complete before commit (closing it early fails them).
        Transaction txn = v5Client.newTransaction();
        QueueConsumer<String> consumer = subscribe(topic, "ack-sub");
        for (int i = 0; i < n; i++) {
            Message<String> m = consumer.receive(Duration.ofSeconds(5));
            assertNotNull(m, "delivery #" + i);
            consumer.acknowledge(m.id(), txn);
        }
        txn.commit();
        consumer.close();

        // Pre-restart: confirm the committed acks have materialised (a fresh consumer on the same
        // subscription sees nothing), so the restart genuinely exercises recovery of acked state.
        {
            @Cleanup
            QueueConsumer<String> check = subscribe(topic, "ack-sub");
            assertNull(check.receive(Duration.ofSeconds(10)), "committed acks must materialise before restart");
        }

        restartBrokerAndReconnect();

        @Cleanup
        QueueConsumer<String> after = subscribe(topic, "ack-sub");
        assertNull(after.receive(Duration.ofSeconds(10)),
                "committed transactional acks must not be redelivered after restart");
    }
}
