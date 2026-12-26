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
package org.apache.pulsar.broker.transaction.buffer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.transaction.TransactionTestBase;
import org.apache.pulsar.broker.transaction.buffer.impl.TopicTransactionBuffer;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.transaction.Transaction;
import org.apache.pulsar.client.api.transaction.TransactionCoordinatorClient;
import org.apache.pulsar.common.naming.TopicName;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Transaction buffer close test.
 */
@CustomLog
@Test(groups = "broker")
public class TransactionBufferCloseTest extends TransactionTestBase {

    @BeforeClass(alwaysRun = true)
    protected void setup() throws Exception {
        setUpBase(1, 16, null, 0);
        Awaitility.await().until(() -> pulsarClient
                                           .getTransactionCoordinatorClient()
                                           .getState() == TransactionCoordinatorClient.State.READY);
    }

    @AfterClass(alwaysRun = true)
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @DataProvider(name = "isPartition")
    public Object[][] isPartition() {
        return new Object[][]{
                { true }, { false }
        };
    }

    @Test(timeOut = 10_000, dataProvider = "isPartition")
    public void deleteTopicCloseTransactionBufferTest(boolean isPartition) throws Exception {
        int partitionCount = isPartition ? 30 : 1;
        List<TopicName> topicNames = createAndLoadTopics(isPartition, partitionCount);
        String namespaceName = topicNames.get(0).getNamespace();
        checkSnapshotPublisherCount(namespaceName, 1);

        for (int i = 0; i < topicNames.size(); i++) {
            deleteTopic(isPartition, topicNames.get(i));
            // When delete all topics of the namespace, the publisher count should be 0.
            int expectCount = i == topicNames.size() - 1 ? 0 : 1;
            checkSnapshotPublisherCount(namespaceName, expectCount);
        }
    }

    private void deleteTopic(boolean isPartition, TopicName topicName) throws PulsarAdminException {
        if (isPartition) {
            admin.topics().deletePartitionedTopic(topicName.getPartitionedTopicName(), true);
        } else {
            admin.topics().delete(topicName.getPartitionedTopicName(), true);
        }
    }

    @Test(timeOut = 10_000, dataProvider = "isPartition")
    public void unloadTopicCloseTransactionBufferTest(boolean isPartition) throws Exception {
        int partitionCount = isPartition ? 30 : 1;
        List<TopicName> topicNames = createAndLoadTopics(isPartition, partitionCount);
        String namespaceName = topicNames.get(0).getNamespace();
        checkSnapshotPublisherCount(namespaceName, 1);

        for (int i = 0; i < topicNames.size(); i++) {
            admin.topics().unload(topicNames.get(i).getPartitionedTopicName());
            // When unload all topics of the namespace, the publisher count should be 0.
            int expectCount = i == topicNames.size() - 1 ? 0 : 1;
            checkSnapshotPublisherCount(namespaceName, expectCount);
        }
    }

    @Test(timeOut = 60_000)
    public void testMessagesDeliveredAfterFailedTopicClose() throws Exception {
        String topic = "persistent://" + NAMESPACE1 + "/failed-close-" + RandomStringUtils.randomAlphabetic(5);
        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(topic).subscriptionName("sub")
                .subscribe();
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic)
                .sendTimeout(0, TimeUnit.SECONDS).create();
        producer.send("before-close");
        assertReceived(consumer, "before-close");

        // The client sends acks asynchronously. An ack that is lost in the close would make the broker deliver
        // "before-close" again.
        PersistentTopic persistentTopic = getPersistentTopic(topic);
        Awaitility.await().untilAsserted(() ->
                assertThat(persistentTopic.getSubscription("sub").getNumberOfEntriesInBacklog(true))
                        .as("backlog").isZero());

        // Fail the close of the topic at one of its subscriptions. This puts the topic back into service.
        PersistentSubscription failingSubscription = mock(PersistentSubscription.class);
        when(failingSubscription.close(anyBoolean(), any()))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("injected close failure")));
        persistentTopic.getSubscriptions().put("failing-sub", failingSubscription);
        assertThatThrownBy(() -> persistentTopic.close(false).get(30, TimeUnit.SECONDS))
                .hasRootCauseMessage("injected close failure");
        persistentTopic.getSubscriptions().remove("failing-sub");

        producer.send("after-close");
        assertReceived(consumer, "after-close");
        Transaction txn = pulsarClient.newTransaction().build().get();
        producer.newMessage(txn).value("transactional").send();
        txn.commit().get();
        assertReceived(consumer, "transactional");
        assertThat(getPersistentTopic(topic)).as("topic in service").isSameAs(persistentTopic);

        // The next close succeeds, and closes the transaction buffer too.
        admin.topics().unload(topic);
        assertThat(((TopicTransactionBuffer) persistentTopic.getTransactionBuffer()).checkIfClosed())
                .as("transaction buffer is closed").isTrue();
    }

    @Test(timeOut = 60_000)
    public void testTopicUnloadedWhenTransactionBufferFailsToClose() throws Exception {
        String topic = "persistent://" + NAMESPACE1 + "/failed-tb-close-" + RandomStringUtils.randomAlphabetic(5);
        PulsarService pulsar = getPulsarServiceList().get(0);
        TransactionBufferProvider originalProvider = pulsar.getTransactionBufferProvider();
        pulsar.setTransactionBufferProvider(originTopic -> new TopicTransactionBuffer((PersistentTopic) originTopic) {
            @Override
            public CompletableFuture<Void> closeAsync() {
                return super.closeAsync().thenCompose(__ ->
                        CompletableFuture.failedFuture(new RuntimeException("injected close failure")));
            }
        });
        try {
            admin.topics().createNonPartitionedTopic(topic);
            getPersistentTopic(topic);
        } finally {
            pulsar.setTransactionBufferProvider(originalProvider);
        }

        // The closed transaction buffer can't be used anymore, so the topic must not be put back into service.
        admin.topics().unload(topic);

        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(topic).subscriptionName("sub")
                .subscribe();
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic)
                .sendTimeout(0, TimeUnit.SECONDS).create();
        producer.send("after-unload");
        assertReceived(consumer, "after-unload");
    }

    private PersistentTopic getPersistentTopic(String topic) {
        return (PersistentTopic) getPulsarServiceList().get(0).getBrokerService().getTopicReference(topic)
                .orElseThrow();
    }

    private static void assertReceived(Consumer<String> consumer, String expected) throws PulsarClientException {
        Message<String> message = consumer.receive(15, TimeUnit.SECONDS);
        assertThat(message).as("message '%s'", expected).isNotNull();
        assertThat(message.getValue()).isEqualTo(expected);
        consumer.acknowledge(message);
    }

    @SuppressWarnings("deprecation")
    private List<TopicName> createAndLoadTopics(boolean isPartition, int partitionCount)
            throws PulsarAdminException, PulsarClientException {
        String namespace = TENANT + "/ns-" + RandomStringUtils.randomAlphabetic(5);
        admin.namespaces().createNamespace(namespace, 3);
        String topic = namespace + "/tb-close-test";
        List<TopicName> topics = new ArrayList<>();

        for (int i = 0; i < 2; i++) {
            String t = topic + "-" + i;
            if (isPartition) {
                admin.topics().createPartitionedTopic(t, partitionCount);
            }
            pulsarClient.newProducer()
                    .topic(t)
                    .sendTimeout(0, TimeUnit.SECONDS)
                    .create()
                    .close();
            topics.add(TopicName.get(t));
        }
        return topics;
    }

}
