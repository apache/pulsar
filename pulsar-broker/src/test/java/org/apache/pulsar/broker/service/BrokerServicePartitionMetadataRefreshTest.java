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

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.bookkeeper.mledger.ManagedLedgerConfig.PROPERTY_SOURCE_TOPIC_KEY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.bookkeeper.mledger.impl.ShadowManagedLedgerImpl;
import org.apache.pulsar.broker.namespace.LookupOptions;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.Notification;
import org.apache.pulsar.metadata.impl.LocalMemoryMetadataStore;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class BrokerServicePartitionMetadataRefreshTest extends SharedPulsarBaseTest {

    @DataProvider
    public Object[][] topicDomains() {
        return new Object[][]{{"persistent"}, {"non-persistent"}};
    }

    @DataProvider
    public Object[][] stalePartitionCounts() {
        return new Object[][]{
                {"persistent", 1}, {"non-persistent", 1},
                {"persistent", 0}, {"non-persistent", 0}
        };
    }

    @DataProvider
    public Object[][] shadowPartitionCounts() {
        return new Object[][]{{0}, {1}, {2}};
    }

    @Test(dataProvider = "shadowPartitionCounts", timeOut = 30_000)
    public void testShadowPartitionUsesRefreshedProperties(int cachedPartitions) throws Exception {
        TopicName source = newTopicName("persistent");
        TopicName shadow = newTopicName("persistent");
        boolean shadowTopicsEnabled = getConfig().isEnableShadowTopics();
        getConfig().setEnableShadowTopics(true);
        try (DelayedNotificationsStore writer = metadataWriter(shadow)) {
            admin.topics().createPartitionedTopic(source.toString(), 2);
            TopicName sourcePartition = source.getPartition(1);
            try (Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                    .topic(sourcePartition.toString()).create()) {
                producer.send("shadow source");
            }
            prepareMetadata(shadow, writer, cachedPartitions, 2,
                    Map.of(PROPERTY_SOURCE_TOPIC_KEY, source.toString()));
            for (int i = 0; i < 2; i++) {
                // The admin API provisions empty per-partition records without copying the shadow property.
                getPulsar().getPulsarResources().getTopicResources()
                        .createPersistentTopicAsync(shadow.getPartition(i)).get(5, SECONDS);
            }
            assertCachedPartitions(shadow, cachedPartitions);
            TopicName shadowPartition = shadow.getPartition(1);
            assertThat(getTopicReference(shadowPartition.toString())).isEmpty();

            PersistentTopic loaded = (PersistentTopic) getTopic(shadowPartition.toString(), true)
                    .get(10, SECONDS).orElseThrow();

            assertThat(loaded.getManagedLedger()).isInstanceOf(ShadowManagedLedgerImpl.class);
            assertThat(loaded.getShadowSourceTopic()).contains(sourcePartition);
            assertCachedPartitions(shadow, 2);
        } finally {
            getConfig().setEnableShadowTopics(shadowTopicsEnabled);
        }
    }

    @Test(dataProvider = "stalePartitionCounts", timeOut = 30_000)
    public void testNewPartitionLoadsWithStaleMetadata(String domain, int cachedPartitions) throws Exception {
        TopicName topic = newTopicName(domain);
        try (DelayedNotificationsStore writer = metadataWriter(topic)) {
            prepareMetadata(topic, writer, cachedPartitions, 2);
            TopicName partition = topic.getPartition(1);
            assertThat(getTopicReference(partition.toString())).isEmpty();

            assertThat(getTopic(partition.toString(), true).get(10, SECONDS)).isPresent();
            assertCachedPartitions(topic, 2);
            try (Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                    .topic(partition.toString()).create()) {
                producer.send("new partition");
            }
        }
    }

    @Test(dataProvider = "topicDomains", timeOut = 30_000)
    public void testValidCachedPartitionRefreshesOnlyForNonPersistentTopics(String domain) throws Exception {
        TopicName topic = newTopicName(domain);
        try (DelayedNotificationsStore writer = metadataWriter(topic)) {
            prepareMetadata(topic, writer, 1, 2);
            TopicName partition = topic.getPartition(0);
            assertThat(getTopicReference(partition.toString())).isEmpty();

            assertThat(getTopic(partition.toString(), true).get(10, SECONDS)).isPresent();
            // Non-persistent partitions must refresh even a valid count to check the deletion marker.
            assertCachedPartitions(topic, topic.isPersistent() ? 1 : 2);
        }
    }

    @Test(timeOut = 30_000)
    public void testNonPersistentPartitionWithStaleDeletionMarker() throws Exception {
        TopicName topic = newTopicName("non-persistent");
        try (DelayedNotificationsStore writer = metadataWriter(topic)) {
            prepareMetadata(topic, writer, 1, 0);
            PartitionedTopicMetadata deleted = new PartitionedTopicMetadata(1);
            deleted.deleted = true;
            writer.writeMetadata(deleted);
            assertThat(getPulsar().getBrokerService().fetchPartitionedTopicMetadataAsync(topic)
                    .get(5, SECONDS).deleted).isFalse();

            TopicName partition = topic.getPartition(0);
            List<TopicEventsListener.EventStage> createEvents = new CopyOnWriteArrayList<>();
            List<TopicEventsListener.EventStage> loadEvents = new CopyOnWriteArrayList<>();
            TopicEventsListener listener = (name, event, stage, t) -> {
                if (partition.toString().equals(name)) {
                    if (event == TopicEventsListener.TopicEvent.CREATE) {
                        createEvents.add(stage);
                    } else if (event == TopicEventsListener.TopicEvent.LOAD) {
                        loadEvents.add(stage);
                    }
                }
            };
            BrokerService brokerService = getPulsar().getBrokerService();
            brokerService.addTopicEventListener(listener);
            try {
                assertThat(getTopic(partition.toString(), true).get(10, SECONDS)).isEmpty();
                await().untilAsserted(() -> {
                    assertThat(createEvents).containsExactly(TopicEventsListener.EventStage.BEFORE,
                            TopicEventsListener.EventStage.FAILURE);
                    assertThat(loadEvents).containsExactly(TopicEventsListener.EventStage.BEFORE,
                            TopicEventsListener.EventStage.FAILURE);
                });
            } finally {
                brokerService.removeTopicEventListener(listener);
            }
        }
    }

    @Test(dataProvider = "topicDomains", timeOut = 30_000)
    public void testInvalidPartitionIsRejectedUsingRefreshedCount(String domain) throws Exception {
        TopicName topic = newTopicName(domain);
        try (DelayedNotificationsStore writer = metadataWriter(topic)) {
            prepareMetadata(topic, writer, 1, 2);
            TopicName invalidPartition = topic.getPartition(2);

            assertThatThrownBy(() -> getTopic(invalidPartition.toString(), true).get(10, SECONDS))
                    .hasRootCauseInstanceOf(BrokerServiceException.NotAllowedException.class)
                    .hasRootCauseMessage("Illegal topic partition name " + invalidPartition
                            + " with max allowed 2 partitions");
            assertCachedPartitions(topic, 2);
            assertThat(getTopicReference(invalidPartition.toString())).isEmpty();
        }
    }

    @Test(dataProvider = "topicDomains", timeOut = 30_000)
    public void testMissingPartitionMetadataRemainsRejected(String domain) throws Exception {
        TopicName topic = newTopicName(domain);
        try (DelayedNotificationsStore writer = metadataWriter(topic)) {
            prepareMetadata(topic, writer, 0, 0);
            TopicName partition = topic.getPartition(0);

            assertThatThrownBy(() -> getTopic(partition.toString(), true).get(10, SECONDS))
                    .hasRootCauseInstanceOf(BrokerServiceException.NotAllowedException.class)
                    .hasRootCauseMessage("Partition metadata not found for the partitioned topic: " + partition);
            assertThat(getTopicReference(partition.toString())).isEmpty();
        }
    }

    @Test(dataProvider = "topicDomains", timeOut = 30_000)
    public void testPartitionedBaseNameRemainsRejectedWithoutRefresh(String domain) throws Exception {
        TopicName topic = newTopicName(domain);
        try (DelayedNotificationsStore writer = metadataWriter(topic)) {
            prepareMetadata(topic, writer, 1, 2);

            assertThatThrownBy(() -> getTopic(topic.toString(), true).get(10, SECONDS))
                    .hasRootCauseInstanceOf(BrokerServiceException.NotAllowedException.class)
                    .hasRootCauseMessage("Found partitioned metadata for non-partitioned topic: " + topic);
            assertCachedPartitions(topic, 1);
        }
    }

    private TopicName newTopicName(String domain) {
        TopicName name = TopicName.get(newTopicName());
        return TopicName.get(domain, name.getNamespaceObject(), name.getLocalName());
    }

    private DelayedNotificationsStore metadataWriter(TopicName topic) throws Exception {
        return new DelayedNotificationsStore(getConfig().getConfigurationMetadataStoreUrl(),
                "/admin/partitioned-topics/" + topic.getNamespace() + "/" + topic.getDomain().value()
                        + "/" + topic.getEncodedLocalName());
    }

    private void prepareMetadata(TopicName topic, DelayedNotificationsStore writer,
                                 int cachedPartitions, int storedPartitions) throws Exception {
        prepareMetadata(topic, writer, cachedPartitions, storedPartitions, null);
    }

    private void prepareMetadata(TopicName topic, DelayedNotificationsStore writer,
                                 int cachedPartitions, int storedPartitions, Map<String, String> properties)
            throws Exception {
        assertThat(getPulsar().getNamespaceService().getBrokerServiceUrlAsync(topic.getPartition(0),
                LookupOptions.builder().authoritative(true).build()).get(10, SECONDS)).isPresent();
        if (cachedPartitions > 0) {
            writer.writePartitions(cachedPartitions, properties);
        }
        assertCachedPartitions(topic, cachedPartitions);
        if (storedPartitions > 0) {
            writer.writePartitions(storedPartitions, properties);
        }
        assertCachedPartitions(topic, cachedPartitions);
    }

    private void assertCachedPartitions(TopicName topic, int expected) throws Exception {
        assertThat(getPulsar().getBrokerService().fetchPartitionedTopicMetadataAsync(topic)
                .get(5, SECONDS).partitions).isEqualTo(expected);
    }

    /** A real writer sharing the broker's data set, with only this topic's watch notifications delayed. */
    private static final class DelayedNotificationsStore extends LocalMemoryMetadataStore {
        private final String delayedPath;
        private final List<Notification> delayedNotifications = new ArrayList<>();

        private DelayedNotificationsStore(String url, String delayedPath) throws Exception {
            super(url, MetadataStoreConfig.builder().metadataStoreName("partition-metadata-writer").build());
            this.delayedPath = delayedPath;
        }

        private void writePartitions(int partitions, Map<String, String> properties) throws Exception {
            writeMetadata(new PartitionedTopicMetadata(partitions, properties));
        }

        private void writeMetadata(PartitionedTopicMetadata metadata) throws Exception {
            put(delayedPath, ObjectMapperFactory.getMapper().writer().writeValueAsBytes(metadata), Optional.empty())
                    .get(5, SECONDS);
        }

        @Override
        protected CompletableFuture<Void> receivedNotification(Notification notification) {
            if (notification.getPath().equals(delayedPath)) {
                delayedNotifications.add(notification);
                return CompletableFuture.completedFuture(null);
            }
            return super.receivedNotification(notification);
        }

        @Override
        public void close() throws Exception {
            try {
                FutureUtil.waitForAll(delayedNotifications.stream().map(super::receivedNotification).toList())
                        .get(5, SECONDS);
            } finally {
                super.close();
            }
        }
    }
}
