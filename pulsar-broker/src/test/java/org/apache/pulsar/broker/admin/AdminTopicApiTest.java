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
package org.apache.pulsar.broker.admin;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.ws.rs.container.AsyncResponse;
import jakarta.ws.rs.core.Response;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.pulsar.broker.admin.v2.PersistentTopics;
import org.apache.pulsar.broker.authorization.AuthorizationService;
import org.apache.pulsar.broker.resources.NamespaceResources;
import org.apache.pulsar.broker.resources.NamespaceResources.PartitionedTopicResources;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.broker.web.RestException;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.common.naming.TopicDomain;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.policies.data.AuthAction;
import org.apache.pulsar.common.policies.data.ErrorData;
import org.apache.pulsar.common.policies.data.PartitionedTopicStats;
import org.apache.pulsar.common.policies.data.TopicStats;
import org.apache.pulsar.common.policies.data.stats.NonPersistentTopicStatsImpl;
import org.apache.pulsar.common.policies.data.stats.TopicStatsImpl;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.MetadataStoreException.AlreadyClosedException;
import org.apache.pulsar.metadata.api.Notification;
import org.apache.pulsar.metadata.impl.LocalMemoryMetadataStore;
import org.awaitility.Awaitility;
import org.mockito.ArgumentCaptor;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@CustomLog
@Test(groups = "broker-admin")
public class AdminTopicApiTest extends SharedPulsarBaseTest {

    @Test
    public void testCreatePartitionedTopicReportsMetadataStoreFailure() {
        TopicName topicName = TopicName.get(newTopicName());
        NamespaceResources sharedNamespaceResources = getPulsar().getPulsarResources().getNamespaceResources();
        NamespaceResources namespaceResources = mock(NamespaceResources.class, delegatesTo(sharedNamespaceResources));
        PartitionedTopicResources partitionedTopicResources = mock(PartitionedTopicResources.class,
                delegatesTo(sharedNamespaceResources.getPartitionedTopicResources()));
        doReturn(partitionedTopicResources).when(namespaceResources).getPartitionedTopicResources();
        AlreadyClosedException alreadyClosedException = new AlreadyClosedException("Metadata store is getting closed");
        doReturn(CompletableFuture.failedFuture(alreadyClosedException)).when(partitionedTopicResources)
                .createPartitionedTopicAsync(eq(topicName), any());

        PersistentTopics persistentTopics = new PersistentTopics() {
            @Override
            protected NamespaceResources namespaceResources() {
                return namespaceResources;
            }

            @Override
            protected String domain() {
                return TopicDomain.persistent.value();
            }
        };
        persistentTopics.setPulsar(getPulsar());
        persistentTopics.setHttpRequest(mock(HttpServletRequest.class));
        AsyncResponse asyncResponse = mock(AsyncResponse.class);
        persistentTopics.createPartitionedTopic(asyncResponse, topicName.getTenant(), topicName.getNamespacePortion(),
                topicName.getEncodedLocalName(), 2, false);

        ArgumentCaptor<RestException> argumentCaptor = ArgumentCaptor.forClass(RestException.class);
        verify(asyncResponse, timeout(5000)).resume(argumentCaptor.capture());
        Response response = argumentCaptor.getValue().getResponse();
        assertThat(response.getStatus()).as("partitioned topic creation status")
                .isEqualTo(Response.Status.INTERNAL_SERVER_ERROR.getStatusCode());
        assertThat(((ErrorData) response.getEntity()).reason).as("partitioned topic creation error")
                .contains(alreadyClosedException.getMessage());
    }

    @Test
    public void testRejectedPartitionedTopicDeletionKeepsPermissions() throws Exception {
        String topic = newTopicName();
        admin.topics().createPartitionedTopic(topic, 2);
        admin.topics().grantPermission(topic, "test-role", Set.of(AuthAction.produce, AuthAction.consume));
        Map<String, Set<AuthAction>> permissions = admin.topics().getPermissions(topic);
        assertThat(permissions).containsKey("test-role");

        // Only partition 1 has a client, so the deletion without force is rejected.
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(TopicName.get(topic).getPartition(1).toString())
                .create();
        assertThatThrownBy(() -> admin.topics().deletePartitionedTopic(topic, false))
                .isInstanceOf(PulsarAdminException.PreconditionFailedException.class);
        assertThat(admin.topics().getPartitionedTopicMetadata(topic).partitions).isEqualTo(2);
        assertThat(admin.topics().getPermissions(topic)).isEqualTo(permissions);

        // The permissions are removed once the topic can be deleted.
        producer.close();
        admin.topics().deletePartitionedTopic(topic, false);
        assertThat(admin.namespaces().getPolicies(getNamespace()).auth_policies.getTopicAuthentication())
                .doesNotContainKey(topic);
    }

    @Test
    public void testRetryPartitionedTopicDeletionAfterFailedPermissionsRemoval() throws Exception {
        TopicName topicName = TopicName.get(newTopicName());
        String topic = topicName.toString();
        admin.topics().createPartitionedTopic(topic, 2);
        admin.topics().grantPermission(topic, "test-role", Set.of(AuthAction.produce));

        AuthorizationService authorizationService = mock(AuthorizationService.class,
                delegatesTo(getPulsar().getBrokerService().getAuthorizationService()));
        doReturn(CompletableFuture.failedFuture(new MetadataStoreException("Failed to remove permissions")))
                .when(authorizationService).removePermissionsAsync(topicName);
        PersistentTopics persistentTopics = new PersistentTopics() {
            @Override
            protected AuthorizationService getAuthorizationService() {
                return authorizationService;
            }

            @Override
            protected String domain() {
                return TopicDomain.persistent.value();
            }
        };
        persistentTopics.setPulsar(getPulsar());
        persistentTopics.setHttpRequest(mock(HttpServletRequest.class));
        AsyncResponse asyncResponse = mock(AsyncResponse.class);
        persistentTopics.deletePartitionedTopic(asyncResponse, topicName.getTenant(),
                topicName.getNamespacePortion(), topicName.getEncodedLocalName(), false, true);

        ArgumentCaptor<RestException> argumentCaptor = ArgumentCaptor.forClass(RestException.class);
        verify(asyncResponse, timeout(5000)).resume(argumentCaptor.capture());
        assertThat(argumentCaptor.getValue().getResponse().getStatus())
                .isEqualTo(Response.Status.INTERNAL_SERVER_ERROR.getStatusCode());
        // The topic isn't left marked as deleted, and the deletion can be repeated.
        assertThat(getPulsar().getPulsarResources().getNamespaceResources().getPartitionedTopicResources()
                .isPartitionedTopicBeingDeletedAsync(topicName).get()).isFalse();
        assertThat(admin.topics().getPermissions(topic)).containsKey("test-role");

        admin.topics().deletePartitionedTopic(topic, false);
        assertThat(admin.topics().getPartitionedTopicList(getNamespace())).doesNotContain(topic);
        assertThat(admin.namespaces().getPolicies(getNamespace()).auth_policies.getTopicAuthentication())
                .doesNotContainKey(topic);
    }

    @Test
    public void testDeleteNonExistTopic() throws Exception {
        // Case 1: call delete for a partitioned topic.
        final String topic1 = newTopicName();
        admin.topics().createPartitionedTopic(topic1, 2);
        admin.schemas().createSchemaAsync(topic1, Schema.STRING.getSchemaInfo());
        Awaitility.await().untilAsserted(() -> {
            assertEquals(admin.schemas().getAllSchemas(topic1).size(), 1);
        });
        try {
            admin.topics().delete(topic1);
            fail("expected a 409 error");
        } catch (Exception ex) {
            assertTrue(ex.getMessage().contains("please call delete-partitioned-topic"));
        }
        Awaitility.await().pollDelay(Duration.ofSeconds(2)).untilAsserted(() -> {
            assertEquals(admin.schemas().getAllSchemas(topic1).size(), 1);
        });
        // cleanup.
        admin.topics().deletePartitionedTopic(topic1, false);

        // Case 2: call delete-partitioned-topic for a non-partitioned topic.
        final String topic2 = newTopicName();
        admin.topics().createNonPartitionedTopic(topic2);
        admin.schemas().createSchemaAsync(topic2, Schema.STRING.getSchemaInfo());
        Awaitility.await().untilAsserted(() -> {
            assertEquals(admin.schemas().getAllSchemas(topic2).size(), 1);
        });
        try {
            admin.topics().deletePartitionedTopic(topic2);
            fail("expected a 409 error");
        } catch (Exception ex) {
            assertTrue(ex.getMessage().contains("Instead of calling delete-partitioned-topic please call delete"));
        }
        Awaitility.await().pollDelay(Duration.ofSeconds(2)).untilAsserted(() -> {
            assertEquals(admin.schemas().getAllSchemas(topic2).size(), 1);
        });
        // cleanup.
        admin.topics().delete(topic2, false);

        // Case 3: delete topic does not exist.
        final String topic3 = newTopicName();
        try {
            admin.topics().delete(topic3);
            fail("expected a 404 error");
        } catch (Exception ex) {
            assertTrue(ex.getMessage().contains("not found"));
        }
        try {
            admin.topics().deletePartitionedTopic(topic3);
            fail("expected a 404 error");
        } catch (Exception ex) {
            assertTrue(ex.getMessage().contains("not found"));
        }
    }

    @Test
    public void testPeekMessages() throws Exception {
        @Cleanup
        PulsarClient newPulsarClient = PulsarClient.builder()
            .serviceUrl(getBrokerServiceUrl())
            .build();

        final String topic = newTopicName();

        @Cleanup
        Consumer<byte[]> consumer = newPulsarClient.newConsumer()
            .topic(topic)
            .subscriptionName("my-sub")
            .subscribe();

        final int numMessages = 5;

        @Cleanup
        Producer<byte[]> producer = newPulsarClient.newProducer()
                .topic(topic)
                .enableBatching(true)
                .batchingMaxPublishDelay(3, TimeUnit.SECONDS)
                .batchingMaxMessages(5)
                .create();

        for (int i = 0; i < numMessages; i++) {
            producer.newMessage()
                .value(("value-" + i).getBytes(UTF_8))
                .sendAsync();
        }
        producer.flush();

        for (int i = 0; i < numMessages; i++) {
            Message<byte[]> msg = consumer.receive();
            log.info().attr("message", new String(msg.getValue(), UTF_8)).log("Received message");
        }
        List<Message<byte[]>> messages = admin.topics().peekMessages(topic, "my-sub", 5);
        Assert.assertEquals(new String(messages.get(0).getValue(), UTF_8), "value-0");
        Assert.assertEquals(new String(messages.get(1).getValue(), UTF_8), "value-1");
        Assert.assertEquals(new String(messages.get(2).getValue(), UTF_8), "value-2");
        Assert.assertEquals(new String(messages.get(3).getValue(), UTF_8), "value-3");
        Assert.assertEquals(new String(messages.get(4).getValue(), UTF_8), "value-4");
    }

    @DataProvider
    public Object[] getStatsDataProvider() {
        return new Object[]{
                TopicDomain.persistent.value(),
                TopicDomain.non_persistent.value(),
        };
    }

    @Test(dataProvider = "getStatsDataProvider")
    public void testGetStats(String domain) throws Exception {
        String topic = domain + "://" + getNamespace() + "/" + UUID.randomUUID();
        admin.topics().createNonPartitionedTopic(topic);

        @Cleanup
        PulsarClient newPulsarClient = PulsarClient.builder()
                .serviceUrl(getBrokerServiceUrl())
                .build();

        final String subscriptionName = "my-sub";
        @Cleanup
        Consumer<byte[]> consumer = newPulsarClient.newConsumer()
                .topic(topic)
                .subscriptionName(subscriptionName)
                .subscribe();

        TopicStats stats = admin.topics().getStats(topic);
        assertNotNull(stats);
        if (topic.startsWith(TopicDomain.non_persistent.value())) {
            assertTrue(stats instanceof NonPersistentTopicStatsImpl);
        } else {
            assertTrue(stats instanceof TopicStatsImpl);
        }
        assertTrue(stats.getSubscriptions().containsKey(subscriptionName));
    }

    @Test
    public void testGetInternalInfoForNonPartitionedTopic() throws Exception {
        String existingTopic = newTopicName();
        admin.topics().createNonPartitionedTopic(existingTopic);
        assertThat(admin.topics().getInternalInfo(existingTopic)).isNotBlank();

        String missingTopic = newTopicName();
        assertThatThrownBy(() -> admin.topics().getInternalInfo(missingTopic))
                .isInstanceOf(PulsarAdminException.NotFoundException.class)
                .hasMessageContaining("Topic " + missingTopic + " not found");
    }

    @Test
    public void testGetInternalInfoForPartitionedTopicWithMissingPartition() throws Exception {
        String topic = newTopicName();
        String missingPartition = TopicName.get(topic).getPartition(1).toString();
        admin.topics().createPartitionedTopic(topic, 2);
        for (int i = 0; i < 2; i++) {
            try (Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                    .topic(TopicName.get(topic).getPartition(i).toString()).enableBatching(false).create()) {
                producer.send("message");
            }
        }
        admin.topics().delete(missingPartition, true);

        assertThatThrownBy(() -> admin.topics().getInternalInfo(topic))
                .isInstanceOf(PulsarAdminException.NotFoundException.class)
                .hasMessageContaining("Topic " + missingPartition + " not found");
    }

    @Test
    public void testGetPartitionedInternalStatsWhenAllPartitionsAreMissing() throws Exception {
        String topic = newTopicName();
        getPulsar().getPulsarResources().getNamespaceResources().getPartitionedTopicResources()
                .createPartitionedTopicAsync(TopicName.get(topic), new PartitionedTopicMetadata(2))
                .get(5, TimeUnit.SECONDS);

        assertThatThrownBy(() -> admin.topics().getPartitionedInternalStats(topic))
                .as("internal stats of a partitioned topic without any partition must fail with HTTP 404")
                .isInstanceOf(PulsarAdminException.NotFoundException.class)
                .hasMessage("Internal topics have not been generated yet");
    }

    @Test
    public void testGetPartitionedStatsWhenAllPartitionsAreMissing() throws Exception {
        String topic = newTopicName();
        getPulsar().getPulsarResources().getNamespaceResources().getPartitionedTopicResources()
                .createPartitionedTopicAsync(TopicName.get(topic), new PartitionedTopicMetadata(2))
                .get(5, TimeUnit.SECONDS);

        PartitionedTopicStats stats = admin.topics().getPartitionedStats(topic, false);
        assertThat(stats.getMetadata().partitions).as("partitions in the metadata").isEqualTo(2);
        assertThat(stats.getPartitions()).as("partitions without perPartition").isEmpty();

        assertThat(admin.topics().getPartitionedStats(topic, true).getPartitions())
                .as("placeholder for the partitions that have not been created yet").containsOnlyKeys(topic);
    }

    @Test
    public void testGetLastMessageIdForDeletedPartition() throws Exception {
        String topic = newTopicName();
        String partition = TopicName.get(topic).getPartition(0).toString();
        admin.topics().createPartitionedTopic(topic, 1);

        try (Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(partition).enableBatching(false).create()) {
            MessageIdImpl lastMessageId = (MessageIdImpl) producer.send("message");
            assertThat(admin.topics().getLastMessageId(partition)).isEqualTo(
                    new MessageIdImpl(lastMessageId.getLedgerId(), lastMessageId.getEntryId(), 0));
        }

        admin.topics().delete(partition);
        assertThat(admin.topics().getPartitionedTopicMetadata(topic).partitions).isEqualTo(1);
        assertThat(admin.topics().getList(getNamespace())).doesNotContain(partition);

        assertThatThrownBy(() -> admin.topics().getLastMessageId(partition))
                .isInstanceOf(PulsarAdminException.NotFoundException.class)
                .hasMessageContaining("Topic " + partition + " not found");
    }

    @Test
    public void testGetMessagesId() throws PulsarClientException, ExecutionException, InterruptedException {
        String topic = newTopicName();

        int numMessages = 10;
        int batchingMaxMessages = numMessages / 2;

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topic)
                .enableBatching(true)
                .batchingMaxMessages(batchingMaxMessages)
                .batchingMaxPublishDelay(60, TimeUnit.SECONDS)
                .create();

        List<CompletableFuture<MessageId>> futures = new ArrayList<>();
        for (int i = 0; i < numMessages; i++) {
            futures.add(producer.sendAsync(("msg-" + i).getBytes(UTF_8)));
        }
        FutureUtil.waitForAll(futures).get();

        Map<MessageIdImpl, Integer> messageIdMap = new HashMap<>();
        futures.forEach(n -> {
            try {
                MessageId messageId = n.get();
                if (messageId instanceof MessageIdImpl impl) {
                    MessageIdImpl key = new MessageIdImpl(impl.getLedgerId(), impl.getEntryId(), -1);
                    Integer i = messageIdMap.computeIfAbsent(key, __ -> 0);
                    messageIdMap.put(key, i + 1);
                }
            } catch (InterruptedException | ExecutionException e) {
                throw new RuntimeException(e);
            }
        });

        messageIdMap.forEach((key, value) -> {
            assertEquals(value, batchingMaxMessages);
            try {
                List<Message<byte[]>> messages = admin.topics().getMessagesById(topic,
                        key.getLedgerId(), key.getEntryId());
                assertNotNull(messages);
                assertEquals(messages.size(), batchingMaxMessages);
            } catch (PulsarAdminException e) {
                throw new RuntimeException(e);
            }
        });

        // The message id doesn't exist.
        assertThrows(PulsarAdminException.NotFoundException.class, () -> admin.topics()
                .getMessagesById(topic, 1024, 2048));
    }

    /**
     * Regression test for issue 27892: updating properties on a partitioned topic marked as deleted
     * must return HTTP 409 Conflict without clearing the {@code deleted} marker or mutating properties.
     */
    @Test
    public void testUpdatePropertiesRejectedWhenPartitionedTopicMarkedDeleted() throws Exception {
        String topic = newTopicName();
        TopicName topicName = TopicName.get(topic);
        PartitionedTopicResources partitionedTopicResources =
                getPulsar().getPulsarResources().getNamespaceResources().getPartitionedTopicResources();

        admin.topics().createPartitionedTopic(topic, 2, Map.of("k1", "v1"));
        partitionedTopicResources.markPartitionedTopicDeletedAsync(topicName).get(5, TimeUnit.SECONDS);

        assertThatThrownBy(() -> admin.topics().updateProperties(topic, Map.of("k2", "v2")))
                .as("updateProperties on a partitioned topic marked as deleted must fail with HTTP 409")
                .isInstanceOf(PulsarAdminException.ConflictException.class);

        PartitionedTopicMetadata metadata = partitionedTopicResources
                .getPartitionedTopicMetadataAsync(topicName, true).get(5, TimeUnit.SECONDS).orElseThrow();
        assertThat(metadata.deleted)
                .as("deleted marker must remain set after rejected updateProperties")
                .isTrue();
        assertThat(metadata.properties)
                .as("properties must not be modified after rejected updateProperties")
                .containsExactlyInAnyOrderEntriesOf(Map.of("k1", "v1"));

        // After the deletion marker is cleared (e.g. failed delete rollback), updates succeed again.
        partitionedTopicResources.unmarkPartitionedTopicDeletedAsync(topicName).get(5, TimeUnit.SECONDS);
        admin.topics().updateProperties(topic, Map.of("k2", "v2"));
        PartitionedTopicMetadata updated = partitionedTopicResources
                .getPartitionedTopicMetadataAsync(topicName, true).get(5, TimeUnit.SECONDS).orElseThrow();
        assertThat(updated.deleted).as("deleted marker remains false after normal update").isFalse();
        assertThat(updated.properties)
                .as("properties contain both original and newly added entries")
                .containsExactlyInAnyOrderEntriesOf(Map.of("k1", "v1", "k2", "v2"));

        admin.topics().deletePartitionedTopic(topic, true);
    }

    /**
     * Regression test for issue 27892: removing properties on a partitioned topic marked as deleted
     * must return HTTP 409 Conflict without clearing the {@code deleted} marker or removing keys.
     */
    @Test
    public void testRemovePropertiesRejectedWhenPartitionedTopicMarkedDeleted() throws Exception {
        String topic = newTopicName();
        TopicName topicName = TopicName.get(topic);
        PartitionedTopicResources partitionedTopicResources =
                getPulsar().getPulsarResources().getNamespaceResources().getPartitionedTopicResources();

        admin.topics().createPartitionedTopic(topic, 2, Map.of("k1", "v1", "k2", "v2"));
        partitionedTopicResources.markPartitionedTopicDeletedAsync(topicName).get(5, TimeUnit.SECONDS);

        assertThatThrownBy(() -> admin.topics().removeProperties(topic, "k1"))
                .as("removeProperties on a partitioned topic marked as deleted must fail with HTTP 409")
                .isInstanceOf(PulsarAdminException.ConflictException.class);

        PartitionedTopicMetadata metadata = partitionedTopicResources
                .getPartitionedTopicMetadataAsync(topicName, true).get(5, TimeUnit.SECONDS).orElseThrow();
        assertThat(metadata.deleted)
                .as("deleted marker must remain set after rejected removeProperties")
                .isTrue();
        assertThat(metadata.properties)
                .as("properties must remain intact after rejected removeProperties")
                .containsExactlyInAnyOrderEntriesOf(Map.of("k1", "v1", "k2", "v2"));

        partitionedTopicResources.unmarkPartitionedTopicDeletedAsync(topicName).get(5, TimeUnit.SECONDS);
        admin.topics().removeProperties(topic, "k1");
        PartitionedTopicMetadata updated = partitionedTopicResources
                .getPartitionedTopicMetadataAsync(topicName, true).get(5, TimeUnit.SECONDS).orElseThrow();
        assertThat(updated.deleted).as("deleted marker remains false after normal remove").isFalse();
        assertThat(updated.properties)
                .as("removed property is absent while remaining property is preserved")
                .containsExactlyInAnyOrderEntriesOf(Map.of("k2", "v2"));

        admin.topics().deletePartitionedTopic(topic, true);
    }

    /**
     * Regression test for issue 27892: createMissedPartitions on a partitioned topic marked as deleted
     * must return HTTP 409 Conflict without recreating missing partitions or clearing the {@code deleted} marker.
     */
    @Test
    public void testCreateMissedPartitionsRejectedWhenPartitionedTopicMarkedDeleted() throws Exception {
        String topic = newTopicName();
        TopicName topicName = TopicName.get(topic);
        TopicName missingPartition = topicName.getPartition(1);
        PartitionedTopicResources partitionedTopicResources =
                getPulsar().getPulsarResources().getNamespaceResources().getPartitionedTopicResources();

        admin.topics().createPartitionedTopic(topic, 2);
        admin.topics().delete(missingPartition.toString());
        assertThat(getPulsar().getPulsarResources().getTopicResources()
                .persistentTopicExists(missingPartition).get(5, TimeUnit.SECONDS))
                .as("partition 1 should be missing before calling createMissedPartitions")
                .isFalse();

        partitionedTopicResources.markPartitionedTopicDeletedAsync(topicName).get(5, TimeUnit.SECONDS);

        assertThatThrownBy(() -> admin.topics().createMissedPartitions(topic))
                .as("createMissedPartitions on a partitioned topic marked as deleted must fail with HTTP 409")
                .isInstanceOf(PulsarAdminException.ConflictException.class);

        assertThat(getPulsar().getPulsarResources().getTopicResources()
                .persistentTopicExists(missingPartition).get(5, TimeUnit.SECONDS))
                .as("missing partition must not be recreated while topic is marked as deleted")
                .isFalse();
        assertThat(admin.topics().getList(getNamespace()))
                .as("namespace topic list must not contain the deleted partition")
                .doesNotContain(missingPartition.toString());
        PartitionedTopicMetadata metadata = partitionedTopicResources
                .getPartitionedTopicMetadataAsync(topicName, true).get(5, TimeUnit.SECONDS).orElseThrow();
        assertThat(metadata.deleted)
                .as("deleted marker must remain set after rejected createMissedPartitions")
                .isTrue();

        partitionedTopicResources.unmarkPartitionedTopicDeletedAsync(topicName).get(5, TimeUnit.SECONDS);
        admin.topics().createMissedPartitions(topic);
        assertThat(getPulsar().getPulsarResources().getTopicResources()
                .persistentTopicExists(missingPartition).get(5, TimeUnit.SECONDS))
                .as("missing partition should be recreated after unmarking deleted")
                .isTrue();
        PartitionedTopicMetadata updated = partitionedTopicResources
                .getPartitionedTopicMetadataAsync(topicName, true).get(5, TimeUnit.SECONDS).orElseThrow();
        assertThat(updated.deleted)
                .as("deleted marker remains false after normal createMissedPartitions")
                .isFalse();

        admin.topics().deletePartitionedTopic(topic, true);
    }

    @DataProvider
    public Object[][] markedDeletedAdminOperations() {
        return new Object[][] {
                { "updateProperties" },
                { "removeProperties" },
                { "createMissedPartitions" }
        };
    }

    /**
     * Regression test for issue 27892: when the local broker's metadata cache lags behind the metadata store
     * in either direction (stale {@code deleted=false} after a delete starts, or stale {@code deleted=true}
     * after a failed delete rolls back), updateProperties, removeProperties, and createMissedPartitions must
     * observe the store's current state rather than the stale cache entry.
     */
    @Test(dataProvider = "markedDeletedAdminOperations")
    public void testMarkedDeletedRejectedWithStaleMetadataCache(String operation) throws Exception {
        String topic = newTopicName();
        TopicName topicName = TopicName.get(topic);
        TopicName missingPartition = topicName.getPartition(1);
        PartitionedTopicResources partitionedTopicResources =
                getPulsar().getPulsarResources().getNamespaceResources().getPartitionedTopicResources();

        admin.topics().createPartitionedTopic(topic, 2, Map.of("k1", "v1"));
        admin.topics().delete(missingPartition.toString());
        assertThat(getPulsar().getBrokerService().fetchPartitionedTopicMetadataAsync(topicName)
                .get(5, TimeUnit.SECONDS).deleted)
                .as("broker cache initially holds deleted=false")
                .isFalse();

        String metadataPath = "/admin/partitioned-topics/" + topicName.getNamespace() + "/"
                + topicName.getDomain().value() + "/" + topicName.getEncodedLocalName();
        try (DelayedMetadataNotificationStore writer = new DelayedMetadataNotificationStore(
                getConfig().getConfigurationMetadataStoreUrl(), metadataPath)) {
            PartitionedTopicMetadata markedDeleted = new PartitionedTopicMetadata(2, Map.of("k1", "v1"));
            markedDeleted.deleted = true;
            writer.writeMetadata(markedDeleted);

            assertThat(getPulsar().getBrokerService().fetchPartitionedTopicMetadataAsync(topicName)
                    .get(5, TimeUnit.SECONDS).deleted)
                    .as("broker cache must still hold stale deleted=false before the admin call")
                    .isFalse();

            assertThatThrownBy(() -> invokeMarkedDeletedAdminOperation(operation, topic))
                    .as(operation + " must fail with HTTP 409 even with stale deleted=false cache")
                    .isInstanceOf(PulsarAdminException.ConflictException.class);

            PartitionedTopicMetadata stored = partitionedTopicResources
                    .getPartitionedTopicMetadataAsync(topicName, true).get(5, TimeUnit.SECONDS).orElseThrow();
            assertThat(stored.deleted)
                    .as("deleted marker must remain true in metadata store after " + operation)
                    .isTrue();
            assertThat(stored.properties)
                    .as("properties must remain unchanged in metadata store after " + operation)
                    .containsExactlyInAnyOrderEntriesOf(Map.of("k1", "v1"));
            assertThat(getPulsar().getPulsarResources().getTopicResources()
                    .persistentTopicExists(missingPartition).get(5, TimeUnit.SECONDS))
                    .as("missing partition must not be recreated after " + operation)
                    .isFalse();

            // Reverse stale-cache case: broker cache now holds deleted=true while the store rolls back to false.
            writer.writeMetadata(new PartitionedTopicMetadata(2, Map.of("k1", "v1")));
            assertThat(getPulsar().getBrokerService().fetchPartitionedTopicMetadataAsync(topicName)
                    .get(5, TimeUnit.SECONDS).deleted)
                    .as("broker cache must still hold stale deleted=true before rollback retry")
                    .isTrue();

            invokeMarkedDeletedAdminOperation(operation, topic);
        }

        PartitionedTopicMetadata afterRollback = partitionedTopicResources
                .getPartitionedTopicMetadataAsync(topicName, true).get(5, TimeUnit.SECONDS).orElseThrow();
        assertThat(afterRollback.deleted)
                .as("deleted marker remains false after rollback and " + operation)
                .isFalse();
        switch (operation) {
            case "updateProperties" -> assertThat(afterRollback.properties)
                    .as("updateProperties applies new entry after rollback")
                    .containsExactlyInAnyOrderEntriesOf(Map.of("k1", "v1", "k2", "v2"));
            case "removeProperties" -> assertThat(afterRollback.properties)
                    .as("removeProperties removes key after rollback")
                    .isEmpty();
            case "createMissedPartitions" -> assertThat(getPulsar().getPulsarResources().getTopicResources()
                    .persistentTopicExists(missingPartition).get(5, TimeUnit.SECONDS))
                    .as("createMissedPartitions recreates missing partition after rollback")
                    .isTrue();
            default -> throw new IllegalArgumentException("Unexpected operation: " + operation);
        }

        admin.topics().deletePartitionedTopic(topic, true);
    }

    private void invokeMarkedDeletedAdminOperation(String operation, String topic) throws PulsarAdminException {
        switch (operation) {
            case "updateProperties" -> admin.topics().updateProperties(topic, Map.of("k2", "v2"));
            case "removeProperties" -> admin.topics().removeProperties(topic, "k1");
            case "createMissedPartitions" -> admin.topics().createMissedPartitions(topic);
            default -> throw new IllegalArgumentException("Unexpected operation: " + operation);
        }
    }

    private static final class DelayedMetadataNotificationStore extends LocalMemoryMetadataStore {
        private final String delayedPath;
        private final List<Notification> delayedNotifications = new CopyOnWriteArrayList<>();

        private DelayedMetadataNotificationStore(String url, String delayedPath) throws Exception {
            super(url, MetadataStoreConfig.builder()
                    .metadataStoreName("partition-metadata-deletion-writer").build());
            this.delayedPath = delayedPath;
        }

        private void writeMetadata(PartitionedTopicMetadata metadata) throws Exception {
            put(delayedPath, ObjectMapperFactory.getMapper().writer().writeValueAsBytes(metadata), Optional.empty())
                    .get(5, TimeUnit.SECONDS);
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
                        .get(5, TimeUnit.SECONDS);
            } finally {
                super.close();
            }
        }
    }
}
