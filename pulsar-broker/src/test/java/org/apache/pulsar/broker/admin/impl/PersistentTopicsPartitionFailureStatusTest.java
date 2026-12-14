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
package org.apache.pulsar.broker.admin.impl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.ws.rs.container.AsyncResponse;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeoutException;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.resources.TopicResources;
import org.apache.pulsar.broker.web.RestException;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.admin.Topics;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.policies.data.ErrorData;
import org.apache.pulsar.common.policies.data.TopicOperation;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.Test;

@Test(groups = "broker-admin")
public class PersistentTopicsPartitionFailureStatusTest {

    /**
     * A partitioned admin request fans out to every partition through the internal admin client. When the call for
     * one partition fails with a client error, the request must answer with that partition's status instead of 500.
     */
    @Test
    public void testGetSubscriptionsKeepsPartitionStatus() throws Exception {
        PartitionedTopics topics = new PartitionedTopics(2);
        topics.requestSubscriptions();

        topics.subscriptions.get(1).complete(Collections.emptyList());
        topics.subscriptions.get(0).completeExceptionally(new PulsarAdminException.ConflictException(
                new IllegalStateException("partition is fenced"), "conflict", 409));

        RestException error = resumedError(topics.response);
        assertThat(error.getResponse().getStatus()).isEqualTo(409);
    }

    @Test
    public void testGetSubscriptionsKeepsTimeoutMessageOfPartition() throws Exception {
        PartitionedTopics topics = new PartitionedTopics(2);
        topics.requestSubscriptions();

        // a call that fails before an HTTP response arrives has no httpError
        PulsarAdminException timeout =
                new PulsarAdminException(new TimeoutException("partition request timed out"));
        topics.subscriptions.get(1).complete(Collections.emptyList());
        topics.subscriptions.get(0).completeExceptionally(timeout);

        RestException error = resumedError(topics.response);
        assertThat(error.getResponse().getStatus()).isEqualTo(500);
        assertThat(error.getResponse().getEntity()).isInstanceOfSatisfying(ErrorData.class,
                data -> assertThat(data.reason).contains("partition request timed out"));
    }

    @Test
    public void testGetSubscriptionsAnswersNotFoundWhenPartitionIsMissing() throws Exception {
        PartitionedTopics topics = new PartitionedTopics(2);
        topics.requestSubscriptions();

        topics.subscriptions.get(1).complete(Collections.emptyList());
        topics.subscriptions.get(0).completeExceptionally(new PulsarAdminException.NotFoundException(
                new IllegalStateException("topic not found"), "not found", 404));

        RestException error = resumedError(topics.response);
        assertThat(error.getResponse().getStatus()).isEqualTo(404);
        assertThat(error.getResponse().getEntity()).isInstanceOfSatisfying(ErrorData.class,
                data -> assertThat(data.reason).isEqualTo("Internal topics have not been generated yet"));
    }

    @Test
    public void testTriggerCompactionKeepsPartitionStatus() throws Exception {
        PartitionedTopics topics = new PartitionedTopics(2);
        topics.requestCompaction();

        topics.compactions.get(1).complete(null);
        topics.compactions.get(0).completeExceptionally(new PulsarAdminException.ConflictException(
                new IllegalStateException("compaction already running"), "conflict", 409));

        RestException error = resumedError(topics.response);
        assertThat(error.getResponse().getStatus()).isEqualTo(409);
    }

    @Test
    public void testDeleteSubscriptionKeepsPartitionStatus() throws Exception {
        PartitionedTopics topics = new PartitionedTopics(2);
        topics.requestDeleteSubscription();

        topics.deletes.get(1).complete(null);
        topics.deletes.get(0).completeExceptionally(new PulsarAdminException.ConflictException(
                new IllegalStateException("partition is fenced"), "conflict", 409));

        RestException error = resumedError(topics.response);
        assertThat(error.getResponse().getStatus()).isEqualTo(409);
    }

    private static RestException resumedError(AsyncResponse response) {
        ArgumentCaptor<RestException> result = ArgumentCaptor.forClass(RestException.class);
        verify(response).resume(result.capture());
        verifyNoMoreInteractions(response);
        return result.getValue();
    }

    private static class PartitionedTopics extends PersistentTopicsBase {
        private final TopicName topic = TopicName.get("persistent://tenant/namespace/topic");
        private final PulsarService pulsarService = mock(PulsarService.class);
        private final TopicResources topicResources = mock(TopicResources.class);
        private final Topics adminTopics = mock(Topics.class);
        private final AsyncResponse response = mock(AsyncResponse.class);
        private final List<CompletableFuture<List<String>>> subscriptions = new ArrayList<>();
        private final List<CompletableFuture<Void>> compactions = new ArrayList<>();
        private final List<CompletableFuture<Void>> deletes = new ArrayList<>();
        private final PartitionedTopicMetadata metadata;

        private PartitionedTopics(int partitions) throws Exception {
            topicName = topic;
            namespaceName = topic.getNamespaceObject();
            httpRequest = mock(HttpServletRequest.class);
            metadata = new PartitionedTopicMetadata(partitions);
            PulsarAdmin admin = mock(PulsarAdmin.class);
            when(pulsarService.getAdminClient()).thenReturn(admin);
            when(admin.topics()).thenReturn(adminTopics);
            when(topicResources.persistentTopicExists(any())).thenReturn(CompletableFuture.completedFuture(true));
            for (int i = 0; i < partitions; i++) {
                String partition = topic.getPartition(i).toString();
                CompletableFuture<List<String>> subs = new CompletableFuture<>();
                subscriptions.add(subs);
                when(adminTopics.getSubscriptionsAsync(eq(partition))).thenReturn(subs);
                CompletableFuture<Void> compaction = new CompletableFuture<>();
                compactions.add(compaction);
                when(adminTopics.triggerCompactionAsync(eq(partition))).thenReturn(compaction);
                CompletableFuture<Void> delete = new CompletableFuture<>();
                deletes.add(delete);
                when(adminTopics.deleteSubscriptionAsync(eq(partition), eq("sub"), eq(false))).thenReturn(delete);
            }
        }

        private void requestSubscriptions() {
            internalGetSubscriptions(response, true);
        }

        private void requestCompaction() {
            internalTriggerCompaction(response, true);
        }

        /**
         * Answers the failure the way the REST endpoint (v2 PersistentTopics#deleteSubscription) does.
         */
        private void requestDeleteSubscription() {
            internalDeleteSubscriptionAsync("sub", true, false).exceptionally(ex -> {
                resumeAsyncResponseExceptionally(response, ex);
                return null;
            });
        }

        @Override
        protected PulsarService pulsar() {
            return pulsarService;
        }

        @Override
        protected TopicResources topicResources() {
            return topicResources;
        }

        @Override
        public CompletableFuture<Void> validateTopicOperationAsync(TopicName topic, TopicOperation operation) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<Void> validateTopicOperationAsync(TopicName topic, TopicOperation operation,
                                                                   String subscription) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        protected CompletableFuture<Void> validateGlobalNamespaceOwnershipAsync(NamespaceName namespace) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        protected CompletableFuture<Void> validateTopicOwnershipAsync(TopicName topicName, boolean authoritative) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        protected CompletableFuture<PartitionedTopicMetadata> getPartitionedTopicMetadataAsync(
                TopicName topic, boolean authoritative, boolean checkAllowAutoCreation) {
            return CompletableFuture.completedFuture(metadata);
        }
    }
}
