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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import jakarta.ws.rs.container.AsyncResponse;
import jakarta.ws.rs.core.Response.Status;
import java.util.concurrent.CompletableFuture;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.resources.PulsarResources;
import org.apache.pulsar.broker.resources.TopicResources;
import org.apache.pulsar.broker.web.RestException;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.policies.data.TopicOperation;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

@Test(groups = "broker-admin")
public class PersistentTopicsGetSubscriptionsTest {

    private static final TopicName TOPIC = TopicName.get("persistent://tenant/namespace/topic");

    private PulsarService pulsarService;
    private TopicResources topicResources;
    private AsyncResponse response;

    @BeforeMethod
    public void setup() {
        pulsarService = mock(PulsarService.class);
        PulsarResources pulsarResources = mock(PulsarResources.class);
        topicResources = mock(TopicResources.class);
        when(pulsarService.getPulsarResources()).thenReturn(pulsarResources);
        when(pulsarResources.getTopicResources()).thenReturn(topicResources);
        when(topicResources.persistentTopicExists(any())).thenReturn(CompletableFuture.completedFuture(true));
        response = mock(AsyncResponse.class);
    }

    @Test
    public void testGetSubscriptionsAnswersWithErrorWhenPartitionExistenceCheckFails() {
        when(topicResources.persistentTopicExists(TOPIC.getPartition(1)))
                .thenReturn(CompletableFuture.failedFuture(new MetadataStoreException("metadata store error")));

        new GetSubscriptionsTopics(TOPIC, pulsarService).getSubscriptions(response);

        assertAnsweredWithInternalServerError("metadata store error");
    }

    @Test
    public void testGetSubscriptionsAnswersWithErrorWhenAdminClientIsUnavailable() throws Exception {
        when(pulsarService.getAdminClient()).thenThrow(new PulsarServerException("admin client error"));

        new GetSubscriptionsTopics(TOPIC, pulsarService).getSubscriptions(response);

        assertAnsweredWithInternalServerError("admin client error");
    }

    private void assertAnsweredWithInternalServerError(String message) {
        // All futures are already completed, so the request must have been answered by now.
        ArgumentCaptor<Throwable> error = ArgumentCaptor.forClass(Throwable.class);
        verify(response).resume(error.capture());
        assertThat(error.getValue()).as("answer of the request")
                .isInstanceOfSatisfying(RestException.class, e -> {
                    assertThat(e.getResponse().getStatus()).as("status")
                            .isEqualTo(Status.INTERNAL_SERVER_ERROR.getStatusCode());
                    assertThat(e).as("message").hasMessageContaining(message);
                });
    }

    private static class GetSubscriptionsTopics extends PersistentTopicsBase {
        private final PulsarService pulsarService;

        private GetSubscriptionsTopics(TopicName topic, PulsarService pulsarService) {
            topicName = topic;
            namespaceName = topic.getNamespaceObject();
            this.pulsarService = pulsarService;
        }

        private void getSubscriptions(AsyncResponse response) {
            internalGetSubscriptions(response, true);
        }

        @Override
        protected PulsarService pulsar() {
            return pulsarService;
        }

        @Override
        public CompletableFuture<Void> validateTopicOperationAsync(TopicName topic, TopicOperation operation) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        protected CompletableFuture<Void> validateGlobalNamespaceOwnershipAsync(NamespaceName namespace) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        protected CompletableFuture<Void> validateTopicOwnershipAsync(TopicName topic, boolean authoritative) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        protected CompletableFuture<PartitionedTopicMetadata> getPartitionedTopicMetadataAsync(
                TopicName topic, boolean authoritative, boolean checkAllowAutoCreation) {
            return CompletableFuture.completedFuture(new PartitionedTopicMetadata(2));
        }
    }
}
