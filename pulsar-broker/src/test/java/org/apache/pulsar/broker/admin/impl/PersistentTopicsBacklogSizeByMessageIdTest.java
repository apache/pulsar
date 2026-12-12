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
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import jakarta.ws.rs.container.AsyncResponse;
import jakarta.ws.rs.core.Response;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.web.RestException;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.policies.data.TopicOperation;
import org.testng.annotations.Test;

@Test(groups = "broker-admin")
public class PersistentTopicsBacklogSizeByMessageIdTest {

    @Test
    public void testPartitionedTopicStopsChainAfterMethodNotAllowedResponse() {
        BacklogSizeTopics topics = new BacklogSizeTopics();
        List<Object> resumed = new ArrayList<>();
        AsyncResponse asyncResponse = mock(AsyncResponse.class);
        doAnswer(invocation -> {
            resumed.add(invocation.getArgument(0));
            return null;
        }).when(asyncResponse).resume(any());

        // The topic name is not a partition, but its partitioned-topic metadata reports
        // partitions > 0, so the request must be answered with 405.
        topics.internalGetBacklogSizeByMessageId(asyncResponse, new MessageIdImpl(0, 0, -1), false);

        assertThat(resumed).isNotEmpty();
        assertThat(resumed.get(0)).isInstanceOf(RestException.class);
        RestException first = (RestException) resumed.get(0);
        assertThat(first.getResponse().getStatus()).isEqualTo(Response.Status.METHOD_NOT_ALLOWED.getStatusCode());
        assertThat(first.getMessage()).contains("calculate backlog size is not allowed for partitioned-topic");

        // The chain must stop after the 405 has been sent: no ownership or topic lookups
        // may run on the partitioned topic name, and the already answered response must
        // not be resumed again with a later failure.
        assertThat(topics.chainSteps).doesNotContain("validateGlobalNamespaceOwnership",
                "validateTopicOwnership");
        verify(topics.brokerService, never()).getTopicIfExists(anyString());
        assertThat(resumed).hasSize(1);
    }

    private static class BacklogSizeTopics extends PersistentTopicsBase {
        private final TopicName backlogTopicName = TopicName.get("persistent://prop/ns1/topic1");
        private final PulsarService pulsarService = mock(PulsarService.class);
        private final BrokerService brokerService = mock(BrokerService.class);
        private final List<String> chainSteps = new ArrayList<>();

        private BacklogSizeTopics() {
            topicName = backlogTopicName;
            namespaceName = topicName.getNamespaceObject();
            when(pulsarService.getBrokerService()).thenReturn(brokerService);
            // A partitioned topic name itself is not a loaded topic: getTopicIfExists
            // finds nothing for it, so the lookup fails with a 404.
            when(brokerService.getTopicIfExists(anyString()))
                    .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
        }

        @Override
        protected PulsarService pulsar() {
            return pulsarService;
        }

        @Override
        public CompletableFuture<Void> validateTopicOperationAsync(TopicName topicName, TopicOperation operation) {
            chainSteps.add("validateTopicOperation");
            return CompletableFuture.completedFuture(null);
        }

        @Override
        protected CompletableFuture<PartitionedTopicMetadata> getPartitionedTopicMetadataAsync(
                TopicName topicName, boolean authoritative, boolean checkAllowAutoCreation) {
            chainSteps.add("getPartitionedTopicMetadata");
            return CompletableFuture.completedFuture(new PartitionedTopicMetadata(4));
        }

        @Override
        protected CompletableFuture<Void> validateGlobalNamespaceOwnershipAsync(NamespaceName namespace) {
            chainSteps.add("validateGlobalNamespaceOwnership");
            return CompletableFuture.completedFuture(null);
        }

        @Override
        protected CompletableFuture<Void> validateTopicOwnershipAsync(TopicName topicName, boolean authoritative) {
            chainSteps.add("validateTopicOwnership");
            return CompletableFuture.completedFuture(null);
        }
    }
}