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
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;
import java.util.concurrent.CompletableFuture;
import javax.ws.rs.container.AsyncResponse;
import org.apache.logging.log4j.Level;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.resources.NamespaceResources;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.web.RestException;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.policies.data.TopicOperation;
import org.apache.pulsar.utils.TestLogAppender;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.Test;

@Test(groups = "broker-admin")
public class PersistentTopicsExpireMessagesByPositionTest {

    @Test
    public void testExpireMessagesByPositionOnPartitionedTopicDoesNotKeepProcessingAfter405() {
        ExpireMessagesTopics topics = new ExpireMessagesTopics();
        topics.requestExpireByPosition();

        // The request is answered once with 405 for a partitioned topic.
        RestException error = resumedError(topics.response);
        assertThat(error.getResponse().getStatus()).isEqualTo(405);
        assertThat(error.getMessage()).isEqualTo("Expire message at position is not supported for partitioned-topic");

        // The already answered request must not keep running: the ownership validations and the topic lookup
        // are not called after the 405 answer.
        assertThat(topics.globalNamespaceOwnershipChecked).isFalse();
        assertThat(topics.topicOwnershipChecked).isFalse();
        verify(topics.brokerService, never()).getTopicIfExists(anyString());
    }

    @Test
    public void testExpireMessagesByPositionOnPartitionedTopicDoesNotLog405AtError() throws Exception {
        try (TestLogAppender appender = TestLogAppender.create(PersistentTopicsBase.class)) {
            ExpireMessagesTopics topics = new ExpireMessagesTopics();
            topics.requestExpireByPosition();

            assertThat(resumedError(topics.response).getResponse().getStatus()).isEqualTo(405);
            // The 405 is a client error: it is logged at WARN where it is raised, not at ERROR with a stack trace.
            assertThat(appender.getEvents())
                    .filteredOn(event -> event.getLevel() == Level.ERROR)
                    .isEmpty();
        }
    }

    private static RestException resumedError(AsyncResponse response) {
        ArgumentCaptor<RestException> result = ArgumentCaptor.forClass(RestException.class);
        verify(response).resume(result.capture());
        verifyNoMoreInteractions(response);
        return result.getValue();
    }

    private static class ExpireMessagesTopics extends PersistentTopicsBase {
        private final TopicName expireTopicName = TopicName.get("persistent://tenant/namespace/topic");
        private final PulsarService pulsarService = mock(PulsarService.class);
        private final BrokerService brokerService = mock(BrokerService.class);
        private final NamespaceResources namespaceResources = mock(NamespaceResources.class);
        private final AsyncResponse response = mock(AsyncResponse.class);
        private boolean globalNamespaceOwnershipChecked;
        private boolean topicOwnershipChecked;

        private ExpireMessagesTopics() {
            topicName = expireTopicName;
            namespaceName = topicName.getNamespaceObject();
            when(pulsarService.getBrokerService()).thenReturn(brokerService);
            // Park the topic lookup of the expire-by-position stage, so a request that keeps processing after
            // the answer can neither complete nor fail on its own.
            when(brokerService.getTopicIfExists(anyString())).thenReturn(new CompletableFuture<>());
        }

        private void requestExpireByPosition() {
            internalExpireMessagesByPosition(response, "sub", false, new MessageIdImpl(0, 0, -1), false, 0);
        }

        @Override
        public String clientAppId() {
            // The branch's log lines of this endpoint read the role from the HTTP request, which a unit test
            // does not have.
            return "test-role";
        }

        @Override
        protected PulsarService pulsar() {
            return pulsarService;
        }

        @Override
        protected NamespaceResources namespaceResources() {
            return namespaceResources;
        }

        @Override
        public CompletableFuture<Void> validateTopicOperationAsync(TopicName topic, TopicOperation operation,
                                                                   String subscription) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        protected CompletableFuture<Void> validateGlobalNamespaceOwnershipAsync(NamespaceName namespace) {
            globalNamespaceOwnershipChecked = true;
            return CompletableFuture.completedFuture(null);
        }

        @Override
        protected CompletableFuture<Void> validateTopicOwnershipAsync(TopicName topicName, boolean authoritative) {
            topicOwnershipChecked = true;
            return CompletableFuture.completedFuture(null);
        }

        @Override
        protected CompletableFuture<PartitionedTopicMetadata> getPartitionedTopicMetadataAsync(
                TopicName topic, boolean authoritative, boolean checkAllowAutoCreation) {
            return CompletableFuture.completedFuture(new PartitionedTopicMetadata(4));
        }
    }
}