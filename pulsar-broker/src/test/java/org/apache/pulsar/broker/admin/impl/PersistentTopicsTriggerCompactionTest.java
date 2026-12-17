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
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;
import java.net.ConnectException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import javax.ws.rs.container.AsyncResponse;
import lombok.Cleanup;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.web.RestException;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.admin.Topics;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.policies.data.TopicOperation;
import org.apache.pulsar.utils.TestLogAppender;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.Test;

@Test(groups = "broker-admin")
public class PersistentTopicsTriggerCompactionTest {

    @Test
    public void testTriggerCompactionOnPartitionedTopicReturnsConflictWhenPartitionAlreadyCompact()
            throws Exception {
        @Cleanup
        TestLogAppender appender = TestLogAppender.create(PersistentTopicsBase.class);
        TriggerCompactionTopics topics = new TriggerCompactionTopics(2);
        topics.requestCompaction();

        // Partition 0 triggers a compaction normally, while partition 1 is already compacting.
        // The broker for partition 1 answers 409 and the internal admin client surfaces it as
        // PulsarAdminException.ConflictException (see BaseResource#getApiException).
        topics.partitionCompaction.get(0).complete(null);
        topics.partitionCompaction.get(1).completeExceptionally(new PulsarAdminException.ConflictException(
                null, "Compaction already in progress", 409));

        // The same request on a non-partitioned topic returns 409, so the partitioned one must too.
        RestException error = resumedError(topics.response);
        assertThat(error.getResponse().getStatus()).isEqualTo(409);
        assertThat(error.getMessage()).contains("Compaction already in progress");
        // A client error of the partition is not a failure of this broker.
        assertThat(compactionFailureErrors(appender)).isEmpty();
    }

    @Test
    public void testTriggerCompactionOnPartitionedTopicKeepsServerErrorOfPartition() throws Exception {
        @Cleanup
        TestLogAppender appender = TestLogAppender.create(PersistentTopicsBase.class);
        TriggerCompactionTopics topics = new TriggerCompactionTopics(2);
        topics.requestCompaction();

        // A partition whose broker is unreachable fails without an HTTP error message.
        topics.partitionCompaction.get(0).complete(null);
        topics.partitionCompaction.get(1).completeExceptionally(
                new PulsarAdminException(new ConnectException("connection refused"), null, 500));

        RestException error = resumedError(topics.response);
        assertThat(error.getResponse().getStatus()).isEqualTo(500);
        // The caller can tell what failed even though there is no HTTP error message.
        assertThat(error.getMessage()).contains("connection refused");
        assertThat(compactionFailureErrors(appender)).hasSize(1);
    }

    @Test
    public void testTriggerCompactionOnPartitionedTopicPrefersHttpErrorOfPartition() throws Exception {
        TriggerCompactionTopics topics = new TriggerCompactionTopics(2);
        topics.requestCompaction();

        // The message of the exception is produced by the client and differs from the error the partition's
        // broker answered with: the caller must get what the broker said.
        topics.partitionCompaction.get(0).complete(null);
        topics.partitionCompaction.get(1).completeExceptionally(new PulsarAdminException(
                "client-side message", null, "server http error", 503));

        RestException error = resumedError(topics.response);
        assertThat(error.getResponse().getStatus()).isEqualTo(503);
        assertThat(error.getMessage()).contains("server http error").doesNotContain("client-side message");
    }

    private static List<LogEvent> compactionFailureErrors(TestLogAppender appender) {
        return appender.getEvents().stream()
                .filter(e -> e.getLevel() == Level.ERROR
                        && e.getMessage().getFormattedMessage().contains("Failed to trigger compaction on topic"))
                .toList();
    }

    private static RestException resumedError(AsyncResponse response) {
        // RestException is a Throwable, so the code resumes the response through resume(Throwable).
        ArgumentCaptor<Throwable> result = ArgumentCaptor.forClass(Throwable.class);
        verify(response).resume(result.capture());
        verifyNoMoreInteractions(response);
        return (RestException) result.getValue();
    }

    private static class TriggerCompactionTopics extends PersistentTopicsBase {
        private final TopicName topic = TopicName.get("persistent://tenant/namespace/topic");
        private final PulsarService pulsarService = mock(PulsarService.class);
        private final Topics adminTopics = mock(Topics.class);
        private final AsyncResponse response = mock(AsyncResponse.class);
        private final List<CompletableFuture<Void>> partitionCompaction = new ArrayList<>();
        private final PartitionedTopicMetadata metadata;

        private TriggerCompactionTopics(int partitions) throws Exception {
            topicName = topic;
            namespaceName = topic.getNamespaceObject();
            metadata = new PartitionedTopicMetadata(partitions);
            PulsarAdmin admin = mock(PulsarAdmin.class);
            when(pulsarService.getAdminClient()).thenReturn(admin);
            when(admin.topics()).thenReturn(adminTopics);
            for (int i = 0; i < partitions; i++) {
                CompletableFuture<Void> future = new CompletableFuture<>();
                partitionCompaction.add(future);
                when(adminTopics.triggerCompactionAsync(eq(topic.getPartition(i).toString()))).thenReturn(future);
            }
        }

        private void requestCompaction() {
            internalTriggerCompaction(response, false);
        }

        @Override
        protected PulsarService pulsar() {
            return pulsarService;
        }

        @Override
        public String clientAppId() {
            // There is no HTTP request to read the role from, and the slf4j log statements evaluate it.
            return null;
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
        protected CompletableFuture<PartitionedTopicMetadata> getPartitionedTopicMetadataAsync(
                TopicName topic, boolean authoritative, boolean checkAllowAutoCreation) {
            return CompletableFuture.completedFuture(metadata);
        }
    }
}