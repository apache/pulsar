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
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import jakarta.ws.rs.container.AsyncResponse;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledExecutorService;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.namespace.NamespaceService;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.web.RestException;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.admin.Topics;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.policies.data.TopicOperation;
import org.apache.pulsar.common.util.FutureUtil;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker-admin")
public class PersistentTopicsPartitionFailureTest {

    @DataProvider
    public Object[][] partitionOperations() {
        return new Object[][] {
                {"compact", 409, 500}, {"compact", 409, 409}, {"expire", 404, 500}, {"expire", 409, 500},
                {"expireAll", 409, 500},
                {"skip", 404, 500}, {"properties", 404, 500}, {"replicated", 404, 500},
                {"terminate", 404, 500}, {"terminate", 404, 404},
                {"unload", 404, 500}, {"unload", 404, 404},
                {"managedLedger", 404, 500}, {"managedLedger", 404, 404},
                {"getProperties", 404, 500}, {"getProperties", 404, 404},
                {"getReplicated", 404, 500}, {"getReplicated", 404, 404}
        };
    }

    @Test(dataProvider = "partitionOperations")
    public void testPartitionFailure(String operation, int status, int expected) throws Exception {
        for (int failed : new int[]{0, 1}) {
            for (int first : new int[]{0, 1}) {
                PartitionedTopics topics = new PartitionedTopics();
                AsyncResponse response = mock(AsyncResponse.class);
                switch (operation) {
                    case "compact" -> topics.internalTriggerCompaction(response, false);
                    case "expire" -> topics.internalExpireMessagesByTimestamp(response, "sub", 1, false);
                    case "expireAll" -> topics.internalExpireMessagesForAllSubscriptions(response, 1, false);
                    case "skip" -> topics.internalSkipAllMessages(response, "sub", false);
                    case "properties" -> topics.internalUpdateSubscriptionProperties(response, "sub", Map.of(), false);
                    case "replicated" -> topics.internalSetReplicatedSubscriptionStatus(response, "sub", false, true);
                    case "terminate" -> topics.internalTerminatePartitionedTopic(response, false);
                    case "unload" -> topics.internalUnloadTopic(response, false);
                    case "managedLedger" -> topics.internalGetManagedLedgerInfo(response, false);
                    case "getProperties" -> topics.internalGetSubscriptionProperties(response, "sub", false);
                    case "getReplicated" -> topics.internalGetReplicatedSubscriptionStatus(response, "sub", false);
                    default -> throw new AssertionError(operation);
                }
                topics.complete(operation, first, first == failed ? expected : status);
                topics.complete(operation, 1 - first, first == failed ? status : expected);
                ArgumentCaptor<Throwable> error = ArgumentCaptor.forClass(Throwable.class);
                verify(response).resume(error.capture());
                assertThat(((RestException) error.getValue()).getResponse().getStatus()).isEqualTo(expected);
            }
        }
    }

    @DataProvider
    public Object[][] partitionFutureOperations() {
        return new Object[][] {
                {"trim", 404, 500}, {"trim", 404, 404},
                {"truncate", 404, 500}, {"truncate", 404, 404}
        };
    }

    @Test(dataProvider = "partitionFutureOperations")
    public void testPartitionFutureFailure(String operation, int status, int expected) throws Exception {
        for (int failed : new int[]{0, 1}) {
            for (int first : new int[]{0, 1}) {
                PartitionedTopics topics = new PartitionedTopics();
                CompletableFuture<Void> result = switch (operation) {
                    case "trim" -> topics.internalTrimTopic(mock(AsyncResponse.class), false);
                    case "truncate" -> topics.internalTruncateTopicAsync(false);
                    default -> throw new AssertionError(operation);
                };
                topics.complete(operation, first, first == failed ? expected : status);
                topics.complete(operation, 1 - first, first == failed ? status : expected);
                Throwable error = FutureUtil.unwrapCompletionException(
                        FutureUtil.getException(result).orElseThrow());
                int actual = error instanceof RestException rest ? rest.getResponse().getStatus()
                        : ((PulsarAdminException) error).getStatusCode();
                assertThat(actual).isEqualTo(expected);
            }
        }
    }

    @DataProvider
    public Object[][] resetResults() {
        return new Object[][] {
                {404, 500, 500}, {500, 404, 500}, {404, 404, 404}, {404, 204, 404},
                {412, 412, 412}, {412, 204, 204}, {412, 404, 404}, {412, 500, 500}
        };
    }

    @Test(dataProvider = "resetResults")
    public void testResetCursor(int left, int right, int expected) throws Exception {
        for (int first : new int[]{0, 1}) {
            PartitionedTopics topics = new PartitionedTopics();
            CompletableFuture<Void> reset = topics.internalResetCursorAsync("sub", 1L, false);
            topics.complete(first, first == 0 ? left : right);
            topics.complete(1 - first, first == 0 ? right : left);
            if (expected == 204) {
                assertThat(reset).isCompleted();
            } else {
                Throwable error = FutureUtil.getException(reset).orElseThrow();
                assertThat(error instanceof RestException rest ? rest.getResponse().getStatus()
                        : ((PulsarAdminException) error).getStatusCode()).isEqualTo(expected);
            }
        }
    }

    private static class PartitionedTopics extends PersistentTopicsBase {
        private final PulsarService service = mock(PulsarService.class);
        private final List<CompletableFuture<Void>> results =
                List.of(new CompletableFuture<>(), new CompletableFuture<>());
        private final List<CompletableFuture<MessageId>> terminateResults =
                List.of(new CompletableFuture<>(), new CompletableFuture<>());
        private final List<CompletableFuture<String>> internalInfoResults =
                List.of(new CompletableFuture<>(), new CompletableFuture<>());
        private final List<CompletableFuture<Map<String, String>>> getPropertiesResults =
                List.of(new CompletableFuture<>(), new CompletableFuture<>());
        private final List<CompletableFuture<Map<String, Boolean>>> getReplicatedResults =
                List.of(new CompletableFuture<>(), new CompletableFuture<>());

        PartitionedTopics() throws Exception {
            topicName = TopicName.get("persistent://tenant/namespace/topic");
            namespaceName = topicName.getNamespaceObject();
            PulsarAdmin admin = mock(PulsarAdmin.class);
            Topics topics = mock(Topics.class);
            BrokerService brokerService = mock(BrokerService.class);
            NamespaceService namespaceService = mock(NamespaceService.class);
            ScheduledExecutorService executor = mock(ScheduledExecutorService.class);
            doAnswer(invocation -> {
                invocation.getArgument(0, Runnable.class).run();
                return null;
            }).when(executor).execute(any());
            when(service.getExecutor()).thenReturn(executor);
            when(service.getAdminClient()).thenReturn(admin);
            when(service.getBrokerService()).thenReturn(brokerService);
            when(service.getNamespaceService()).thenReturn(namespaceService);
            when(admin.topics()).thenReturn(topics);
            when(brokerService.fetchPartitionedTopicMetadataAsync(topicName))
                    .thenReturn(CompletableFuture.completedFuture(new PartitionedTopicMetadata(2)));
            when(namespaceService.isServiceUnitOwnedAsync(any(TopicName.class)))
                    .thenReturn(CompletableFuture.completedFuture(false));
            for (int i = 0; i < 2; i++) {
                String partition = topicName.getPartition(i).toString();
                when(topics.triggerCompactionAsync(partition)).thenReturn(results.get(i));
                when(topics.skipAllMessagesAsync(partition, "sub")).thenReturn(results.get(i));
                when(topics.expireMessagesAsync(partition, "sub", 1)).thenReturn(results.get(i));
                when(topics.expireMessagesForAllSubscriptionsAsync(partition, 1)).thenReturn(results.get(i));
                when(topics.updateSubscriptionPropertiesAsync(partition, "sub", Map.of())).thenReturn(results.get(i));
                when(topics.setReplicatedSubscriptionStatusAsync(partition, "sub", true)).thenReturn(results.get(i));
                when(topics.resetCursorAsync(partition, "sub", 1L)).thenReturn(results.get(i));
                when(topics.terminateTopicAsync(partition)).thenReturn(terminateResults.get(i));
                when(topics.unloadAsync(partition)).thenReturn(results.get(i));
                when(topics.trimTopicAsync(partition)).thenReturn(results.get(i));
                when(topics.truncateAsync(partition)).thenReturn(results.get(i));
                when(topics.getInternalInfoAsync(partition)).thenReturn(internalInfoResults.get(i));
                when(topics.getSubscriptionPropertiesAsync(partition, "sub"))
                        .thenReturn(getPropertiesResults.get(i));
                when(topics.getReplicatedSubscriptionStatusAsync(partition, "sub"))
                        .thenReturn(getReplicatedResults.get(i));
            }
        }

        void complete(int partition, int status) {
            complete("", partition, status);
        }

        void complete(String operation, int partition, int status) {
            CompletableFuture<?> result = switch (operation) {
                case "terminate" -> terminateResults.get(partition);
                case "managedLedger" -> internalInfoResults.get(partition);
                case "getProperties" -> getPropertiesResults.get(partition);
                case "getReplicated" -> getReplicatedResults.get(partition);
                default -> results.get(partition);
            };
            if (status == 204) {
                result.complete(null);
                return;
            }
            result.completeExceptionally(switch (status) {
                case 404 -> new PulsarAdminException.NotFoundException(null, "Missing", 404);
                case 409 -> new PulsarAdminException.ConflictException(null, "Busy", 409);
                case 412 -> new PulsarAdminException.PreconditionFailedException(null, "Invalid", 412);
                default -> new PulsarAdminException(null, "Failed", 500);
            });
        }

        @Override
        protected CompletableFuture<Void> validateAdminAccessForTenantAsync(String tenant) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        protected CompletableFuture<Boolean> isSuperUserOrTenantAdminAsync() {
            return CompletableFuture.completedFuture(true);
        }

        @Override
        protected PulsarService pulsar() {
            return service;
        }

        @Override
        public CompletableFuture<Void> validateTopicOperationAsync(TopicName topic, TopicOperation op, String sub) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        protected CompletableFuture<Void> validateTopicOwnershipAsync(TopicName topic, boolean authoritative) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        protected CompletableFuture<Void> validateGlobalNamespaceOwnershipAsync(NamespaceName namespace) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        protected CompletableFuture<PartitionedTopicMetadata> getPartitionedTopicMetadataAsync(
                TopicName topic, boolean authoritative, boolean checkAllowAutoCreation) {
            return CompletableFuture.completedFuture(new PartitionedTopicMetadata(2));
        }
    }
}
