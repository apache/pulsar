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
package org.apache.pulsar;

import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;
import static org.testng.Assert.assertEquals;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.pulsar.broker.resources.NamespaceResources;
import org.apache.pulsar.broker.resources.PulsarResources;
import org.apache.pulsar.common.naming.SystemTopicNames;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreFactory;
import org.testng.annotations.Test;

public class PulsarClusterMetadataSetupCreatePartitionedTopicTest {

    @Test
    public void testCreatePartitionedTopicDoesNotLowerConcurrentlyRaisedPartitions() throws Exception {
        MetadataStore realStore = MetadataStoreFactory.create("memory:local",
                MetadataStoreConfig.builder().metadataStoreName(MetadataStoreConfig.METADATA_STORE).build());
        MetadataStore store = spy(realStore);
        TopicName topicName = SystemTopicNames.TRANSACTION_COORDINATOR_ASSIGN;
        NamespaceResources.PartitionedTopicResources resources =
                new PulsarResources(null, realStore).getNamespaceResources().getPartitionedTopicResources();
        resources.createPartitionedTopic(topicName, new PartitionedTopicMetadata(1));
        String path = "/admin/partitioned-topics/" + topicName.getNamespace() + "/" + topicName.getDomain().value()
                + "/" + topicName.getEncodedLocalName();

        // Right after the setup code has read the metadata (1 partition), another actor (for example
        // scaleTransactionCoordinators on a running cluster) raises the partition count to 16.
        AtomicBoolean raised = new AtomicBoolean();
        doAnswer(inv -> {
            CompletableFuture<?> result = (CompletableFuture<?>) inv.callRealMethod();
            if (!raised.compareAndSet(false, true)) {
                return result;
            }
            return result.thenCompose(r -> CompletableFuture.runAsync(() -> {
                try {
                    realStore.put(path, ObjectMapperFactory.getMapper().writer()
                            .writeValueAsBytes(new PartitionedTopicMetadata(16)), Optional.empty()).get();
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }).thenApply(__ -> r));
        }).when(store).get(eq(path));

        PulsarClusterMetadataSetup.createPartitionedTopic(store, topicName, 4);

        PartitionedTopicMetadata stored = new PulsarResources(null, realStore).getNamespaceResources()
                .getPartitionedTopicResources().getPartitionedTopicMetadataAsync(topicName, true).get().get();
        assertEquals(stored.partitions, 16, "stored partition count must not be lowered");
    }

    @Test
    public void testCreatePartitionedTopicKeepsPropertiesWhenRaisingPartitions() throws Exception {
        MetadataStore store = MetadataStoreFactory.create("memory:local",
                MetadataStoreConfig.builder().metadataStoreName(MetadataStoreConfig.METADATA_STORE).build());
        TopicName topicName = SystemTopicNames.TRANSACTION_COORDINATOR_ASSIGN;
        NamespaceResources.PartitionedTopicResources resources =
                new PulsarResources(null, store).getNamespaceResources().getPartitionedTopicResources();
        resources.createPartitionedTopic(topicName, new PartitionedTopicMetadata(1, Map.of("key", "value")));

        PulsarClusterMetadataSetup.createPartitionedTopic(store, topicName, 4);

        PartitionedTopicMetadata stored =
                resources.getPartitionedTopicMetadataAsync(topicName, true).get().get();
        assertEquals(stored.partitions, 4);
        assertEquals(stored.properties, Map.of("key", "value"));
    }
}
