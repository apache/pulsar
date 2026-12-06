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
package org.apache.pulsar.broker.namespace;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;
import com.google.common.collect.Range;
import io.opentelemetry.api.OpenTelemetry;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.IntStream;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.resources.NamespaceResources.PartitionedTopicResources;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.naming.NamespaceBundleFactory;
import org.apache.pulsar.common.naming.NamespaceBundles;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicDomain;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class NamespaceBundleTopicEnumerationTest {
    private static final NamespaceName NAMESPACE = NamespaceName.get("public/bundle-enumeration");

    @Test
    public void testBundleEnumerationPreservesOrderAndRange() throws Exception {
        try (EnumerationContext context = new EnumerationContext()) {
            TopicName regular = TopicName.get("persistent://public/bundle-enumeration/regular");
            TopicName persistent = TopicName.get("persistent://public/bundle-enumeration/persistent");
            TopicName nonPersistent = TopicName.get("non-persistent://public/bundle-enumeration/non-persistent");
            String actualPersistent = persistent.getPartition(2).toString();
            String actualNonPersistent = nonPersistent.getPartition(1).toString();
            doReturn(CompletableFuture.completedFuture(List.of(regular.toString(), actualPersistent)))
                    .when(context.service).getListOfPersistentTopics(NAMESPACE);
            doReturn(CompletableFuture.completedFuture(List.of(actualNonPersistent)))
                    .when(context.service).getListOfNonPersistentTopics(NAMESPACE);
            context.listPartitionedTopics(TopicDomain.persistent, persistent);
            context.listPartitionedTopics(TopicDomain.non_persistent, nonPersistent);
            context.partitionMetadata(persistent, CompletableFuture.completedFuture(new PartitionedTopicMetadata(4)));
            context.partitionMetadata(nonPersistent,
                    CompletableFuture.completedFuture(new PartitionedTopicMetadata(2)));

            NamespaceBundleFactory factory = context.service.getNamespaceBundleFactory();
            NamespaceBundle fullBundle = factory.getBundle(NAMESPACE.toString(),
                    NamespaceBundleFactory.getDefaultBundleRange());
            List<String> expectedPersistent = List.of(regular.toString(), actualPersistent,
                    persistent.getPartition(0).toString(), persistent.getPartition(1).toString(),
                    persistent.getPartition(3).toString());
            List<String> expectedAll = List.of(regular.toString(), actualPersistent, actualNonPersistent,
                    persistent.getPartition(0).toString(), persistent.getPartition(1).toString(),
                    persistent.getPartition(3).toString(), nonPersistent.getPartition(0).toString());
            assertThat(context.service.getOwnedPersistentTopicListForNamespaceBundle(fullBundle)
                    .get(10, TimeUnit.SECONDS)).containsExactlyElementsOf(expectedPersistent);
            assertThat(context.service.getOwnedTopicListForNamespaceBundle(fullBundle)
                    .get(10, TimeUnit.SECONDS)).containsExactlyElementsOf(expectedAll);

            NamespaceBundle partialBundle = factory.getBundle(NAMESPACE.toString(), "0x00000000_0x80000000");
            List<String> expectedPartial = expectedAll.stream()
                    .filter(topic -> partialBundle.includes(TopicName.get(topic))).toList();
            assertThat(expectedPartial.size()).isBetween(1, expectedAll.size() - 1);
            assertThat(context.service.getOwnedTopicListForNamespaceBundle(partialBundle)
                    .get(10, TimeUnit.SECONDS)).containsExactlyElementsOf(expectedPartial);
        }
    }

    @Test
    public void testBundlePartitionHashesMatchTopicNames() throws Exception {
        try (EnumerationContext context = new EnumerationContext()) {
            TopicName topic = TopicName.get("persistent://" + NAMESPACE + "/\u4e2d\uD83D\uDE80\uD800");
            int partitions = 105;
            doReturn(CompletableFuture.completedFuture(List.of()))
                    .when(context.service).getListOfPersistentTopics(NAMESPACE);
            context.listPartitionedTopics(TopicDomain.persistent, topic);
            context.partitionMetadata(topic,
                    CompletableFuture.completedFuture(new PartitionedTopicMetadata(partitions)));

            NamespaceBundleFactory factory = context.service.getNamespaceBundleFactory();
            String partition10 = topic.getPartition(10).toString();
            String partition100 = topic.getPartition(100).toString();
            long hash10 = factory.getLongHashCode(partition10);
            long hash100 = factory.getLongHashCode(partition100);
            NamespaceBundle bundle = factory.getBundle(NAMESPACE,
                    Range.closedOpen(Math.min(hash10, hash100), Math.max(hash10, hash100)));
            List<String> expected = IntStream.range(0, partitions).mapToObj(topic::getPartition)
                    .filter(bundle::includes).map(TopicName::toString).toList();

            assertThat(context.service.getOwnedPersistentTopicListForNamespaceBundle(bundle)
                    .get(10, TimeUnit.SECONDS)).containsExactlyElementsOf(expected)
                    .contains(hash10 < hash100 ? partition10 : partition100)
                    .doesNotContain(hash10 < hash100 ? partition100 : partition10);
        }
    }

    @Test
    public void testTerminalBundleIncludesPartitionAtMaximumHash() throws Exception {
        try (EnumerationContext context = new EnumerationContext()) {
            TopicName topic = TopicName.get("persistent://" + NAMESPACE + "/crc-max-Jl5ai4");
            doReturn(CompletableFuture.completedFuture(List.of()))
                    .when(context.service).getListOfPersistentTopics(NAMESPACE);
            context.listPartitionedTopics(TopicDomain.persistent, topic);
            context.partitionMetadata(topic, CompletableFuture.completedFuture(new PartitionedTopicMetadata(2)));

            NamespaceBundleFactory factory = context.service.getNamespaceBundleFactory();
            String lastPartition = topic.getPartition(1).toString();
            long upperBound = NamespaceBundles.FULL_UPPER_BOUND;
            assertThat(factory.getLongHashCode(lastPartition)).isEqualTo(upperBound);
            NamespaceBundle bundle = factory.getBundle(NAMESPACE, Range.closed(upperBound - 1, upperBound));
            assertThat(context.service.getOwnedPersistentTopicListForNamespaceBundle(bundle)
                    .get(10, TimeUnit.SECONDS)).containsExactly(lastPartition);
        }
    }

    @Test
    public void testBundleEnumerationPreservesPartitionSuffixInMetadataBase() throws Exception {
        try (EnumerationContext context = new EnumerationContext()) {
            TopicName topic = TopicName.get("persistent://" + NAMESPACE + "/legacy-partition-2");
            int partitions = 4;
            doReturn(CompletableFuture.completedFuture(List.of()))
                    .when(context.service).getListOfPersistentTopics(NAMESPACE);
            context.listPartitionedTopics(TopicDomain.persistent, topic);
            context.partitionMetadata(topic,
                    CompletableFuture.completedFuture(new PartitionedTopicMetadata(partitions)));
            NamespaceBundle bundle = context.service.getNamespaceBundleFactory().getBundle(NAMESPACE.toString(),
                    NamespaceBundleFactory.getDefaultBundleRange());
            List<String> expected = IntStream.range(0, partitions).mapToObj(topic::getPartition)
                    .map(TopicName::toString).toList();

            assertThat(context.service.getOwnedPersistentTopicListForNamespaceBundle(bundle)
                    .get(10, TimeUnit.SECONDS)).containsExactlyElementsOf(expected);
        }
    }

    @Test
    public void testFullBundleEnumerationUsesSuppliedHashFunction() throws Exception {
        try (EnumerationContext context = new EnumerationContext()) {
            TopicName topic = TopicName.get("persistent://" + NAMESPACE + "/custom-factory");
            doReturn(CompletableFuture.completedFuture(List.of()))
                    .when(context.service).getListOfPersistentTopics(NAMESPACE);
            context.listPartitionedTopics(TopicDomain.persistent, topic);
            context.partitionMetadata(topic, CompletableFuture.completedFuture(new PartitionedTopicMetadata(3)));

            NamespaceBundleFactory factory = mock(NamespaceBundleFactory.class);
            when(factory.getLongHashCode(topic.getPartition(1).toString())).thenReturn(1L << Integer.SIZE);
            when(factory.getLongHashCode(topic.getPartition(2).toString()))
                    .thenReturn(NamespaceBundles.FULL_UPPER_BOUND);
            NamespaceBundle bundle = new NamespaceBundle(NAMESPACE,
                    Range.closed(NamespaceBundles.FULL_LOWER_BOUND, NamespaceBundles.FULL_UPPER_BOUND), factory);
            assertThat(context.service.getOwnedPersistentTopicListForNamespaceBundle(bundle)
                    .get(10, TimeUnit.SECONDS)).containsExactly(topic.getPartition(0).toString(),
                    topic.getPartition(2).toString());
        }
    }

    @Test
    public void testBundleEnumerationUsesOverriddenTopicLists() throws Exception {
        String persistent = "persistent://" + NAMESPACE + "/existing";
        String nonPersistent = "non-persistent://" + NAMESPACE + "/existing";
        String persistentPartition = "persistent://" + NAMESPACE + "/metadata-partition-0";
        String nonPersistentPartition = "non-persistent://" + NAMESPACE + "/metadata-partition-0";
        try (EnumerationContext context = new EnumerationContext();
             NamespaceService service = new NamespaceService(context.pulsar) {
                 @Override
                 public CompletableFuture<List<String>> getFullListOfTopics(NamespaceName namespaceName) {
                     return CompletableFuture.completedFuture(List.of(persistent, nonPersistent));
                 }

                 @Override
                 public CompletableFuture<List<String>> getAllPartitions(NamespaceName namespaceName) {
                     return CompletableFuture.completedFuture(List.of(persistent, persistentPartition,
                             nonPersistentPartition));
                 }

                 @Override
                 public CompletableFuture<List<String>> getListOfPersistentTopics(NamespaceName namespaceName) {
                     return CompletableFuture.completedFuture(List.of(persistent));
                 }

                 @Override
                 public CompletableFuture<List<String>> getListOfNonPersistentTopics(NamespaceName namespaceName) {
                     return CompletableFuture.completedFuture(List.of());
                 }

                 @Override
                 public CompletableFuture<List<String>> getPartitions(NamespaceName namespaceName,
                                                                       TopicDomain topicDomain) {
                     return CompletableFuture.completedFuture(List.of(persistent, persistentPartition));
                 }
             }) {
            context.listPartitionedTopics(TopicDomain.persistent);
            context.listPartitionedTopics(TopicDomain.non_persistent);
            NamespaceBundle bundle = service.getNamespaceBundleFactory().getBundle(NAMESPACE.toString(),
                    NamespaceBundleFactory.getDefaultBundleRange());
            assertThat(service.getOwnedTopicListForNamespaceBundle(bundle).get(10, TimeUnit.SECONDS))
                    .containsExactly(persistent, nonPersistent, persistentPartition, nonPersistentPartition);
            assertThat(service.getOwnedPersistentTopicListForNamespaceBundle(bundle).get(10, TimeUnit.SECONDS))
                    .containsExactly(persistent, persistentPartition);
        }
    }

    @DataProvider
    public Object[][] partitionMetadataResults() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "partitionMetadataResults")
    public void testPartitionEnumerationWaitsForMetadata(boolean failLastLookup) throws Exception {
        try (EnumerationContext context = new EnumerationContext()) {
            TopicName first = TopicName.get("persistent://public/bundle-enumeration/first");
            TopicName second = TopicName.get("persistent://public/bundle-enumeration/second");
            QueuedMetadataFuture firstMetadata = new QueuedMetadataFuture();
            CompletableFuture<PartitionedTopicMetadata> secondMetadata = new CompletableFuture<>();
            context.listPartitionedTopics(TopicDomain.persistent, first, second);
            context.partitionMetadata(first, firstMetadata);
            context.partitionMetadata(second, secondMetadata);

            // Snapshot as soon as the result is published, before a late append could hide a partial result.
            CompletableFuture<List<String>> snapshot = context.service.getPartitions(NAMESPACE, TopicDomain.persistent)
                    .thenApply(List::copyOf);
            secondMetadata.complete(new PartitionedTopicMetadata(2));
            assertThat(snapshot).isNotDone();
            if (failLastLookup) {
                MetadataStoreException failure = new MetadataStoreException("partition metadata unavailable");
                firstMetadata.completeExceptionally(failure);
                assertThatThrownBy(() -> snapshot.get(10, TimeUnit.SECONDS)).hasCause(failure);
            } else {
                firstMetadata.complete(new PartitionedTopicMetadata(2));
                assertThat(snapshot).isNotDone();
                firstMetadata.runNextCompletion();
                assertThat(snapshot.get(10, TimeUnit.SECONDS)).containsExactly(second.getPartition(0).toString(),
                        second.getPartition(1).toString(), first.getPartition(0).toString(),
                        first.getPartition(1).toString());
            }
        }
    }

    // Run the metadata continuation as its own completion task, as when an executor hands off the result.
    private static final class QueuedMetadataFuture extends CompletableFuture<PartitionedTopicMetadata> {
        private final Queue<Runnable> completions = new ArrayDeque<>();

        @Override
        public <T> CompletableFuture<T> thenCompose(
                Function<? super PartitionedTopicMetadata, ? extends CompletionStage<T>> action) {
            return super.thenComposeAsync(action, completions::add);
        }

        @Override
        public CompletableFuture<Void> thenAccept(Consumer<? super PartitionedTopicMetadata> action) {
            return super.thenAcceptAsync(action, completions::add);
        }

        private void runNextCompletion() {
            completions.remove().run();
        }
    }

    private static final class EnumerationContext implements AutoCloseable {
        private final PulsarService pulsar = mock(PulsarService.class, RETURNS_DEEP_STUBS);
        private final BrokerService brokerService = pulsar.getBrokerService();
        private final PartitionedTopicResources partitionedTopics =
                pulsar.getPulsarResources().getNamespaceResources().getPartitionedTopicResources();
        private final NamespaceService service;

        private EnumerationContext() {
            when(pulsar.getConfiguration()).thenReturn(new ServiceConfiguration());
            when(pulsar.getAdvertisedListeners()).thenReturn(Map.of());
            when(pulsar.getOpenTelemetry().getMeter()).thenReturn(OpenTelemetry.noop().getMeter("test"));
            service = spy(new NamespaceService(pulsar));
        }

        private void listPartitionedTopics(TopicDomain domain, TopicName... topics) {
            when(partitionedTopics.listPartitionedTopicsAsync(NAMESPACE, domain))
                    .thenReturn(CompletableFuture.completedFuture(
                            List.of(topics).stream().map(TopicName::toString).toList()));
        }

        private void partitionMetadata(TopicName topic, CompletableFuture<PartitionedTopicMetadata> metadata) {
            when(brokerService.fetchPartitionedTopicMetadataAsync(topic)).thenReturn(metadata);
        }

        @Override
        public void close() {
            service.close();
        }
    }
}
