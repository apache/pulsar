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
package org.apache.pulsar.broker.naming;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;
import com.google.common.collect.Range;
import io.opentelemetry.api.OpenTelemetry;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.namespace.NamespaceService;
import org.apache.pulsar.broker.resources.NamespaceResources;
import org.apache.pulsar.broker.resources.NamespaceResources.PartitionedTopicResources;
import org.apache.pulsar.broker.resources.PulsarResources;
import org.apache.pulsar.broker.resources.TopicResources;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.stats.PulsarBrokerOpenTelemetry;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.naming.NamespaceBundles;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicDomain;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.policies.data.Policies;
import org.apache.pulsar.metadata.api.coordination.CoordinationService;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

/**
 * Measures the public bundle enumeration path with prelisted persistent topics and completed metadata reads.
 * The non-persistent domain is empty.
 */
@State(Scope.Thread)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(2)
public class NamespaceBundleTopicEnumerationBenchmark {
    private static final NamespaceName NAMESPACE = NamespaceName.get("public/bundle-enumeration-benchmark");
    private static final String CLUSTER = "benchmark";
    private static final int ACTUAL_TOPIC_COUNT = 10_000;
    private static final int PARTITIONS_PER_TOPIC = 16;

    public enum Scenario {
        NO_PARTITIONS(0, 1),
        DENSE(10_000, 1),
        NARROW(32_000, 16);

        private final int partitions;
        private final int bundles;

        Scenario(int partitions, int bundles) {
            this.partitions = partitions;
            this.bundles = bundles;
        }
    }

    @Param
    public Scenario scenario;

    private NamespaceService namespaceService;
    private NamespaceBundle bundle;

    @Setup
    public void setup() {
        int partitionedTopicCount = scenario.partitions / PARTITIONS_PER_TOPIC;
        List<String> partitionedTopics = new ArrayList<>(partitionedTopicCount);
        List<String> partitions = new ArrayList<>(scenario.partitions);
        for (int i = 0; i < partitionedTopicCount; i++) {
            TopicName topic = persistentTopic("partitioned-topic-" + i);
            partitionedTopics.add(topic.toString());
            for (int partition = 0; partition < PARTITIONS_PER_TOPIC; partition++) {
                partitions.add(topic.getPartition(partition).toString());
            }
        }

        int overlap = Math.min(ACTUAL_TOPIC_COUNT / 2, partitions.size());
        List<String> actual = new ArrayList<>(ACTUAL_TOPIC_COUNT);
        actual.addAll(partitions.subList(0, overlap));
        for (int i = overlap; i < ACTUAL_TOPIC_COUNT; i++) {
            actual.add(persistentTopic("non-partitioned-topic-" + i).toString());
        }
        actual.sort(null);

        namespaceService = new NamespaceService(createPulsarService(actual, partitionedTopics));
        long maxHash = NamespaceBundles.FULL_UPPER_BOUND;
        Range<Long> range = scenario.bundles == 1 ? Range.closed(0L, maxHash)
                : Range.closedOpen(0L, (maxHash + 1) / scenario.bundles);
        bundle = namespaceService.getNamespaceBundleFactory().getBundle(NAMESPACE, range);

        List<String> expected = Stream.concat(actual.stream(), partitions.stream())
                .filter(topic -> bundle.includes(TopicName.get(topic)))
                .distinct()
                .toList();
        if (!expected.equals(enumerateTopics())) {
            throw new IllegalStateException("Bundle enumeration returned a different ordered list for " + scenario);
        }
    }

    @Benchmark
    public List<String> enumerateTopics() {
        return namespaceService.getOwnedTopicListForNamespaceBundle(bundle).join();
    }

    @TearDown
    public void tearDown() {
        namespaceService.close();
    }

    private static TopicName persistentTopic(String name) {
        return TopicName.get(TopicDomain.persistent.value(), NAMESPACE, name);
    }

    private static PulsarService createPulsarService(List<String> actual, List<String> partitionedTopics) {
        PulsarService pulsar = stub(PulsarService.class);
        PulsarResources resources = stub(PulsarResources.class);
        TopicResources topicResources = stub(TopicResources.class);
        NamespaceResources namespaceResources = stub(NamespaceResources.class);
        PartitionedTopicResources partitionedResources = stub(PartitionedTopicResources.class);
        BrokerService broker = stub(BrokerService.class);
        MetadataStoreExtended localMetadataStore = stub(MetadataStoreExtended.class);
        CoordinationService coordinationService = stub(CoordinationService.class);
        PulsarBrokerOpenTelemetry openTelemetry = stub(PulsarBrokerOpenTelemetry.class);
        ServiceConfiguration configuration = new ServiceConfiguration();
        configuration.setClusterName(CLUSTER);

        when(pulsar.getConfiguration()).thenReturn(configuration);
        when(pulsar.getAdvertisedListeners()).thenReturn(Map.of());
        when(pulsar.getLocalMetadataStore()).thenReturn(localMetadataStore);
        when(localMetadataStore.registerCancellableListener(any())).thenReturn(() -> { });
        when(pulsar.getCoordinationService()).thenReturn(coordinationService);
        when(pulsar.getOpenTelemetry()).thenReturn(openTelemetry);
        when(openTelemetry.getMeter()).thenReturn(OpenTelemetry.noop().getMeter("bundle-enumeration-benchmark"));

        when(pulsar.getPulsarResources()).thenReturn(resources);
        when(resources.getTopicResources()).thenReturn(topicResources);
        when(topicResources.listPersistentTopicsAsync(NAMESPACE))
                .thenReturn(CompletableFuture.completedFuture(actual));
        when(resources.getNamespaceResources()).thenReturn(namespaceResources);
        when(namespaceResources.getPartitionedTopicResources()).thenReturn(partitionedResources);
        when(partitionedResources.listPartitionedTopicsAsync(NAMESPACE, TopicDomain.persistent))
                .thenReturn(CompletableFuture.completedFuture(partitionedTopics));
        when(partitionedResources.listPartitionedTopicsAsync(NAMESPACE, TopicDomain.non_persistent))
                .thenReturn(CompletableFuture.completedFuture(List.of()));

        Policies policies = new Policies();
        policies.replication_clusters.add(CLUSTER);
        when(namespaceResources.getPoliciesAsync(NAMESPACE))
                .thenReturn(CompletableFuture.completedFuture(Optional.of(policies)));
        when(pulsar.getBrokerService()).thenReturn(broker);
        when(broker.isCurrentClusterAllowed(NAMESPACE, policies)).thenReturn(true);
        when(broker.getMultiLayerTopicsMap()).thenReturn(Map.of());
        when(broker.fetchPartitionedTopicMetadataAsync(any(TopicName.class)))
                .thenReturn(CompletableFuture.completedFuture(new PartitionedTopicMetadata(PARTITIONS_PER_TOPIC)));

        return pulsar;
    }

    private static <T> T stub(Class<T> type) {
        return mock(type, withSettings().stubOnly());
    }
}
