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
package org.apache.pulsar.broker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import com.google.common.collect.Range;
import com.google.common.hash.Hashing;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.resources.TopicResources;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.testcontext.PulsarTestContext;
import org.apache.pulsar.broker.testcontext.SpyConfig;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.naming.NamespaceBundleFactory;
import org.apache.pulsar.common.naming.NamespaceBundles;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.SystemTopicNames;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.util.Codec;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.mockito.MockedStatic;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class NamespaceTopicPreloadTest {
    private static final NamespaceName NS = NamespaceName.get("public/bundle-enumeration");
    private static final String PREFIX = "persistent://" + NS + "/";

    @Test
    public void testPreloadUsesRawChildrenOnlyForDefaultBundles() throws Exception {
        String topic = PREFIX + "orders +%-partition-0";
        try (PulsarTestContext context = PulsarTestContext.builder()
                .spyConfigCustomizer(config -> config.namespaceService(SpyConfig.SpyType.SPY_ALSO_INVOCATIONS))
                .brokerServiceCustomizer(broker -> {
                    BrokerService service = spy(broker);
                    doReturn(CompletableFuture.completedFuture(Optional.empty())).when(service).getTopicIfExists(topic);
                    return service;
                }).build()) {
            PulsarService pulsar = context.getPulsarService();
            pulsar.getPulsarResources().getTopicResources().createPersistentTopicAsync(TopicName.get(topic))
                    .get(5, TimeUnit.SECONDS);
            var service = pulsar.getNamespaceService();
            var factory = service.getNamespaceBundleFactory();
            var range = Range.closed(0L, NamespaceBundles.FULL_UPPER_BOUND);
            pulsar.loadNamespaceTopics(factory.getBundle(NS, range));
            verify(context.getBrokerService(), timeout(5000)).getTopicIfExists(topic);
            verify(service, never()).getListOfPersistentTopics(NS);

            NamespaceBundle custom = new NamespaceBundle(NS, range, factory) {
                @Override
                public boolean includes(TopicName name) {
                    return name.toString().equals(topic);
                }
            };
            pulsar.loadNamespaceTopics(custom);
            verify(context.getBrokerService(), timeout(5000).times(2)).getTopicIfExists(topic);
            verify(service).getListOfPersistentTopics(NS);
        }
    }

    @Test
    public void testFiltersWholeBundleBeforeSubmittingLoads() throws Exception {
        String first = PREFIX + "first";
        String outside = PREFIX + "outside";
        String internal = PREFIX + "internal" + SystemTopicNames.PENDING_ACK_STORE_SUFFIX;
        String last = PREFIX + "last";
        try (PulsarTestContext context = PulsarTestContext.builder()
                .spyConfigCustomizer(config -> config.namespaceService(SpyConfig.SpyType.SPY_ALSO_INVOCATIONS))
                .brokerServiceCustomizer(broker -> {
                    BrokerService service = spy(broker);
                    doThrow(new IllegalStateException("First load failed")).when(service).getTopicIfExists(first);
                    doReturn(CompletableFuture.completedFuture(Optional.empty())).when(service).getTopicIfExists(last);
                    return service;
                }).build()) {
            var pulsar = context.getPulsarService();
            var service = pulsar.getNamespaceService();
            doReturn(CompletableFuture.completedFuture(List.of(first, outside, internal, last)))
                    .when(service).getListOfPersistentTopics(NS);
            var bundle = spy(new NamespaceBundle(NS, Range.closed(0L, NamespaceBundles.FULL_UPPER_BOUND),
                    mock(NamespaceBundleFactory.class)));
            doReturn(false).when(bundle).includes(TopicName.get(outside));
            var broker = context.getBrokerService();
            pulsar.loadNamespaceTopics(bundle);
            verify(broker, timeout(5000)).getTopicIfExists(last);
            verify(broker, never()).getTopicIfExists(outside);
            verify(broker, never()).getTopicIfExists(internal);
            var order = inOrder(bundle, broker);
            order.verify(bundle).includes(TopicName.get(last));
            order.verify(broker).getTopicIfExists(first);
            order.verify(broker).getTopicIfExists(last);
        }
    }

    @Test
    public void testPreloadMatchesPersistentTopicListAcrossSplit() throws Exception {
        MetadataStoreExtended store = mock(MetadataStoreExtended.class);
        when(store.registerCancellableListener(any())).thenReturn(() -> {});
        when(store.registerCancellableSessionListener(any())).thenReturn(() -> {});
        List<String> children = List.of(Codec.encode("orders +%\u4e2d-partition-0"), "orders-partition-1",
                "orders-partition-2", "crc-max-Jl5ai4-partition-1", "__change_events",
                "orders" + SystemTopicNames.PENDING_ACK_STORE_SUFFIX);
        when(store.getChildren("/managed-ledgers/" + NS + "/persistent"))
                .thenReturn(CompletableFuture.completedFuture(children));
        PulsarService pulsar = mock(PulsarService.class);
        when(pulsar.getLocalMetadataStore()).thenReturn(store);
        TopicResources resources = new TopicResources(store);
        try (NamespaceBundleFactory factory = new NamespaceBundleFactory(pulsar, Hashing.crc32())) {
            List<String> original = resources.listPersistentTopicsAsync(NS).get(5, TimeUnit.SECONDS);
            List<String> raw = resources.listPersistentTopicChildrenAsync(NS).get(5, TimeUnit.SECONDS);
            long split = factory.getLongHashCode(PREFIX + "orders-partition-1");
            long max = NamespaceBundles.FULL_UPPER_BOUND;
            assertThat(factory.getLongHashCode(PREFIX + "crc-max-Jl5ai4-partition-1")).isEqualTo(max);
            for (var range : List.of(Range.closed(0L, max), Range.closedOpen(0L, split), Range.closed(split, max))) {
                NamespaceBundle bundle = factory.getBundle(NS, range);
                List<String> expected = original.stream().map(TopicName::get).filter(bundle::includes)
                        .filter(t -> !SystemTopicNames.isTransactionInternalName(t)).map(TopicName::toString).toList();
                assertThat(PulsarService.selectTopicChildren(bundle, raw)).containsExactlyElementsOf(expected);
            }
        } finally {
            resources.close();
        }
    }

    @Test
    public void testOutOfRangeTopicIsNotParsed() {
        NamespaceBundleFactory factory = mock(NamespaceBundleFactory.class);
        when(factory.getLongHashCode(PREFIX + "outside")).thenReturn(10L);
        NamespaceBundle bundle = new NamespaceBundle(NS, Range.closedOpen(0L, 10L), factory);
        try (MockedStatic<TopicName> names = mockStatic(TopicName.class, CALLS_REAL_METHODS)) {
            assertThat(PulsarService.selectTopicChildren(bundle, List.of("outside", "inside")))
                    .containsExactly(PREFIX + "inside");
            names.verify(() -> TopicName.get(PREFIX + "outside"), never());
        }
    }

    @Test
    public void testMalformedChildDoesNotPreventOtherTopicsFromLoading() {
        NamespaceBundle bundle = new NamespaceBundle(NS, Range.closed(0L, NamespaceBundles.FULL_UPPER_BOUND),
                mock(NamespaceBundleFactory.class));
        assertThat(PulsarService.selectTopicChildren(bundle, List.of("first", "%xx", "last")))
                .containsExactly(PREFIX + "first", PREFIX + "last");
    }
}
