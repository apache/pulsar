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
package org.apache.pulsar.broker.admin;

import static org.assertj.core.api.Assertions.assertThat;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.broker.testcontext.NonClosingProxyHandler;
import org.apache.pulsar.client.admin.ListTopicsOptions;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.naming.NamespaceBundles;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicDomain;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.metadata.impl.AbstractMetadataStore;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Verifies listing the persistent topics of a namespace with a bundle filter.
 */
@Test(groups = "broker-admin")
public class TopicListBundleFilterTest extends MockedPulsarServiceBaseTest {
    private static final String NAMESPACE = "public/bundle-filter";
    private static final int TOPICS = 20;

    @BeforeMethod
    @Override
    protected void setup() throws Exception {
        super.internalSetup();
        setupDefaultTenantAndNamespace();
        admin.namespaces().createNamespace(NAMESPACE, 4);
        for (int i = 0; i < TOPICS; i++) {
            admin.topics().createNonPartitionedTopic("persistent://" + NAMESPACE + "/topic-" + i);
        }
    }

    @AfterMethod(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    /**
     * The topic list is delivered on the metadata store callback thread. When the bundles of the namespace aren't
     * cached, loading them needs that same thread, so the filter must not wait for them.
     */
    @Test(timeOut = 60_000)
    public void testListByBundleDoesNotBlockMetadataStoreWhenBundlesAreNotCached() throws Exception {
        restartBroker();
        MetadataStoreExtended store = pulsar.getLocalMetadataStore();
        AbstractMetadataStore rawStore = (AbstractMetadataStore) (NonClosingProxyHandler.isNonClosingProxy(store)
                ? NonClosingProxyHandler.getDelegate(store) : store);
        rawStore.invalidateAll();
        assertThat(pulsar.getNamespaceService().getNamespaceBundleFactory()
                .getBundlesIfPresent(NamespaceName.get(NAMESPACE))).isEmpty();

        assertThat(admin.topics().getListAsync(NAMESPACE, TopicDomain.persistent,
                ListTopicsOptions.builder().bundle("0x00000000_0x40000000").build()))
                .succeedsWithin(10, TimeUnit.SECONDS);
        assertThat(store.get("/not-cached")).succeedsWithin(10, TimeUnit.SECONDS);
    }

    @Test
    public void testListByBundleReturnsOnlyTheTopicsOfTheBundle() throws Exception {
        NamespaceBundles bundles = pulsar.getNamespaceService().getNamespaceBundleFactory()
                .getBundlesAsync(NamespaceName.get(NAMESPACE)).get(10, TimeUnit.SECONDS);
        List<String> allTopics = admin.topics().getList(NAMESPACE, TopicDomain.persistent);
        assertThat(allTopics).hasSize(TOPICS);

        List<String> topicsOfAllBundles = new ArrayList<>();
        for (NamespaceBundle bundle : bundles.getBundles()) {
            List<String> topics = admin.topics().getList(NAMESPACE, TopicDomain.persistent,
                    ListTopicsOptions.builder().bundle(bundle.getBundleRange()).build());
            assertThat(topics).allSatisfy(topic ->
                    assertThat(admin.lookups().getBundleRange(topic)).isEqualTo(bundle.getBundleRange()));
            topicsOfAllBundles.addAll(topics);
        }
        assertThat(topicsOfAllBundles).containsExactlyInAnyOrderElementsOf(allTopics);

        assertThat(admin.topics().getList(NAMESPACE, TopicDomain.persistent,
                ListTopicsOptions.builder().bundle("0x00000000_0x00000001").build())).isEmpty();
    }
}
