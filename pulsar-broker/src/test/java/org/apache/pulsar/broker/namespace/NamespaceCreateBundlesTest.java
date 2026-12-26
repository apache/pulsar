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

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import lombok.Cleanup;
import org.apache.pulsar.broker.service.BrokerTestBase;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerBuilder;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.naming.NamespaceBundleFactory;
import org.apache.pulsar.common.policies.data.BookieAffinityGroupData;
import org.apache.pulsar.common.policies.data.BundlesData;
import org.apache.pulsar.common.policies.data.Policies;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class NamespaceCreateBundlesTest extends BrokerTestBase {

    @BeforeClass(alwaysRun = true)
    @Override
    protected void setup() throws Exception {
        conf.setDefaultNumberOfNamespaceBundles(16);
        super.baseSetup();
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @Test
    public void testCreateNamespaceWithDefaultBundles() throws Exception {
        String namespaceName = "prop/" + UUID.randomUUID().toString();

        admin.namespaces().createNamespace(namespaceName);

        Policies policies = admin.namespaces().getPolicies(namespaceName);
        assertEquals(policies.bundles.getNumBundles(), 16);
        assertEquals(policies.bundles.getBoundaries().size(), 17);
    }

    @Test
    public void testQuotaGetBeforeNamespaceCreationDoesNotKeepDefaultBundles() throws Exception {
        String namespaceName = "prop/" + UUID.randomUUID();
        String topicName = "persistent://" + namespaceName + "/my-topic";

        admin.resourceQuotas().getNamespaceBundleResourceQuota(namespaceName,
                NamespaceBundleFactory.getDefaultBundleRange());
        admin.namespaces().createNamespace(namespaceName, 4);

        BundlesData bundlesData = admin.namespaces().getBundles(namespaceName);
        assertEquals(bundlesData.getNumBundles(), 4);
        List<String> expectedRanges = new ArrayList<>();
        List<String> boundaries = bundlesData.getBoundaries();
        for (int i = 0; i < boundaries.size() - 1; i++) {
            expectedRanges.add(boundaries.get(i) + "_" + boundaries.get(i + 1));
        }
        String bundleRange = admin.lookups().getBundleRange(topicName);
        assertTrue(expectedRanges.contains(bundleRange),
                "Lookup returned bundle range " + bundleRange + ", expected one of " + expectedRanges);
    }

    @Test
    public void testSplitBundleUpdatesLocalPoliciesWithoutOverwriting() throws Exception {
        String namespaceName = "prop/" + UUID.randomUUID().toString();
        String topicName = "persistent://" + namespaceName + "/my-topic5";

        admin.namespaces().createNamespace(namespaceName);

        ProducerBuilder<byte[]> producerBuilder = pulsarClient.newProducer().topic(topicName).sendTimeout(1,
                TimeUnit.SECONDS);

        Producer<byte[]> producer = producerBuilder.create();

        String bundle = admin.lookups().getBundleRange(topicName);
        BookieAffinityGroupData bookieAffinityGroup = BookieAffinityGroupData.builder()
                .bookkeeperAffinityGroupPrimary("test")
                .build();
        admin.namespaces().setBookieAffinityGroup(namespaceName, bookieAffinityGroup);
        admin.namespaces().splitNamespaceBundle(namespaceName, bundle, false, null);
        assertNotNull(admin.namespaces().getBookieAffinityGroup(namespaceName));
        producer.close();
    }

    @Test
    public void testBundleSplitListener() throws Exception {
        String namespaceName = "prop/" + UUID.randomUUID().toString();
        String topicName = "persistent://" + namespaceName + "/my-topic5";
        admin.namespaces().createNamespace(namespaceName);
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName).sendTimeout(1,
            TimeUnit.SECONDS).create();
        producer.send(new byte[1]);
        String bundleRange = admin.lookups().getBundleRange(topicName);
        AtomicBoolean isTriggered = new AtomicBoolean(false);
        pulsar.getNamespaceService().addNamespaceBundleSplitListener(new NamespaceBundleSplitListener() {
            @Override
            public void onSplit(NamespaceBundle bundle) {
                assertEquals(bundleRange, bundle.getBundleRange());
                isTriggered.set(true);
            }

            @Override
            public boolean test(NamespaceBundle namespaceBundle) {
                // the broker is shared by the class's tests, which split bundles of their own namespaces
                return namespaceBundle.getNamespaceObject().toString().equals(namespaceName);
            }
        });
        admin.namespaces().splitNamespaceBundle(namespaceName, bundleRange, false, null);
        Awaitility.await().untilAsserted(() -> assertTrue(isTriggered.get()));
    }
}
