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
package org.apache.pulsar.broker.resources;

import static org.assertj.core.api.Assertions.assertThat;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;
import lombok.Cleanup;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.metadata.BaseMetadataStoreTest;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Deleting a subscription of a scalable topic ({@link ScalableTopicResources#deleteSubscriptionAsync}) on ZooKeeper
 * and Oxia, which refuse to delete a record that has children: the consumer registrations of a subscription are
 * under a {@code consumers} record, a child of the subscription's record.
 */
public class ScalableTopicSubscriptionDeleteTest extends BaseMetadataStoreTest {

    private TopicName newTopic() {
        return TopicName.get("topic://tenant/ns" + newKey());
    }

    @Test(dataProvider = "distributedImpl")
    public void testDeleteSubscriptionWithRegisteredConsumers(String provider, Supplier<String> urlSupplier)
            throws Exception {
        @Cleanup
        MetadataStoreExtended store = MetadataStoreExtended.create(urlSupplier.get(),
                MetadataStoreConfig.builder().build());
        ScalableTopicResources resources = new ScalableTopicResources(store, 30);
        TopicName topic = newTopic();
        resources.createSubscriptionAsync(topic, "sub", SubscriptionType.STREAM).get();
        resources.registerConsumerAsync(topic, "sub", "c1").get();
        resources.registerConsumerAsync(topic, "sub", "c2").get();

        resources.deleteSubscriptionAsync(topic, "sub").get();

        assertThat(resources.subscriptionExistsAsync(topic, "sub").get()).isFalse();
        assertThat(resources.listSubscriptionsAsync(topic).get()).isEmpty();
        // A subscription created again with the same name has none of the consumers of the deleted one
        resources.createSubscriptionAsync(topic, "sub", SubscriptionType.STREAM).get();
        assertThat(resources.listConsumersAsync(topic, "sub").get()).isEmpty();
    }

    /** The controller unregisters the consumers of a subscription, then deletes the subscription. */
    @Test(dataProvider = "distributedImpl")
    public void testDeleteSubscriptionWhoseConsumersUnregistered(String provider, Supplier<String> urlSupplier)
            throws Exception {
        @Cleanup
        MetadataStoreExtended store = MetadataStoreExtended.create(urlSupplier.get(),
                MetadataStoreConfig.builder().build());
        ScalableTopicResources resources = new ScalableTopicResources(store, 30);
        TopicName topic = newTopic();
        resources.createSubscriptionAsync(topic, "sub", SubscriptionType.STREAM).get();
        resources.registerConsumerAsync(topic, "sub", "c1").get();
        resources.unregisterConsumerAsync(topic, "sub", "c1").get();

        resources.deleteSubscriptionAsync(topic, "sub").get();

        assertThat(resources.subscriptionExistsAsync(topic, "sub").get()).isFalse();
        assertThat(resources.listSubscriptionsAsync(topic).get()).isEmpty();
        // Deleting a subscription that is already gone succeeds
        resources.deleteSubscriptionAsync(topic, "sub").get();
    }

    @DataProvider(name = "memoryAndDistributedImpl")
    public Object[][] memoryAndDistributedImpl() {
        return filterImplementations("Memory", "ZooKeeper", "Oxia");
    }

    @Test(dataProvider = "memoryAndDistributedImpl")
    public void testCleanUpLastRegistration(String provider, Supplier<String> urlSupplier) throws Exception {
        @Cleanup
        MetadataStoreExtended store = MetadataStoreExtended.create(urlSupplier.get(),
                MetadataStoreConfig.builder().build());
        ScalableTopicResources resources = new ScalableTopicResources(store, 30);
        TopicName topic = newTopic();
        String path = resources.subscriptionPath(topic, "group");
        resources.registerConsumerAsync(topic, "group", "a").get();
        resources.registerConsumerAsync(topic, "group", "b").get();
        resources.unregisterConsumerAsync(topic, "group", "a").get();
        resources.removeEmptySubscriptionParentsAsync(topic, "group").get();
        assertThat(resources.listConsumersAsync(topic, "group").get()).containsExactly("b");
        assertThat(resources.listSubscriptionsAsync(topic).get()).containsExactly("group");

        resources.unregisterConsumerAsync(topic, "group", "b").get();
        resources.removeEmptySubscriptionParentsAsync(topic, "group").get();
        assertThat(store.get(path + "/consumers").get()).isEmpty();
        assertThat(store.get(path).get()).isEmpty();
        assertThat(resources.listSubscriptionsAsync(topic).get()).isEmpty();
        resources.removeEmptySubscriptionParentsAsync(topic, "group").get();
    }

    @Test(dataProvider = "memoryAndDistributedImpl")
    public void testCleanUpKeepsSubscriptionRecords(String provider, Supplier<String> urlSupplier) throws Exception {
        @Cleanup
        MetadataStoreExtended store = MetadataStoreExtended.create(urlSupplier.get(),
                MetadataStoreConfig.builder().build());
        ScalableTopicResources resources = new ScalableTopicResources(store, 30);
        TopicName topic = newTopic();
        resources.createSubscriptionAsync(topic, "stream", SubscriptionType.STREAM).get();
        resources.createSubscriptionAsync(topic, "group/consumers", SubscriptionType.STREAM).get();
        for (String name : new String[]{"stream", "group"}) {
            resources.registerConsumerAsync(topic, name, "a").get();
            resources.unregisterConsumerAsync(topic, name, "a").get();
            resources.removeEmptySubscriptionParentsAsync(topic, name).get();
        }
        assertThat(store.get(resources.subscriptionPath(topic, "stream") + "/consumers").get()).isEmpty();
        assertThat(resources.getSubscriptionAsync(topic, "stream").get().orElseThrow().type())
                .isEqualTo(SubscriptionType.STREAM);
        assertThat(resources.getSubscriptionAsync(topic, "group/consumers").get().orElseThrow().type())
                .isEqualTo(SubscriptionType.STREAM);
    }

    /**
     * Subscription names are escaped in the paths, so the records of subscriptions named {@code parent/child} and
     * {@code parent/consumers} are siblings of the record of {@code parent}, not under it. Deleting {@code parent}
     * deletes only its own records.
     */
    @Test(dataProvider = "memoryAndDistributedImpl")
    public void testDeleteSubscriptionKeepsSubscriptionsWithSlashInTheName(String provider,
                                                                           Supplier<String> urlSupplier)
            throws Exception {
        @Cleanup
        MetadataStoreExtended store = MetadataStoreExtended.create(urlSupplier.get(),
                MetadataStoreConfig.builder().build());
        ScalableTopicResources resources = new ScalableTopicResources(store, 30);
        TopicName topic = newTopic();
        resources.createSubscriptionAsync(topic, "parent", SubscriptionType.STREAM).get();
        resources.registerConsumerAsync(topic, "parent", "c1").get();
        resources.createSubscriptionAsync(topic, "parent/consumers", SubscriptionType.STREAM).get();
        resources.createSubscriptionAsync(topic, "parent/child", SubscriptionType.STREAM).get();
        resources.registerConsumerAsync(topic, "parent/child", "c2").get();
        assertThat(resources.listSubscriptionsAsync(topic).get())
                .containsExactlyInAnyOrder("parent", "parent/consumers", "parent/child");

        resources.deleteSubscriptionAsync(topic, "parent").get();

        assertThat(resources.subscriptionExistsAsync(topic, "parent").get()).isFalse();
        assertThat(resources.listConsumersAsync(topic, "parent").get()).isEmpty();
        assertThat(resources.listSubscriptionsAsync(topic).get())
                .containsExactlyInAnyOrder("parent/consumers", "parent/child");
        assertThat(resources.listConsumersAsync(topic, "parent/child").get()).containsExactly("c2");
        assertThat(resources.listConsumersAsync(topic, "parent/consumers").get()).isEmpty();
    }

    /** Subscription and consumer names are listed exactly as they were created. */
    @Test(dataProvider = "memoryAndDistributedImpl")
    public void testSubscriptionAndConsumerNamesRoundTrip(String provider, Supplier<String> urlSupplier)
            throws Exception {
        @Cleanup
        MetadataStoreExtended store = MetadataStoreExtended.create(urlSupplier.get(),
                MetadataStoreConfig.builder().build());
        ScalableTopicResources resources = new ScalableTopicResources(store, 30);
        TopicName topic = newTopic();
        List<String> names = List.of("a/b", "a b", "a+b", "x%20y", "café", "s:t", ".", "..", "{id}");
        for (String name : names) {
            resources.createSubscriptionAsync(topic, name, SubscriptionType.STREAM).get();
        }
        for (String name : names) {
            resources.registerConsumerAsync(topic, "a/b", name).get();
        }

        assertThat(resources.listSubscriptionsAsync(topic).get()).containsExactlyInAnyOrderElementsOf(names);
        assertThat(resources.listConsumersAsync(topic, "a/b").get()).containsExactlyInAnyOrderElementsOf(names);
        // Each name is one record under the subscriptions record: a "/" doesn't create a nested one
        assertThat(store.getChildren(resources.topicPath(topic) + "/subscriptions").get())
                .containsExactlyInAnyOrder("a%2Fb", "a+b", "a%2Bb", "x%2520y", "caf%C3%A9", "s%3At", "%2E",
                        "%2E%2E", "%7Bid%7D");

        resources.unregisterConsumerAsync(topic, "a/b", "a b").get();
        resources.deleteSubscriptionAsync(topic, "a+b").get();
        assertThat(resources.listConsumersAsync(topic, "a/b").get()).doesNotContain("a b").contains("a+b");
        assertThat(resources.listSubscriptionsAsync(topic).get()).doesNotContain("a+b").contains("a b");
    }

    /**
     * A record written before the names were encoded may not be valid percent-encoding. It is listed under its raw
     * name and doesn't fail the listing, which the controller runs when it takes over the topic.
     */
    @Test(dataProvider = "memoryAndDistributedImpl")
    public void testListingKeepsNamesThatAreNotPercentEncoded(String provider, Supplier<String> urlSupplier)
            throws Exception {
        @Cleanup
        MetadataStoreExtended store = MetadataStoreExtended.create(urlSupplier.get(),
                MetadataStoreConfig.builder().build());
        ScalableTopicResources resources = new ScalableTopicResources(store, 30);
        TopicName topic = newTopic();
        resources.createSubscriptionAsync(topic, "x%20y", SubscriptionType.STREAM).get();
        String legacyPath = resources.topicPath(topic) + "/subscriptions/100%off";
        store.put(legacyPath, new byte[0], Optional.empty()).get();
        store.put(legacyPath + "/consumers/c%zz", new byte[0], Optional.empty()).get();
        resources.registerConsumerAsync(topic, "x%20y", "c%zz").get();

        assertThat(resources.listSubscriptionsAsync(topic).get()).containsExactlyInAnyOrder("x%20y", "100%off");
        assertThat(resources.listConsumersAsync(topic, "x%20y").get()).containsExactly("c%zz");
        // The controller then lists the consumers of each subscription: the raw name addresses another path, which
        // has none, and the listing doesn't fail either
        assertThat(resources.listConsumersAsync(topic, "100%off").get()).isEmpty();
    }
}
