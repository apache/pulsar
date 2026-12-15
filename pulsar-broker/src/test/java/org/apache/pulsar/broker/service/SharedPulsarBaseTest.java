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
package org.apache.pulsar.broker.service;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import lombok.extern.slf4j.Slf4j;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.namespace.LookupOptions;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.protocol.schema.SchemaStorage;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.BeforeMethod;

/**
 * Base class for tests that share a single {@link SharedPulsarCluster} singleton across all test classes.
 *
 * <p>Each test method gets its own unique namespace (created in {@link #setupSharedTest()} and
 * force-deleted in {@link #cleanupSharedTest()}), providing full isolation without the overhead
 * of starting a new broker per test.
 *
 * <p>Subclasses get access to {@link #admin} and {@link #pulsarClient} (initialized once per class)
 * and can use {@link #newTopicName()} to generate unique topic names within the test namespace.
 */
@Slf4j
public abstract class SharedPulsarBaseTest {

    private PulsarService pulsar;
    protected PulsarAdmin admin;
    protected PulsarClient pulsarClient;

    private final List<String> namespaces = new ArrayList<>();

    /**
     * Returns the unique namespace assigned to the current test method.
     */
    protected String getNamespace() {
        return namespaces.get(0);
    }

    /**
     * Returns the broker service URL (pulsar://...) for creating dedicated PulsarClient instances.
     */
    protected String getBrokerServiceUrl() {
        return pulsar.getBrokerServiceUrl();
    }

    /**
     * Returns the web service URL (http://...) for HTTP-based lookups and admin operations.
     */
    protected String getWebServiceUrl() {
        return pulsar.getWebServiceAddress();
    }

    /**
     * Creates a new PulsarClient connected to the shared cluster. The caller is responsible for closing it.
     */
    protected PulsarClient newPulsarClient() throws PulsarClientException {
        return PulsarClient.builder().serviceUrl(pulsar.getBrokerServiceUrl()).build();
    }

    /**
     * The shared {@link PulsarService}, for tests that need broker-internal accessors.
     */
    protected PulsarService getPulsar() {
        return pulsar;
    }

    /**
     * Returns the shared broker's {@link ServiceConfiguration} for runtime config inspection or changes.
     */
    protected ServiceConfiguration getConfig() {
        return pulsar.getConfig();
    }

    /**
     * Returns the shared broker's {@link SchemaStorage} instance.
     */
    protected SchemaStorage getSchemaStorage() {
        return pulsar.getSchemaStorage();
    }

    /**
     * Returns the topic reference for an already-loaded topic, if present.
     */
    protected Optional<Topic> getTopicReference(String topic) {
        return pulsar.getBrokerService().getTopicReference(topic);
    }

    /**
     * Looks up a topic by name, optionally creating it if it doesn't exist.
     */
    protected CompletableFuture<Optional<Topic>> getTopic(String topic, boolean createIfMissing) {
        return acquireBundleOwnership(topic)
                .thenCompose(__ -> pulsar.getBrokerService().getTopic(topic, createIfMissing));
    }

    /**
     * Returns the topic if it exists in the broker, loading it from storage if necessary.
     */
    protected CompletableFuture<Optional<Topic>> getTopicIfExists(String topic) {
        return acquireBundleOwnership(topic)
                .thenCompose(__ -> pulsar.getBrokerService().getTopicIfExists(topic));
    }

    /**
     * Makes the broker own the topic's bundle, as the lookup of a client does before it loads a topic: the broker
     * rejects the load of a topic whose bundle it does not own. A failed lookup is ignored, so the load reports the
     * error.
     */
    private CompletableFuture<Void> acquireBundleOwnership(String topic) {
        CompletableFuture<?> lookup;
        try {
            lookup = pulsar.getNamespaceService().getBrokerServiceUrlAsync(TopicName.get(topic),
                    LookupOptions.builder().build());
        } catch (RuntimeException e) {
            lookup = CompletableFuture.completedFuture(null);
        }
        return lookup.handle((__, ___) -> null);
    }

    /**
     * Initializes the shared cluster singleton and sets up {@link #admin} and {@link #pulsarClient}.
     * Called once per test class.
     */
    @BeforeClass(alwaysRun = true)
    public void setupSharedCluster() throws Exception {
        SharedPulsarCluster cluster = SharedPulsarCluster.get();
        pulsar = cluster.getPulsarService();
        admin = cluster.getAdmin();
        pulsarClient = cluster.getClient();
    }

    /**
     * Creates a unique namespace for the current test method. The namespace is automatically
     * cleaned up in {@link #cleanupSharedTest()}.
     */
    @BeforeMethod(alwaysRun = true)
    public void setupSharedTest() throws Exception {
        createNewNamespace();
    }

    /**
     * Force-deletes all namespaces created during the test method.
     */
    @AfterMethod(alwaysRun = true)
    public void cleanupSharedTest() throws Exception {
        for (String ns : namespaces) {
            try {
                admin.namespaces().deleteNamespace(ns, true);
                log.info("Deleted test namespace: {}", ns);
            } catch (Exception e) {
                log.warn("Failed to delete namespace {}: {}", ns, e.getMessage());
            }
        }
        namespaces.clear();
    }

    /**
     * Creates a new namespace under the shared tenant and registers it for automatic cleanup.
     */
    protected String createNewNamespace() throws Exception {
        String nsName = "test-" + UUID.randomUUID().toString().substring(0, 8);
        String ns = SharedPulsarCluster.TENANT_NAME + "/" + nsName;
        admin.namespaces().createNamespace(ns, Set.of(SharedPulsarCluster.CLUSTER_NAME));
        namespaces.add(ns);
        log.info("Created test namespace: {}", ns);
        return ns;
    }

    /**
     * Generates a unique persistent topic name within the current test namespace.
     */
    protected String newTopicName() {
        return "persistent://" + getNamespace() + "/topic-" + UUID.randomUUID().toString().substring(0, 8);
    }
}
