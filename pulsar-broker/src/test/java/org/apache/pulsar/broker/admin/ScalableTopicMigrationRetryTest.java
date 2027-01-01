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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.pulsar.broker.testcontext.PulsarTestContext;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerConsumerBase;
import org.apache.pulsar.client.api.PulsarClientException.TopicTerminatedException;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Option;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.metadata.impl.LocalMemoryMetadataStore;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * A PIP-475 migration of a regular topic to a scalable topic that is interrupted after it made the topic scalable,
 * before all the old topics are terminated: it must be possible to finish it, or v4 producers could go on writing to
 * the old topics.
 */
@Test(groups = "broker-admin")
public class ScalableTopicMigrationRetryTest extends ProducerConsumerBase {

    private FaultyMetadataStore store;

    /** Injects a fault into the next put on a path. */
    private static class FaultyMetadataStore extends LocalMemoryMetadataStore {
        /** The value isn't stored, and the put fails. */
        private final Set<String> failNextPut = ConcurrentHashMap.newKeySet();
        /** The value is stored, but the response is lost, and the store sends the same put again. */
        private final Set<String> resendNextPut = ConcurrentHashMap.newKeySet();
        /** The put is sent once the future completes. */
        private final Map<String, CompletableFuture<Void>> holdNextPut = new ConcurrentHashMap<>();

        FaultyMetadataStore() throws MetadataStoreException {
            super("memory:local", MetadataStoreConfig.builder().build());
        }

        @Override
        public CompletableFuture<Stat> storePut(String path, byte[] data, Optional<Long> optExpectedVersion,
                                                Set<Option> opts) {
            if (failNextPut.remove(path)) {
                return CompletableFuture.failedFuture(new MetadataStoreException("Injected failure"));
            }
            CompletableFuture<Void> hold = holdNextPut.remove(path);
            if (hold != null) {
                return hold.thenCompose(__ -> super.storePut(path, data, optExpectedVersion, opts));
            }
            CompletableFuture<Stat> put = super.storePut(path, data, optExpectedVersion, opts);
            return resendNextPut.remove(path)
                    ? put.thenCompose(__ -> super.storePut(path, data, optExpectedVersion, opts))
                    : put;
        }
    }

    @BeforeClass(alwaysRun = true)
    @Override
    protected void setup() throws Exception {
        store = new FaultyMetadataStore();
        super.internalSetup();
        super.producerBaseSetup();
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
        store.close();
    }

    @Override
    protected void configureMetadataStores(PulsarTestContext.Builder builder) {
        builder.localMetadataStore(store).configurationMetadataStore(store);
    }

    @DataProvider
    public static Object[][] interruptedMigrations() {
        // Whether the topic is partitioned, and whether the old topic is reloaded before the retry
        return new Object[][] {{false, false}, {false, true}, {true, false}, {true, true}};
    }

    /** A migration that failed to terminate an old topic, for a partitioned topic only one of them, is retried. */
    @Test(dataProvider = "interruptedMigrations")
    public void testRetryTerminatesTheOldTopicsLeftOpen(boolean partitioned, boolean reloaded) throws Exception {
        String name = newName();
        String openTopic = createRegularTopic(name, partitioned);
        @Cleanup
        Producer<byte[]> v4Producer = pulsarClient.newProducer().topic(openTopic).create();
        v4Producer.send(new byte[1]);

        migrateWithFailingTermination(name, openTopic);
        if (reloaded) {
            admin.topics().unload(openTopic);
            v4Producer.send(new byte[1]);
        }

        // Also without force, although a v4 producer is connected: the topic can't become a regular one again.
        admin.scalableTopics().migrateToScalable(name, false);

        assertTerminated(openTopic, v4Producer);
        if (partitioned) {
            assertTerminated(TopicName.get(openTopic).getPartitionedTopicName() + "-partition-0", null);
        }
        // Nothing is left to do for another migration.
        assertThatThrownBy(() -> admin.scalableTopics().migrateToScalable(name, false))
                .isInstanceOf(PulsarAdminException.ConflictException.class);
    }

    /** An old topic that is gone can't be terminated, which must not keep a retry from finishing the migration. */
    @Test
    public void testRetrySkipsAnOldTopicThatIsGone() throws Exception {
        String name = newName();
        String openTopic = createRegularTopic(name, true);
        migrateWithFailingTermination(name, openTopic);
        admin.topics().delete("persistent://" + name + "-partition-0", true);

        admin.scalableTopics().migrateToScalable(name, false);

        assertTerminated(openTopic, null);
        assertThatThrownBy(() -> admin.scalableTopics().migrateToScalable(name, false))
                .isInstanceOf(PulsarAdminException.ConflictException.class);
    }

    /**
     * When the metadata store loses the connection before the response to the create of the scalable topic, it sends
     * the create again, which conflicts with the first one. That is no other scalable topic, so the migration goes on.
     */
    @Test
    public void testMigrationWhoseMetadataCreateIsResent() throws Exception {
        String name = newName();
        String topic = createRegularTopic(name, false);
        @Cleanup
        Producer<byte[]> v4Producer = pulsarClient.newProducer().topic(topic).create();

        store.resendNextPut.add(scalableTopicPath(name));
        admin.scalableTopics().migrateToScalable(name, true);

        assertThat(store.resendNextPut).isEmpty();
        assertTerminated(topic, v4Producer);
    }

    @DataProvider
    public static Object[][] terminationFails() {
        return new Object[][] {{false}, {true}};
    }

    /**
     * A partition that is added while the migration runs is in no segment of the scalable topic. It must be terminated
     * like the other ones, by a retry if the migration failed to do it.
     */
    @Test(dataProvider = "terminationFails")
    public void testPartitionAddedDuringTheMigrationIsTerminated(boolean terminationFails) throws Exception {
        String name = newName();
        createRegularTopic(name, true);
        CompletableFuture<Void> hold = new CompletableFuture<>();
        store.holdNextPut.put(scalableTopicPath(name), hold);
        CompletableFuture<Void> migration = admin.scalableTopics().migrateToScalableAsync(name, true);
        Awaitility.await().until(store.holdNextPut::isEmpty);

        admin.topics().updatePartitionedTopic("persistent://" + name, 3);
        String addedTopic = "persistent://" + name + "-partition-2";
        @Cleanup
        Producer<byte[]> v4Producer = pulsarClient.newProducer().topic(addedTopic).create();
        if (terminationFails) {
            store.failNextPut.add(managedLedgerPath(addedTopic));
        }
        hold.complete(null);

        if (terminationFails) {
            assertThatThrownBy(() -> migration.get(30, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(PulsarAdminException.ServerSideErrorException.class);
            assertThat(store.failNextPut).isEmpty();
            admin.scalableTopics().migrateToScalable(name, false);
        } else {
            migration.get(30, TimeUnit.SECONDS);
        }

        assertThat(admin.scalableTopics().getMetadata("topic://" + name).getSegments().values())
                .noneMatch(segment -> addedTopic.equals(segment.getLegacyTopicName()));
        assertTerminated(addedTopic, v4Producer);
        assertTerminated("persistent://" + name + "-partition-0", null);
        assertThatThrownBy(() -> admin.scalableTopics().migrateToScalable(name, false))
                .isInstanceOf(PulsarAdminException.ConflictException.class);
    }

    /** A regular topic is not the old topic of a scalable topic of the same name that was not migrated from it. */
    @Test
    public void testRegularTopicBesideACreatedScalableTopicStaysOpen() throws Exception {
        String name = newName();
        String topic = createRegularTopic(name, true);
        @Cleanup
        Producer<byte[]> v4Producer = pulsarClient.newProducer().topic(topic).create();
        admin.scalableTopics().createScalableTopic("topic://" + name, 1);

        assertThatThrownBy(() -> admin.scalableTopics().migrateToScalable(name, true))
                .isInstanceOf(PulsarAdminException.ConflictException.class);

        v4Producer.send(new byte[1]);
    }

    /** The path of the metadata of the scalable topic. */
    private String scalableTopicPath(String name) {
        return pulsar.getPulsarResources().getScalableTopicResources().topicPath(TopicName.get("topic://" + name));
    }

    /** The path of the metadata of the managed ledger of a regular topic. */
    private static String managedLedgerPath(String topic) {
        return "/managed-ledgers/" + TopicName.get(topic).getPersistenceNamingEncoding();
    }

    /** A new topic name without a domain, for the regular topic and its scalable topic. */
    private static String newName() {
        return "my-property/my-ns/migrate-" + UUID.randomUUID();
    }

    /** Create a regular topic, and return its name, or that of its last partition if it is partitioned. */
    private String createRegularTopic(String name, boolean partitioned) throws Exception {
        String topic = "persistent://" + name;
        if (!partitioned) {
            admin.topics().createNonPartitionedTopic(topic);
            return topic;
        }
        admin.topics().createPartitionedTopic(topic, 2);
        return topic + "-partition-1";
    }

    /** Migrate the topic, but fail to store the termination of its old topic {@code openTopic}. */
    private void migrateWithFailingTermination(String name, String openTopic) throws Exception {
        // Load the topic, so that the next update of its managed ledger is the termination.
        admin.topics().getStats(openTopic);
        store.failNextPut.add(managedLedgerPath(openTopic));
        assertThatThrownBy(() -> admin.scalableTopics().migrateToScalable(name, true))
                .isInstanceOf(PulsarAdminException.ServerSideErrorException.class);
        assertThat(store.failNextPut).isEmpty();
        // The topic is scalable nevertheless.
        assertThat(admin.scalableTopics().getMetadata("topic://" + name).getSegments().values())
                .anyMatch(segment -> openTopic.equals(segment.getLegacyTopicName()));
    }

    /** Assert that v4 producers can't write to the topic, also after it is reloaded. */
    private void assertTerminated(String topic, Producer<byte[]> connectedProducer) throws Exception {
        if (connectedProducer != null) {
            assertThatThrownBy(() -> connectedProducer.send(new byte[1]))
                    .isInstanceOf(TopicTerminatedException.class);
        }
        admin.topics().unload(topic);
        assertThatThrownBy(() -> pulsarClient.newProducer().topic(topic).create())
                .isInstanceOf(TopicTerminatedException.class);
    }
}
