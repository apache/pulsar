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

import static org.testng.Assert.assertEquals;
import io.opentelemetry.api.OpenTelemetry;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

@Test(groups = "broker-replication")
public class ReplicationCursorOfRemovedClusterTest extends OneWayReplicatorTestBase {

    @Override
    @BeforeMethod(alwaysRun = true, timeOut = 300000)
    public void setup() throws Exception {
        super.setup();
    }

    @Override
    @AfterMethod(alwaysRun = true, timeOut = 300000)
    public void cleanup() throws Exception {
        super.cleanup();
    }

    /** The next deletion of a replication cursor fails, as after a lost connection to ZooKeeper. */
    private final AtomicBoolean failNextDeletion = new AtomicBoolean();

    @Override
    protected void startBrokers() throws Exception {
        super.startBrokers();
        pulsar1.close();
        pulsar1 = new PulsarService(config1) {
            @Override
            public MetadataStoreExtended createLocalMetadataStore(PulsarMetadataEventSynchronizer synchronizer,
                    OpenTelemetry openTelemetry) throws MetadataStoreException, PulsarServerException {
                MetadataStoreExtended store = super.createLocalMetadataStore(synchronizer, openTelemetry);
                return (MetadataStoreExtended) Proxy.newProxyInstance(getClass().getClassLoader(),
                        new Class<?>[]{MetadataStoreExtended.class}, (proxy, method, args) -> {
                            if (method.getName().equals("delete") && ((String) args[0]).endsWith("/pulsar.repl.r2")
                                    && failNextDeletion.compareAndSet(true, false)) {
                                return CompletableFuture.failedFuture(new MetadataStoreException("injected"));
                            }
                            try {
                                return method.invoke(store, args);
                            } catch (InvocationTargetException e) {
                                throw e.getCause();
                            }
                        });
            }
        };
        pulsar1.start();
        broker1 = pulsar1.getBrokerService();
        url1 = URI.create(pulsar1.getWebServiceAddress()).toURL();
        urlTls1 = URI.create(pulsar1.getWebServiceAddressTls()).toURL();
    }

    private String createTopic() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://" + replicatedNamespace + "/tp");
        admin1.topics().createNonPartitionedTopic(topic);
        waitReplicatorStarted(topic);
        return topic;
    }

    private PersistentTopic source(String topic) throws Exception {
        return (PersistentTopic) broker1.getTopicIfExists(topic).get().get();
    }

    private List<String> cursors(String topic) throws Exception {
        List<String> cursors = new ArrayList<>();
        source(topic).getManagedLedger().getCursors().forEach(cursor -> cursors.add(cursor.getName()));
        return cursors;
    }

    @Test(timeOut = 120000)
    public void cursorOfConfiguredClusterIsKept() throws Exception {
        String topic = createTopic();
        source(topic).checkReplication().get();
        String expectedCursor = pulsar1.getConfiguration().getReplicatorPrefix() + "." + cluster2;
        assertEquals(cursors(topic), Collections.singletonList(expectedCursor));
    }

    @Test(timeOut = 120000)
    public void metadataOfTheClusterIsDeletedFirst() throws Exception {
        String topic = createTopic();
        admin1.clusters().deleteCluster(cluster2);
        TimeUnit.SECONDS.sleep(3);
        admin1.namespaces().setNamespaceReplicationClusters(replicatedNamespace, Collections.singleton(cluster1), true);
        TimeUnit.SECONDS.sleep(3);
        source(topic).checkReplication().get();
        assertEquals(cursors(topic), Collections.emptyList());
    }

    @Test(timeOut = 120000)
    public void deletionOfTheCursorFailsOnce() throws Exception {
        String topic = createTopic();
        failNextDeletion.set(true);
        admin1.topics().setReplicationClusters(topic, Arrays.asList(cluster1));
        TimeUnit.SECONDS.sleep(3);
        // The broker does this itself 60 seconds after the failure.
        source(topic).checkReplication().get();
        assertEquals(cursors(topic), Collections.emptyList());
    }

}
