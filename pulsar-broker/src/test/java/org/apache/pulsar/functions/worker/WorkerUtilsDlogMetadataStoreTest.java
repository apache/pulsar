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
package org.apache.pulsar.functions.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.util.concurrent.ThreadLocalRandom;
import lombok.Cleanup;
import org.apache.distributedlog.ZooKeeperClient;
import org.apache.distributedlog.ZooKeeperClientBuilder;
import org.apache.distributedlog.api.namespace.Namespace;
import org.apache.distributedlog.api.namespace.NamespaceBuilder;
import org.apache.distributedlog.impl.metadata.BKDLConfig;
import org.apache.pulsar.common.conf.InternalConfigurationData;
import org.apache.pulsar.metadata.TestZKServer;
import org.apache.pulsar.metadata.bookkeeper.BKCluster;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

@Test(groups = "functions-worker")
public class WorkerUtilsDlogMetadataStoreTest {
    private TestZKServer zkServer;
    private BKCluster bkCluster;
    private String zkServers;

    @BeforeClass
    void setup() throws Exception {
        zkServer = new TestZKServer();
        zkServers = zkServer.getConnectionString();
        // The metadata store is rooted at /ledgers, so the BookKeeper clients using the metadata-store driver
        // store the ledger metadata under /ledgers/ledgers.
        bkCluster = BKCluster.builder()
                .metadataServiceUri("zk:" + zkServers + "/ledgers")
                .numBookies(1)
                .build();
    }

    @AfterClass(alwaysRun = true)
    void cleanup() throws Exception {
        if (bkCluster != null) {
            bkCluster.close();
            bkCluster = null;
        }
        if (zkServer != null) {
            zkServer.close();
            zkServer = null;
        }
    }

    @Test
    public void testInitializeDlogNamespaceWithMetadataStoreUri() throws Exception {
        String metadataServiceUri = "metadata-store:zk:" + zkServers + "/ledgers";
        InternalConfigurationData internalConf = new InternalConfigurationData(
                "zk:" + zkServers, null, "/ledgers", metadataServiceUri, null);

        URI dlogUri = WorkerUtils.initializeDlogNamespace(internalConf);

        assertThat(dlogUri).isEqualTo(URI.create("distributedlog://" + zkServers + "/ledgers/pulsar/functions"));
        @Cleanup
        ZooKeeperClient zkc = ZooKeeperClientBuilder.newBuilder()
                .zkServers(zkServers)
                .sessionTimeoutMs(20000)
                .zkAclId(null)
                .build();
        BKDLConfig bkdlConfig = BKDLConfig.resolveDLConfig(zkc, dlogUri);
        assertThat(bkdlConfig.getBkZkServersForWriter()).isEqualTo(zkServers);
        assertThat(bkdlConfig.getBkLedgersPath()).isEqualTo("/ledgers/ledgers");

        WorkerConfig workerConfig = new WorkerConfig();
        workerConfig.setNumFunctionPackageReplicas(1);
        Namespace namespace = NamespaceBuilder.newBuilder()
                .conf(WorkerUtils.getDlogConf(workerConfig))
                .clientId("function-worker-metadata-store-test")
                .uri(dlogUri)
                .build();
        try {
            byte[] data = new byte[1024];
            ThreadLocalRandom.current().nextBytes(data);
            WorkerUtils.uploadToBookKeeper(namespace, new ByteArrayInputStream(data), "tenant/ns/fn/metadata-store");
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            WorkerUtils.downloadFromBookkeeper(namespace, out, "tenant/ns/fn/metadata-store");
            assertThat(out.toByteArray()).isEqualTo(data);
        } finally {
            namespace.close();
        }
    }

    @Test
    public void testInitializeDlogNamespaceRejectsNonZooKeeperMetadataStoreUri() {
        String metadataServiceUri = "metadata-store:oxia://oxia-server:6648/bookkeeper";
        InternalConfigurationData internalConf = new InternalConfigurationData(
                "zk:" + zkServers, null, "/ledgers", metadataServiceUri, null);

        assertThatThrownBy(() -> WorkerUtils.initializeDlogNamespace(internalConf))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(metadataServiceUri)
                .hasMessageContaining("ZooKeeper");
    }
}
