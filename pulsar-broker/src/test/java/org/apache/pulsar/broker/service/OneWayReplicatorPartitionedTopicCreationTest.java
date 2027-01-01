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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import com.google.common.collect.Sets;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.util.Collections;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.common.policies.data.TenantInfoImpl;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * Creates partitioned topics in a namespace that is replicated to a working cluster and to one that never answers.
 */
@Test(groups = "broker-replication")
public class OneWayReplicatorPartitionedTopicCreationTest extends OneWayReplicatorTestBase {

    private static final String HANGING_CLUSTER = "r3";

    private ServerSocket hangingServer;
    private String namespace;

    @Override
    @BeforeClass(alwaysRun = true, timeOut = 300000)
    public void setup() throws Exception {
        super.setup();
        // The OS accepts the connections, but nothing reads the requests.
        hangingServer = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        String hangingAddress = "127.0.0.1:" + hangingServer.getLocalPort();
        admin1.clusters().createCluster(HANGING_CLUSTER, ClusterData.builder()
                .serviceUrl("http://" + hangingAddress)
                .brokerServiceUrl("pulsar://" + hangingAddress)
                .build());
        admin1.tenants().updateTenant(defaultTenant, new TenantInfoImpl(Collections.emptySet(),
                Sets.newHashSet(cluster1, cluster2, HANGING_CLUSTER)));
        namespace = BrokerTestUtil.newUniqueName(defaultTenant + "/ns");
        admin1.namespaces().createNamespace(namespace, Sets.newHashSet(cluster1, cluster2, HANGING_CLUSTER));
        admin2.namespaces().createNamespace(namespace);
        // The time the broker waits for the remote clusters.
        pulsar1.getConfig().setMetadataStoreOperationTimeoutSeconds(5);
    }

    @Override
    @AfterClass(alwaysRun = true, timeOut = 300000)
    public void cleanup() throws Exception {
        try {
            super.cleanup();
        } finally {
            if (hangingServer != null) {
                hangingServer.close();
                hangingServer = null;
            }
        }
    }

    @Test(timeOut = 120000)
    public void testConflictIsReportedWhenAnotherClusterDoesNotAnswer() throws Exception {
        String topicName = BrokerTestUtil.newUniqueName("persistent://" + namespace + "/tp_");
        admin2.topics().createPartitionedTopic(topicName, 4);

        assertThatThrownBy(() -> admin1.topics().createPartitionedTopic(topicName, 2))
                .isInstanceOf(PulsarAdminException.PreconditionFailedException.class)
                .hasMessageContaining("with different partitions 4 on the remote cluster " + cluster2)
                .hasMessageContaining("The topic has been created on the local cluster only");

        assertThat(admin1.topics().getPartitionedTopicMetadata(topicName).partitions).isEqualTo(2);
        assertThat(admin2.topics().getPartitionedTopicMetadata(topicName).partitions).isEqualTo(4);
    }

    @Test(timeOut = 120000)
    public void testCreationSucceedsWhenAClusterDoesNotAnswer() throws Exception {
        String topicName = BrokerTestUtil.newUniqueName("persistent://" + namespace + "/tp_");

        admin1.topics().createPartitionedTopic(topicName, 2);

        assertThat(admin1.topics().getPartitionedTopicMetadata(topicName).partitions).isEqualTo(2);
        assertThat(admin2.topics().getPartitionedTopicMetadata(topicName).partitions).isEqualTo(2);
    }
}
