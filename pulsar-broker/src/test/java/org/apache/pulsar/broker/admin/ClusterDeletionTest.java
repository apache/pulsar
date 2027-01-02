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
import java.util.Set;
import org.apache.pulsar.broker.testcontext.PulsarTestContext;
import org.apache.pulsar.client.admin.Clusters;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.common.policies.data.ClusterPolicies.ClusterUrl;
import org.apache.pulsar.common.policies.data.FailureDomain;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker-admin")
public class ClusterDeletionTest {

    @DataProvider
    public Object[][] separateConfigurationStore() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "separateConfigurationStore")
    public void testDeleteClusterWithMigrationState(boolean separateConfigurationStore) throws Exception {
        try (PulsarTestContext context = PulsarTestContext.builder()
                .withMockZookeeper(separateConfigurationStore)
                .configCustomizer(conf -> {
                    conf.setMetadataStoreUrl("zk:localhost:2181");
                    if (separateConfigurationStore) {
                        conf.setConfigurationMetadataStoreUrl("zk:localhost:3181");
                    }
                }).build()) {
            Clusters clusters = context.getPulsarService().getAdminClient().clusters();
            String cluster = "cluster-to-delete";
            clusters.createCluster(cluster, ClusterData.builder().build());
            clusters.createFailureDomain(cluster, "domain", FailureDomain.builder().brokers(Set.of("b1")).build());
            clusters.updateClusterMigration(cluster, false, new ClusterUrl());

            clusters.deleteCluster(cluster);
            assertThat(clusters.getClusters()).doesNotContain(cluster);

            clusters.createCluster(cluster, ClusterData.builder().build());
            assertThat(clusters.getFailureDomains(cluster)).isEmpty();
            assertThatThrownBy(() -> clusters.getClusterMigration(cluster))
                    .isInstanceOf(PulsarAdminException.NotFoundException.class);
        }
    }
}
