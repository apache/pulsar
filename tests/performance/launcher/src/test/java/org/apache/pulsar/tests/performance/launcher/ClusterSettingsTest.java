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
package org.apache.pulsar.tests.performance.launcher;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import java.util.Map;
import org.testng.annotations.Test;

public class ClusterSettingsTest {
    private final ObjectMapper mapper = new ObjectMapper(new YAMLFactory());

    @Test
    public void readsTheReplicasAndTheEnvironmentOfEachComponent() throws Exception {
        ClusterSettings settings = ClusterSettings.read(mapper, mapper.readTree("""
                brokers:
                  replicas: 2
                  env:
                    brokerDeduplicationEnabled: "true"
                    managedLedgerMaxEntriesPerLedger: 100000000
                bookies:
                  replicas: 3
                """));

        assertThat(settings.brokers().replicas()).isEqualTo(2);
        assertThat(settings.brokers().env()).containsEntry("brokerDeduplicationEnabled", "true")
                .containsEntry("managedLedgerMaxEntriesPerLedger", "100000000");
        assertThat(settings.bookies().replicas()).isEqualTo(3);
        assertThat(settings.bookies().env()).isEmpty();
        assertThat(settings.bookies().journalTmpfs()).isNull();
        assertThat(settings.bookies().containerEnv()).isEmpty();
        assertThat(settings.bookies().journalTmpfsMount()).isEmpty();
    }

    @Test
    public void bootstrapsTheWorkloadsFromTheFirstOrEveryBroker() throws Exception {
        ClusterSettings first = ClusterSettings.read(mapper, mapper.readTree("""
                brokers:
                  replicas: 3
                bookies:
                  replicas: 1
                """));
        assertThat(first.allBrokersBootstrap()).isFalse();
        assertThat(first.serviceUrl("iot-1")).isEqualTo("pulsar://iot-1-pulsar-broker-0:6650");

        ClusterSettings all = ClusterSettings.read(mapper, mapper.readTree("""
                brokers:
                  replicas: 3
                  bootstrap: all
                bookies:
                  replicas: 1
                """));
        assertThat(all.serviceUrl("iot-1")).isEqualTo("pulsar://iot-1-pulsar-broker-0:6650,"
                + "iot-1-pulsar-broker-1:6650,iot-1-pulsar-broker-2:6650");

        assertThatThrownBy(() -> ClusterSettings.read(mapper, mapper.readTree("""
                brokers:
                  replicas: 1
                  bootstrap: some
                bookies:
                  replicas: 1
                """))).hasMessageContaining("cluster.brokers.bootstrap must be first or all");
    }

    @Test
    public void putsTheBookiesJournalsOnATmpfs() throws Exception {
        ClusterSettings settings = ClusterSettings.read(mapper, mapper.readTree("""
                brokers:
                  replicas: 1
                bookies:
                  replicas: 3
                  env:
                    journalMaxSizeMB: "8192"
                    gcWaitTime: "86400000"
                  journalTmpfs: 2g
                """));

        assertThat(settings.bookies().journalTmpfs()).isEqualTo("2g");
        assertThat(settings.bookies().journalTmpfsMount()).containsExactly(
                entry(ClusterSettings.TMPFS_JOURNAL_DIRECTORY, "rw,size=2g,mode=1777"));
        // The tmpfs journal's settings replace the scenario's
        assertThat(settings.bookies().containerEnv()).containsEntry("journalMaxSizeMB", "256")
                .containsEntry("journalMaxBackups", "0")
                .containsEntry("journalDirectory", ClusterSettings.TMPFS_JOURNAL_DIRECTORY)
                .containsEntry("gcWaitTime", "86400000");
        assertThat(settings.bookies().env()).containsEntry("journalMaxSizeMB", "8192");
    }

    @Test
    public void rejectsAnInvalidJournalTmpfs() throws Exception {
        assertThatThrownBy(() -> ClusterSettings.read(mapper, mapper.readTree("brokers: {replicas: 1}\n"
                + "bookies: {replicas: 3, journalTmpfs: 2 GB}"))).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("cluster.bookies.journalTmpfs must be the size of the tmpfs");
        assertThatThrownBy(() -> ClusterSettings.read(mapper, mapper.readTree("brokers: {replicas: 1}\n"
                + "bookies: {replicas: 3, journalTmpfs: [2g]}"))).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("cluster.bookies.journalTmpfs must be the size of the tmpfs");
        assertThatThrownBy(() -> ClusterSettings.read(mapper, mapper.readTree("brokers: {replicas: 1}\n"
                + "bookies: {replicas: 3, journalTmpfs: 2g, env: {journalDirectories: /journal}}")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("cluster.bookies.env can't set journalDirectories");
        assertThatThrownBy(() -> ClusterSettings.read(mapper, mapper.readTree("brokers: {replicas: 1, "
                + "journalTmpfs: 2g}\nbookies: {replicas: 3}"))).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("cluster.brokers.journalTmpfs isn't a setting");
    }

    @Test
    public void rejectsAMissingReplicaCountAndTheFormerLayout() throws Exception {
        assertThatThrownBy(() -> ClusterSettings.read(mapper, mapper.readTree("brokers: {env: {}}\nbookies: "
                + "{replicas: 3}"))).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("cluster.brokers.replicas must be a positive number, not missing");
        assertThatThrownBy(() -> ClusterSettings.read(mapper, mapper.readTree("brokers: 1\nbookies: 3")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("cluster.brokers must be a mapping with replicas and env");
        assertThatThrownBy(() -> ClusterSettings.read(mapper, mapper.readTree("brokers: {replicas: 1}\n"
                + "bookies: {replicas: 3}\nbrokerEnvs: {}"))).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("cluster.brokerEnvs isn't a setting");
        assertThatThrownBy(() -> ClusterSettings.read(mapper, mapper.readTree("brokers: {replicas: 1}\n"
                + "bookies: {replicas: 3}\nproducerEnvs: {}"))).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("cluster.producerEnvs isn't a setting");
        assertThatThrownBy(() -> ClusterSettings.read(mapper, mapper.readTree("workloads: {}").path("cluster")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("needs a cluster section");
    }

    @Test
    public void hasNoRemoteClusterWithoutItsSection() throws Exception {
        ClusterSettings settings = ClusterSettings.read(mapper, mapper.readTree("""
                brokers:
                  replicas: 2
                bookies:
                  replicas: 3
                """));

        assertThat(settings.remote()).isNull();
        assertThat(settings.topology()).isEqualTo(new NetworkSettings.Topology(2, 3));
    }

    @Test
    public void copiesTheClusterIntoTheRemoteOneWithItsChanges() throws Exception {
        ClusterSettings settings = ClusterSettings.read(mapper, mapper.readTree("""
                brokers:
                  replicas: 2
                  bootstrap: all
                  env:
                    PULSAR_MEM: "-Xmx4g"
                    brokerDeduplicationEnabled: "true"
                bookies:
                  replicas: 3
                  journalTmpfs: 1g
                remote:
                  brokers:
                    replicas: 1
                    env:
                      PULSAR_MEM: "-Xmx1g"
                  applications:
                    count: 4
                    env:
                      PULSAR_MEM: "-Xmx256m"
                """));

        ClusterSettings.Remote remote = settings.remote();
        assertThat(remote.brokers().replicas()).isEqualTo(1);
        assertThat(remote.brokers().env()).containsEntry("PULSAR_MEM", "-Xmx1g")
                .containsEntry("brokerDeduplicationEnabled", "true");
        assertThat(settings.brokers().env()).containsEntry("PULSAR_MEM", "-Xmx4g");
        assertThat(remote.bookies().replicas()).isEqualTo(3);
        assertThat(remote.bookies().journalTmpfs()).isEqualTo("1g");
        assertThat(remote.serviceUrl("iot-1", TlsSettings.DISABLED))
                .isEqualTo("pulsar://iot-1-remote-pulsar-broker-0:6650");
        assertThat(remote.applications()).isEqualTo(new ClusterSettings.RemoteApplications(4, null,
                Map.of("PULSAR_MEM", "-Xmx256m")));
        assertThat(settings.topology()).isEqualTo(new NetworkSettings.Topology(2, 3, 1, 3));
    }

    @Test
    public void anEmptyRemoteSectionCopiesTheCluster() throws Exception {
        ClusterSettings settings = ClusterSettings.read(mapper, mapper.readTree("""
                brokers:
                  replicas: 2
                bookies:
                  replicas: 3
                remote: {}
                """));

        assertThat(settings.remote().brokers()).isEqualTo(settings.brokers());
        assertThat(settings.remote().bookies()).isEqualTo(settings.bookies());
        assertThat(settings.remote().applications()).isEqualTo(new ClusterSettings.RemoteApplications(null, null,
                null));
    }

    @Test
    public void rejectsUnknownRemoteSettings() {
        assertThatThrownBy(() -> ClusterSettings.read(mapper, mapper.readTree("""
                brokers:
                  replicas: 1
                bookies:
                  replicas: 1
                remote:
                  proxies: 1
                """))).hasMessageContaining("cluster.remote.proxies isn't a setting");
        assertThatThrownBy(() -> ClusterSettings.read(mapper, mapper.readTree("""
                brokers:
                  replicas: 1
                bookies:
                  replicas: 1
                remote:
                  applications:
                    count: 0
                """))).hasMessageContaining("cluster.remote.applications.count must be a positive number");
        assertThatThrownBy(() -> ClusterSettings.read(mapper, mapper.readTree("""
                brokers:
                  replicas: 1
                bookies:
                  replicas: 1
                remote:
                  bookies:
                    replicas: 0
                """))).hasMessageContaining("cluster.remote.bookies.replicas must be a positive number");
    }

    private ClusterSettings withMetadataStore(String settings) throws Exception {
        return ClusterSettings.read(mapper, mapper.readTree("""
                brokers:
                  replicas: 1
                bookies:
                  replicas: 1
                """ + settings));
    }

    @Test
    public void choosesTheMetadataStore() throws Exception {
        assertThat(withMetadataStore("").oxiaImage()).isNull();
        assertThat(withMetadataStore("metadataStore: zookeeper\n").oxiaImage()).isNull();
        assertThat(withMetadataStore("metadataStore: oxia\n").oxiaImage()).isEqualTo("oxia/oxia:0.16.13");
        assertThat(withMetadataStore("metadataStore: oxia\noxiaImage: oxia/oxia:main\n").oxiaImage())
                .isEqualTo("oxia/oxia:main");
        assertThatThrownBy(() -> withMetadataStore("metadataStore: etcd\n"))
                .hasMessageContaining("cluster.metadataStore must be zookeeper or oxia, not etcd");
        assertThatThrownBy(() -> withMetadataStore("oxiaImage: oxia/oxia:main\n"))
                .hasMessageContaining("cluster.oxiaImage needs cluster.metadataStore oxia");
        assertThatThrownBy(() -> withMetadataStore("metadataStore: oxia\nremote:\n  applications:\n    count: 1\n"))
                .hasMessageContaining("cluster.remote needs cluster.metadataStore zookeeper");
    }
}
