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
package org.apache.pulsar.broker.service.persistent;

import static org.assertj.core.api.Assertions.assertThat;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.MultiBrokerBaseTest;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.Reader;
import org.apache.pulsar.common.policies.data.RetentionPolicies;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class SlowTopicDeletionTest extends MultiBrokerBaseTest {
    @Override
    protected int numberOfAdditionalBrokers() {
        return 1;
    }

    @Override
    protected void doInitConf() throws Exception {
        super.doInitConf();
        configure(conf);
    }

    @Override
    protected ServiceConfiguration createConfForAdditionalBroker(int additionalBrokerIndex) {
        return configure(super.createConfForAdditionalBroker(additionalBrokerIndex));
    }

    private static ServiceConfiguration configure(ServiceConfiguration conf) {
        conf.setNamespaceBundleUnloadingTimeoutMs(2_000); // 60 seconds by default
        return conf;
    }

    @DataProvider
    public static Object[][] variants() {
        return new Object[][] {{false, false}, {true, false}, {true, true}};
    }

    @Test(timeOut = 120_000, dataProvider = "variants")
    public void messagesOfTheNewOwnerAreKept(boolean retention, boolean subscription) throws Exception {
        String topic = "persistent://public/default/slow-deletion-" + retention + subscription;
        if (retention) {
            admin.namespaces().setRetention("public/default", new RetentionPolicies(-1, -1));
        }
        admin.topics().createNonPartitionedTopic(topic);
        String url = admin.lookups().lookupTopic(topic);
        boolean first = url.equals(getAllBrokers().get(0).getBrokerServiceUrl());
        PulsarService oldOwner = getAllBrokers().get(first ? 0 : 1);
        PulsarService newOwner = getAllBrokers().get(first ? 1 : 0);
        PulsarAdmin oldAdmin = getAllAdmins().get(first ? 0 : 1);

        // The deletion of the topic's ledger is slow
        CompletableFuture<Void> ledgerDeletion = mockBookKeeper.promiseAfter(0);
        CompletableFuture<Void> topicDeletion = oldAdmin.topics().deleteAsync(topic);
        Awaitility.await().until(() -> ledgerDeletion.getNumberOfDependents() > 0);

        // The bundle moves to the other broker. The unload waits for the deletion, and gives up after the timeout
        String bundle = oldAdmin.lookups().getBundleRange(topic);
        oldAdmin.namespaces().unloadNamespaceBundle("public/default", bundle, newOwner.getBrokerId());
        List<String> confirmed = new ArrayList<>();
        try (PulsarClient client = PulsarClient.builder().serviceUrl(newOwner.getBrokerServiceUrl()).build()) {
            if (subscription) {
                client.newConsumer().topic(topic).subscriptionName("sub").subscribe().close();
            }
            try (Producer<byte[]> producer = client.newProducer().topic(topic).create()) {
                for (int i = 0; i < 10; i++) {
                    producer.send(("message-" + i).getBytes());
                    confirmed.add("message-" + i);
                }
            }
            assertThat(newOwner.getBrokerService().getTopicReference(topic)).isPresent();

            // The old broker goes on with the deletion. Later the topic is loaded again
            ledgerDeletion.complete(null);
            getAllAdmins().get(first ? 1 : 0).topics().unload(topic);
            List<String> stored = new ArrayList<>();
            try (Reader<byte[]> reader = client.newReader().topic(topic).startMessageId(MessageId.earliest)
                    .create()) {
                while (reader.hasMessageAvailable()) {
                    stored.add(new String(reader.readNext(5, TimeUnit.SECONDS).getData()));
                }
            }
            assertThat(stored).containsExactlyElementsOf(confirmed);
        }
    }
}
