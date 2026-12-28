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
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.SignatureAlgorithm;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import javax.crypto.SecretKey;
import org.apache.pulsar.broker.MultiBrokerBaseTest;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.authentication.AuthenticationProviderToken;
import org.apache.pulsar.broker.authentication.utils.AuthTokenUtils;
import org.apache.pulsar.client.admin.PulsarAdminBuilder;
import org.apache.pulsar.client.api.ClientBuilder;
import org.apache.pulsar.client.impl.auth.AuthenticationToken;
import org.apache.pulsar.common.policies.data.PublishTraceRequest;
import org.awaitility.Awaitility;
import org.testng.annotations.Test;

public class PublishTraceOwnershipTest extends MultiBrokerBaseTest {
    private static final SecretKey KEY = AuthTokenUtils.createSecretKey(SignatureAlgorithm.HS256);
    private static final String TOKEN = Jwts.builder().setSubject("broker").signWith(KEY).compact();

    @Override
    protected int numberOfAdditionalBrokers() {
        return 1;
    }

    @Override
    protected ServiceConfiguration getDefaultConf() {
        var config = super.getDefaultConf();
        config.setDefaultNumberOfNamespaceBundles(16);
        config.setAuthenticationEnabled(true);
        config.setAuthorizationEnabled(true);
        config.setAuthenticationProviders(Set.of(AuthenticationProviderToken.class.getName()));
        config.setSuperUserRoles(Set.of("broker"));
        config.getProperties().setProperty("tokenSecretKey", AuthTokenUtils.encodeKeyBase64(KEY));
        config.setBrokerClientAuthenticationPlugin(AuthenticationToken.class.getName());
        config.setBrokerClientAuthenticationParameters("token:" + TOKEN);
        return config;
    }

    @Override
    protected void customizeNewPulsarAdminBuilder(PulsarAdminBuilder builder) {
        builder.authentication(new AuthenticationToken(TOKEN));
    }

    @Override
    protected void customizeNewPulsarClientBuilder(ClientBuilder builder) {
        builder.authentication(new AuthenticationToken(TOKEN));
    }

    @Test(timeOut = 90000)
    public void brokerRuleStaysOnItsBrokerWhenPartitionMoves() throws Exception {
        String topic = "persistent://public/default/trace-ownership";
        admin.topics().createPartitionedTopic(topic, 2);
        String first = topic + "-partition-0";
        String second = topic + "-partition-1";
        try (var producer = pulsarClient.newProducer().topic(first).create();
             var other = pulsarClient.newProducer().topic(second).create()) {
            producer.send(new byte[1]);
            other.send(new byte[1]);
            var logical = new PublishTraceRequest(topic, 0, 0, 120);
            var started = admin.topics().startPublishTraceAsync(logical).get(15, TimeUnit.SECONDS).results();
            assertThat(started).hasSize(2).allMatch(row -> "started".equals(row.status()));
            assertThat(started.get(0).expiresAt()).isEqualTo(started.get(1).expiresAt());
            String owner = admin.lookups().lookupTopic(first);
            var destination = getAllBrokers().stream().filter(b -> !owner.equals(b.getBrokerServiceUrl()))
                    .findFirst().orElseThrow();
            var remoteAdmin = destination == pulsar ? additionalBrokerAdmins.get(0) : admin;
            var broker = new PublishTraceRequest(destination.getBrokerId(), 1, 0, 120);
            assertThat(remoteAdmin.brokers().startPublishTraceAsync(broker).get().results().get(0).status())
                    .isEqualTo("started");
            assertThat(remoteAdmin.brokers().startPublishTraceAsync(broker).get().results().get(0).status())
                    .isEqualTo("retained");
            String bundle = admin.lookups().getBundleRange(first);
            assertThat(admin.lookups().getBundleRange(second)).isNotEqualTo(bundle);
            admin.namespaces().unloadNamespaceBundle("public/default", bundle, destination.getBrokerId());
            // Let the reconnect consume the one-shot bundle affinity before issuing another lookup.
            Awaitility.await().untilAsserted(() -> assertThat(destination.getBrokerService().getTopicReference(first))
                    .hasValueSatisfying(loaded -> assertThat(loaded.getProducers()).hasSize(1)));
            assertThat(admin.lookups().lookupTopic(first)).isEqualTo(destination.getBrokerServiceUrl());
            producer.send(new byte[1]);
            var retry = remoteAdmin.topics().startPublishTraceAsync(logical).get(15, TimeUnit.SECONDS).results();
            assertThat(retry.get(0).status()).isEqualTo("failed");
            assertThat(retry.get(0).reason()).contains("BROKER");
            assertThat(retry.get(1).status()).isEqualTo("retained");
            assertThat(retry.get(1).expiresAt()).isEqualTo(started.get(1).expiresAt());
        }
    }
}
