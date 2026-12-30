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
package org.apache.pulsar.broker.service.scalable;

import static org.assertj.core.api.Assertions.assertThat;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.auth.MockAuthentication;
import org.apache.pulsar.broker.auth.MockAuthenticationProvider;
import org.apache.pulsar.broker.authentication.AuthenticationDataSource;
import org.apache.pulsar.broker.authorization.PulsarAuthorizationProvider;
import org.apache.pulsar.broker.service.ServerCnx;
import org.apache.pulsar.client.admin.PulsarAdminBuilder;
import org.apache.pulsar.client.api.ClientBuilder;
import org.apache.pulsar.client.api.ProducerConsumerBase;
import org.apache.pulsar.client.impl.ClientCnx;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.ScalableConsumerSession;
import org.apache.pulsar.common.api.proto.ScalableConsumerAssignment;
import org.apache.pulsar.common.api.proto.ScalableConsumerType;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.ScalableTopicStats;
import org.apache.pulsar.common.policies.data.TopicOperation;
import org.apache.pulsar.common.protocol.Commands;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/** What is left of a controller-managed consumer whose connection goes away while its subscribe is being authorized. */
@Test(groups = "broker-api")
public class ScalableTopicConsumerCleanupTest extends ProducerConsumerBase {

    private static final String SUBSCRIPTION = "sub";

    /** The authorization checks of the next subscribes of consumers, for the test to complete. */
    private static final ConcurrentLinkedQueue<CompletableFuture<Boolean>> HELD = new ConcurrentLinkedQueue<>();
    private static volatile int checksToHold;

    public static class HoldingAuthorizationProvider extends PulsarAuthorizationProvider {
        @Override
        public CompletableFuture<Boolean> isSuperUser(String role, AuthenticationDataSource authenticationData,
                                                      ServiceConfiguration config) {
            return CompletableFuture.completedFuture(true);
        }

        @Override
        public CompletableFuture<Boolean> allowTopicOperationAsync(TopicName topic, String role,
                TopicOperation operation, AuthenticationDataSource authData) {
            if (operation == TopicOperation.CONSUME && topic.getDomain().value().equals("topic")
                    && checksToHold > 0) {
                checksToHold--;
                CompletableFuture<Boolean> check = new CompletableFuture<>();
                HELD.add(check);
                return check;
            }
            return CompletableFuture.completedFuture(true);
        }
    }

    private PulsarClientImpl firstClient;

    @BeforeMethod
    @Override
    protected void setup() throws Exception {
        HELD.clear();
        checksToHold = 0;
        conf.setAuthenticationEnabled(true);
        conf.setAuthenticationProviders(Set.of(MockAuthenticationProvider.class.getName()));
        conf.setSuperUserRoles(Set.of("pass.pass"));
        conf.setBrokerClientAuthenticationPlugin(MockAuthentication.class.getName());
        conf.setBrokerClientAuthenticationParameters("user:pass.pass");
        conf.setAuthorizationEnabled(true);
        conf.setAuthorizationProvider(HoldingAuthorizationProvider.class.getName());
        conf.setScalableTopicAutoScaleEnabled(false);
        super.internalSetup();
        super.producerBaseSetup();
        firstClient = (PulsarClientImpl) newPulsarClient(pulsar.getBrokerServiceUrl(), 0);
    }

    @AfterMethod(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        HELD.forEach(check -> check.complete(false));
        if (firstClient != null) {
            firstClient.close();
        }
        super.internalCleanup();
    }

    @Override
    protected void customizeNewPulsarAdminBuilder(PulsarAdminBuilder builder) {
        builder.authentication(new MockAuthentication("pass.pass"));
    }

    @Override
    protected void customizeNewPulsarClientBuilder(ClientBuilder builder) {
        builder.authentication(new MockAuthentication("pass.pass"));
    }

    @Test
    public void testSubscribeAuthorizedAfterTheDisconnect() throws Exception {
        String topic = newTopic();
        @Cleanup
        PulsarClientImpl otherClient = (PulsarClientImpl) newPulsarClient(pulsar.getBrokerServiceUrl(), 0);
        // Loads the controller: registrations that wait for the load aren't served in their order.
        register(otherClient, topic, "other", 2).get(10, TimeUnit.SECONDS);
        checksToHold = 1;
        register(firstClient, topic, "consumer", 1);
        Awaitility.await().until(() -> HELD.size() == 1);
        disconnect(firstClient);

        HELD.peek().complete(true);
        // Answered after the held registration, which entered the loaded controller first.
        register(otherClient, topic, "third", 3).get(10, TimeUnit.SECONDS);

        assertThat(consumer(topic, "consumer").isConnected()).isFalse();
    }

    @Test
    public void testSubscribeOfAClosedConnectionDoesNotTakeOverTheNewOne() throws Exception {
        String topic = newTopic();
        @Cleanup
        PulsarClientImpl secondClient = (PulsarClientImpl) newPulsarClient(pulsar.getBrokerServiceUrl(), 0);
        CompletableFuture<ScalableConsumerAssignment> update = new CompletableFuture<>();
        connection(secondClient).registerScalableConsumerSession(2, new ScalableConsumerSession() {
            @Override
            public void onAssignmentUpdate(ScalableConsumerAssignment assignment) {
                update.complete(assignment);
            }

            @Override
            public void connectionClosed() {
            }
        });
        checksToHold = 1;
        register(firstClient, topic, "consumer", 1);
        Awaitility.await().until(() -> HELD.size() == 1);
        disconnect(firstClient);
        // The consumer has connected again.
        register(secondClient, topic, "consumer", 2).get(10, TimeUnit.SECONDS);

        HELD.peek().complete(true);
        register(secondClient, topic, "third", 3).get(10, TimeUnit.SECONDS);

        // The third consumer's arrival changed the assignment of "consumer", which the connection it is on hears.
        assertThat(update.get(10, TimeUnit.SECONDS).getSegmentsCount()).isPositive();
    }

    /** Every client numbers its consumers from the same value, so a replaced process has the ID of its successor. */
    @Test
    public void testUnsubscribeOfAReplacedConsumerLeavesItsSuccessor() throws Exception {
        String topic = newTopic();
        @Cleanup
        PulsarClientImpl successor = (PulsarClientImpl) newPulsarClient(pulsar.getBrokerServiceUrl(), 0);
        register(firstClient, topic, "consumer", 1).get(10, TimeUnit.SECONDS);
        register(successor, topic, "consumer", 1).get(10, TimeUnit.SECONDS);

        unsubscribe(firstClient, 1).get(10, TimeUnit.SECONDS);

        assertThat(consumer(topic, "consumer").isConnected()).isTrue();
    }

    /** A client repeats a subscribe that timed out on the same connection; the first one may never be authorized. */
    @Test
    public void testUnsubscribeDoesNotWaitForAnEarlierAttempt() throws Exception {
        String topic = newTopic();
        checksToHold = 1;
        register(firstClient, topic, "consumer", 1);
        Awaitility.await().until(() -> HELD.size() == 1);
        register(firstClient, topic, "consumer", 1).get(10, TimeUnit.SECONDS);

        unsubscribe(firstClient, 1).get(10, TimeUnit.SECONDS);

        assertThat(consumerNames(topic)).isEmpty();
    }

    private List<String> consumerNames(String topic) throws Exception {
        return pulsar.getPulsarResources().getScalableTopicResources()
                .listConsumersAsync(TopicName.get(topic), SUBSCRIPTION).get(10, TimeUnit.SECONDS);
    }

    private static CompletableFuture<Void> unsubscribe(PulsarClientImpl client, long consumerId) throws Exception {
        long requestId = client.newRequestId();
        return connection(client)
                .sendScalableSessionRequest(Commands.newScalableTopicUnsubscribe(requestId, consumerId), requestId);
    }

    private String newTopic() throws Exception {
        String topic = "topic://my-property/my-ns/scalable-" + UUID.randomUUID().toString().substring(0, 8);
        admin.scalableTopics().createScalableTopic(topic, 4);
        return topic;
    }

    private ScalableTopicStats.ConsumerStats consumer(String topic, String name) throws Exception {
        return admin.scalableTopics().getStats(topic).getSubscriptions().get(SUBSCRIPTION).getConsumers().stream()
                .filter(consumer -> consumer.getConsumerName().equals(name))
                .findFirst().orElseThrow();
    }

    /** Close the client's connection, and wait until the broker is done with it. */
    private void disconnect(PulsarClientImpl client) throws Exception {
        // A producer shows the broker's side of the connection, and leaves the topic once the broker has closed it.
        String probe = "persistent://my-property/my-ns/probe-" + UUID.randomUUID().toString().substring(0, 8);
        client.newProducer().topic(probe).create();
        var producers = pulsar.getBrokerService().getTopicReference(probe).orElseThrow().getProducers();
        assertThat(producers).hasSize(1);
        ServerCnx brokerSide = (ServerCnx) producers.values().iterator().next().getCnx();
        connection(client).ctx().close();
        // The broker marks the connection inactive early in its handling of the close, and reports the connection's
        // consumers in the rest of it, which runs before the task submitted here.
        Awaitility.await().until(() -> !brokerSide.isActive());
        brokerSide.ctx().executor().submit(() -> { }).get(10, TimeUnit.SECONDS);
    }

    private static ClientCnx connection(PulsarClientImpl client) throws Exception {
        return client.getConnectionToServiceUrl().get(10, TimeUnit.SECONDS);
    }

    private static CompletableFuture<ScalableConsumerAssignment> register(PulsarClientImpl client, String topic,
                                                                          String name, long consumerId)
            throws Exception {
        long requestId = client.newRequestId();
        return connection(client).sendScalableSessionRequest(Commands.newScalableTopicSubscribe(requestId, topic,
                SUBSCRIPTION, name, consumerId, ScalableConsumerType.STREAM), requestId);
    }
}
