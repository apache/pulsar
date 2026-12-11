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
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.expectThrows;
import io.jsonwebtoken.Jwts;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import lombok.Cleanup;
import lombok.SneakyThrows;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.impl.ClientCnx;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.auth.AuthenticationToken;
import org.apache.pulsar.common.api.proto.CommandGetTopicsOfNamespace.Mode;
import org.apache.pulsar.common.api.proto.CommandWatchTopicListSuccess;
import org.apache.pulsar.common.lookup.GetTopicsResult;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.policies.data.Policies;
import org.apache.pulsar.common.policies.data.TenantInfo;
import org.apache.pulsar.common.protocol.Commands;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

@Test(groups = "broker-admin")
public class SubscriptionPatternNamespacePolicyTest extends AuthZTest {

    @SneakyThrows
    @BeforeClass(alwaysRun = true)
    public void setup() {
        configureTokenAuthentication();
        configureDefaultAuthorization();
        start();
        this.superUserAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(SUPER_USER_TOKEN))
                .build();
        final TenantInfo tenantInfo = superUserAdmin.tenants().getTenantInfo("public");
        tenantInfo.getAdminRoles().add(TENANT_ADMIN_SUBJECT);
        superUserAdmin.tenants().updateTenant("public", tenantInfo);
        this.tenantManagerAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(TENANT_ADMIN_TOKEN))
                .build();
    }

    @SneakyThrows
    @AfterClass(alwaysRun = true)
    public void cleanup() {
        close();
    }

    private String newNamespace() throws Exception {
        String ns = "public/ns-pattern-" + UUID.randomUUID().toString().substring(0, 8);
        superUserAdmin.namespaces().createNamespace(ns);
        return ns;
    }

    @Test
    public void testSuperUserManagePoliciesAndValidation() throws Exception {
        String ns = newNamespace();

        // Initially unset -> null (inherits broker defaults)
        assertThat(superUserAdmin.namespaces().getBrokerSideSubscriptionPatternEvaluation(ns)).isNull();
        assertThat(superUserAdmin.namespaces().getSubscriptionPatternMaxLength(ns)).isNull();

        // Set / Get / Remove enableBrokerSideSubscriptionPatternEvaluation
        superUserAdmin.namespaces().setBrokerSideSubscriptionPatternEvaluation(ns, false);
        assertThat(superUserAdmin.namespaces().getBrokerSideSubscriptionPatternEvaluation(ns)).isFalse();
        superUserAdmin.namespaces().setBrokerSideSubscriptionPatternEvaluation(ns, true);
        assertThat(superUserAdmin.namespaces().getBrokerSideSubscriptionPatternEvaluation(ns)).isTrue();
        superUserAdmin.namespaces().removeBrokerSideSubscriptionPatternEvaluation(ns);
        assertThat(superUserAdmin.namespaces().getBrokerSideSubscriptionPatternEvaluation(ns)).isNull();

        // Set / Get / Remove subscriptionPatternMaxLength
        superUserAdmin.namespaces().setSubscriptionPatternMaxLength(ns, 0);
        assertThat(superUserAdmin.namespaces().getSubscriptionPatternMaxLength(ns)).isEqualTo(0);
        superUserAdmin.namespaces().setSubscriptionPatternMaxLength(ns, 128);
        assertThat(superUserAdmin.namespaces().getSubscriptionPatternMaxLength(ns)).isEqualTo(128);
        superUserAdmin.namespaces().removeSubscriptionPatternMaxLength(ns);
        assertThat(superUserAdmin.namespaces().getSubscriptionPatternMaxLength(ns)).isNull();

        // Negative max length is rejected
        assertThrows(PulsarAdminException.PreconditionFailedException.class,
                () -> superUserAdmin.namespaces().setSubscriptionPatternMaxLength(ns, -1));

        // Superuser can set both via createNamespace(ns, policies)
        String nsWithPolicies = "public/ns-pattern-init-" + UUID.randomUUID().toString().substring(0, 8);
        Policies initPolicies = new Policies();
        initPolicies.enableBrokerSideSubscriptionPatternEvaluation = false;
        initPolicies.subscriptionPatternMaxLength = 256;
        superUserAdmin.namespaces().createNamespace(nsWithPolicies, initPolicies);
        assertThat(superUserAdmin.namespaces().getBrokerSideSubscriptionPatternEvaluation(nsWithPolicies)).isFalse();
        assertThat(superUserAdmin.namespaces().getSubscriptionPatternMaxLength(nsWithPolicies)).isEqualTo(256);

        // Negative max length in createNamespace is also rejected
        String invalidNs = "public/ns-pattern-bad-" + UUID.randomUUID().toString().substring(0, 8);
        Policies invalidPolicies = new Policies();
        invalidPolicies.subscriptionPatternMaxLength = -5;
        assertThrows(PulsarAdminException.PreconditionFailedException.class,
                () -> superUserAdmin.namespaces().createNamespace(invalidNs, invalidPolicies));
    }

    @Test
    public void testAuthorizationChecksPreventPrivilegeEscalation() throws Exception {
        String ns = newNamespace();
        superUserAdmin.namespaces().setBrokerSideSubscriptionPatternEvaluation(ns, false);
        superUserAdmin.namespaces().setSubscriptionPatternMaxLength(ns, 32);

        // Tenant admin CAN read policies (consistent with GET /{tenant}/{namespace})
        assertThat(tenantManagerAdmin.namespaces().getBrokerSideSubscriptionPatternEvaluation(ns)).isFalse();
        assertThat(tenantManagerAdmin.namespaces().getSubscriptionPatternMaxLength(ns)).isEqualTo(32);

        // Tenant admin CANNOT set or remove either policy
        assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> tenantManagerAdmin.namespaces().setBrokerSideSubscriptionPatternEvaluation(ns, true));
        assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> tenantManagerAdmin.namespaces().removeBrokerSideSubscriptionPatternEvaluation(ns));
        assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> tenantManagerAdmin.namespaces().setSubscriptionPatternMaxLength(ns, 10000));
        assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> tenantManagerAdmin.namespaces().removeSubscriptionPatternMaxLength(ns));

        // Tenant admin CANNOT bypass super-user check via createNamespace with Policies payload
        String bypassNs1 = "public/ns-bypass-eval-" + UUID.randomUUID().toString().substring(0, 8);
        Policies evalPolicies = new Policies();
        evalPolicies.enableBrokerSideSubscriptionPatternEvaluation = true;
        assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> tenantManagerAdmin.namespaces().createNamespace(bypassNs1, evalPolicies));

        String bypassNs2 = "public/ns-bypass-len-" + UUID.randomUUID().toString().substring(0, 8);
        Policies lenPolicies = new Policies();
        lenPolicies.subscriptionPatternMaxLength = 100000;
        assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> tenantManagerAdmin.namespaces().createNamespace(bypassNs2, lenPolicies));

        // Tenant admin CAN still create a namespace when these two fields are unset (null)
        String normalNs = "public/ns-normal-" + UUID.randomUUID().toString().substring(0, 8);
        tenantManagerAdmin.namespaces().createNamespace(normalNs, new Policies());
        assertThat(tenantManagerAdmin.namespaces().getBrokerSideSubscriptionPatternEvaluation(normalNs)).isNull();
        assertThat(tenantManagerAdmin.namespaces().getSubscriptionPatternMaxLength(normalNs)).isNull();

        // Unauthorized ordinary user CANNOT read, set, or remove
        String randomToken = Jwts.builder().claim("sub", UUID.randomUUID().toString()).signWith(SECRET_KEY).compact();
        @Cleanup
        PulsarAdmin nobodyAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(randomToken))
                .build();
        assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> nobodyAdmin.namespaces().getBrokerSideSubscriptionPatternEvaluation(ns));
        assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> nobodyAdmin.namespaces().setBrokerSideSubscriptionPatternEvaluation(ns, true));
        assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> nobodyAdmin.namespaces().removeBrokerSideSubscriptionPatternEvaluation(ns));
        assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> nobodyAdmin.namespaces().getSubscriptionPatternMaxLength(ns));
        assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> nobodyAdmin.namespaces().setSubscriptionPatternMaxLength(ns, 64));
        assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> nobodyAdmin.namespaces().removeSubscriptionPatternMaxLength(ns));
    }

    @Test
    public void testNamespaceOverridesAndFallbackEndToEnd() throws Exception {
        String nsA = newNamespace();
        String nsB = newNamespace();
        NamespaceName namespaceA = NamespaceName.get(nsA);
        NamespaceName namespaceB = NamespaceName.get(nsB);

        String aTopic1 = "persistent://" + nsA + "/topic-1";
        String aTopic2 = "persistent://" + nsA + "/topic-2";
        String aOther = "persistent://" + nsA + "/other";
        superUserAdmin.topics().createNonPartitionedTopic(aTopic1);
        superUserAdmin.topics().createNonPartitionedTopic(aTopic2);
        superUserAdmin.topics().createNonPartitionedTopic(aOther);

        String bTopic1 = "persistent://" + nsB + "/topic-1";
        String bTopic2 = "persistent://" + nsB + "/topic-2";
        String bOther = "persistent://" + nsB + "/other";
        superUserAdmin.topics().createNonPartitionedTopic(bTopic1);
        superUserAdmin.topics().createNonPartitionedTopic(bTopic2);
        superUserAdmin.topics().createNonPartitionedTopic(bOther);

        String patternA = nsA + "/topic-.*";
        String patternB = nsB + "/topic-.*";

        @Cleanup
        PulsarClientImpl client = (PulsarClientImpl) PulsarClient.builder()
                .serviceUrl(getPulsarService().getBrokerServiceUrl())
                .authentication(new AuthenticationToken(SUPER_USER_TOKEN))
                .build();
        ClientCnx cnx = client.getConnectionToServiceUrl().get(10, TimeUnit.SECONDS);

        // 1. Disable evaluation on nsA only; nsB inherits broker default (true)
        superUserAdmin.namespaces().setBrokerSideSubscriptionPatternEvaluation(nsA, false);
        Awaitility.await().untilAsserted(() -> {
            GetTopicsResult resA = client.getLookup()
                    .getTopicsUnderNamespace(namespaceA, Mode.PERSISTENT, patternA, null)
                    .get(10, TimeUnit.SECONDS);
            assertThat(resA.isFiltered()).isFalse();
            assertThat(resA.getTopics()).containsExactlyInAnyOrder(aTopic1, aTopic2, aOther);
        });
        ExecutionException watchDisabledErr = expectThrows(ExecutionException.class, () ->
                cnx.newWatchTopicList(10001L, 101L, nsA, patternA, null).get(10, TimeUnit.SECONDS));
        assertThat(watchDisabledErr.getCause().getMessage())
                .contains("Evaluating subscription patterns is disabled");

        GetTopicsResult resB = client.getLookup()
                .getTopicsUnderNamespace(namespaceB, Mode.PERSISTENT, patternB, null)
                .get(10, TimeUnit.SECONDS);
        assertThat(resB.isFiltered()).isTrue();
        assertThat(resB.getTopics()).containsExactlyInAnyOrder(bTopic1, bTopic2);

        CommandWatchTopicListSuccess watchB =
                cnx.newWatchTopicList(10002L, 102L, nsB, patternB, null).get(10, TimeUnit.SECONDS);
        assertThat(watchB.getTopicsList()).containsExactlyInAnyOrder(bTopic1, bTopic2);
        cnx.newWatchTopicListClose(Commands.newWatchTopicListClose(102L, 10003L), 10003L).get(10, TimeUnit.SECONDS);

        // Remove override on nsA -> reverts to broker default (true)
        superUserAdmin.namespaces().removeBrokerSideSubscriptionPatternEvaluation(nsA);
        Awaitility.await().untilAsserted(() -> {
            GetTopicsResult resA = client.getLookup()
                    .getTopicsUnderNamespace(namespaceA, Mode.PERSISTENT, patternA, null)
                    .get(10, TimeUnit.SECONDS);
            assertThat(resA.isFiltered()).isTrue();
            assertThat(resA.getTopics()).containsExactlyInAnyOrder(aTopic1, aTopic2);
        });

        // 2. Per-namespace subscriptionPatternMaxLength: nsA=10 (too short), nsB=100 (long enough)
        superUserAdmin.namespaces().setSubscriptionPatternMaxLength(nsA, 10);
        superUserAdmin.namespaces().setSubscriptionPatternMaxLength(nsB, 100);
        Awaitility.await().untilAsserted(() -> {
            GetTopicsResult resA = client.getLookup()
                    .getTopicsUnderNamespace(namespaceA, Mode.PERSISTENT, patternA, null)
                    .get(10, TimeUnit.SECONDS);
            assertThat(resA.isFiltered()).isFalse();
            assertThat(resA.getTopics()).containsExactlyInAnyOrder(aTopic1, aTopic2, aOther);
        });
        ExecutionException watchTooLongErr = expectThrows(ExecutionException.class, () ->
                cnx.newWatchTopicList(10004L, 103L, nsA, patternA, null).get(10, TimeUnit.SECONDS));
        assertThat(watchTooLongErr.getCause().getMessage()).contains("Pattern longer than maximum: 10");

        resB = client.getLookup()
                .getTopicsUnderNamespace(namespaceB, Mode.PERSISTENT, patternB, null)
                .get(10, TimeUnit.SECONDS);
        assertThat(resB.isFiltered()).isTrue();
        assertThat(resB.getTopics()).containsExactlyInAnyOrder(bTopic1, bTopic2);

        // Remove max length override on nsA -> reverts to broker default (50)
        superUserAdmin.namespaces().removeSubscriptionPatternMaxLength(nsA);
        Awaitility.await().untilAsserted(() -> {
            GetTopicsResult resA = client.getLookup()
                    .getTopicsUnderNamespace(namespaceA, Mode.PERSISTENT, patternA, null)
                    .get(10, TimeUnit.SECONDS);
            assertThat(resA.isFiltered()).isTrue();
            assertThat(resA.getTopics()).containsExactlyInAnyOrder(aTopic1, aTopic2);
        });

        // 3. Broker default is false, but nsB explicitly enables evaluation via namespace policy
        boolean origBrokerEval = getPulsarService().getConfiguration()
                .isEnableBrokerSideSubscriptionPatternEvaluation();
        // The client must connect while the broker-level setting is still enabled: on this branch the same setting
        // is advertised in the connection handshake, and a client refuses to send pattern requests when it is off.
        try (PulsarClientImpl brokerDisabledClient = (PulsarClientImpl) PulsarClient.builder()
                .serviceUrl(getPulsarService().getBrokerServiceUrl())
                .authentication(new AuthenticationToken(SUPER_USER_TOKEN))
                .build()) {
            ClientCnx disabledBrokerCnx = brokerDisabledClient.getConnectionToServiceUrl().get(10, TimeUnit.SECONDS);
            getPulsarService().getConfiguration().setEnableBrokerSideSubscriptionPatternEvaluation(false);
            superUserAdmin.namespaces().setBrokerSideSubscriptionPatternEvaluation(nsB, true);

            // nsA inherits broker=false
            GetTopicsResult resA = brokerDisabledClient.getLookup()
                    .getTopicsUnderNamespace(namespaceA, Mode.PERSISTENT, patternA, null)
                    .get(10, TimeUnit.SECONDS);
            assertThat(resA.isFiltered()).isFalse();
            assertThat(resA.getTopics()).containsExactlyInAnyOrder(aTopic1, aTopic2, aOther);

            // nsB overrides to true
            Awaitility.await().untilAsserted(() -> {
                GetTopicsResult r = brokerDisabledClient.getLookup()
                        .getTopicsUnderNamespace(namespaceB, Mode.PERSISTENT, patternB, null)
                        .get(10, TimeUnit.SECONDS);
                assertThat(r.isFiltered()).isTrue();
                assertThat(r.getTopics()).containsExactlyInAnyOrder(bTopic1, bTopic2);
            });
            CommandWatchTopicListSuccess watchBOverride = disabledBrokerCnx
                    .newWatchTopicList(10005L, 104L, nsB, patternB, null).get(10, TimeUnit.SECONDS);
            assertThat(watchBOverride.getTopicsList()).containsExactlyInAnyOrder(bTopic1, bTopic2);
            disabledBrokerCnx.newWatchTopicListClose(Commands.newWatchTopicListClose(104L, 10006L), 10006L)
                    .get(10, TimeUnit.SECONDS);
        } finally {
            getPulsarService().getConfiguration().setEnableBrokerSideSubscriptionPatternEvaluation(origBrokerEval);
        }
    }

    @Test
    public void testActiveWatcherPreservedWhileNewWatchersFollowUpdatedNamespacePolicy() throws Exception {
        String ns = newNamespace();
        String topic1 = "persistent://" + ns + "/topic-1";
        String topicInit = "persistent://" + ns + "/topic-init";
        String topic2 = "persistent://" + ns + "/topic-2";
        superUserAdmin.topics().createNonPartitionedTopic(topic1);

        String pattern = ns + "/topic-.*";
        @Cleanup
        PulsarClientImpl client = (PulsarClientImpl) PulsarClient.builder()
                .serviceUrl(getPulsarService().getBrokerServiceUrl())
                .authentication(new AuthenticationToken(SUPER_USER_TOKEN))
                .build();
        ClientCnx cnx = client.getConnectionToServiceUrl().get(10, TimeUnit.SECONDS);

        // Register an existing watcher (watcherId=201) and a pattern consumer with a 1-hour polling interval
        CommandWatchTopicListSuccess initialWatch =
                cnx.newWatchTopicList(20001L, 201L, ns, pattern, null).get(10, TimeUnit.SECONDS);
        assertThat(initialWatch.getTopicsList()).containsExactly(topic1);

        try (Consumer<byte[]> consumer = client.newConsumer()
                .topicsPattern(Pattern.compile("persistent://" + pattern))
                .subscriptionName("sub-preserve")
                .patternAutoDiscoveryPeriod(3600, TimeUnit.SECONDS)
                .subscribe()) {
            // Confirm the consumer's watcher is registered before changing namespace policies
            superUserAdmin.topics().createNonPartitionedTopic(topicInit);
            try (Producer<byte[]> initProducer = client.newProducer().topic(topicInit).create()) {
                initProducer.send("init".getBytes());
            }
            Message<byte[]> initMsg = consumer.receive(10, TimeUnit.SECONDS);
            assertThat(initMsg).isNotNull();
            assertThat(new String(initMsg.getData())).isEqualTo("init");

            // 1. Disable evaluation on the namespace -> new watchers are rejected,
            //    while existing watcher reconciliation and active consumer push continue to work
            superUserAdmin.namespaces().setBrokerSideSubscriptionPatternEvaluation(ns, false);
            Awaitility.await().untilAsserted(() -> {
                ExecutionException newWatchErr = expectThrows(ExecutionException.class, () ->
                        cnx.newWatchTopicList(20002L, 202L, ns, pattern, null).get(10, TimeUnit.SECONDS));
                assertThat(newWatchErr.getCause().getMessage())
                        .contains("Evaluating subscription patterns is disabled");
            });

            CommandWatchTopicListSuccess reconcileAfterDisable =
                    cnx.newWatchTopicList(20003L, 201L, ns, pattern, null).get(10, TimeUnit.SECONDS);
            assertThat(reconcileAfterDisable.getTopicsList()).containsExactlyInAnyOrder(topic1, topicInit);

            // Newly created topic is still pushed to the already-subscribed pattern consumer
            superUserAdmin.topics().createNonPartitionedTopic(topic2);
            try (Producer<byte[]> producer = client.newProducer().topic(topic2).create()) {
                producer.send("hello".getBytes());
            }
            Message<byte[]> msg = consumer.receive(10, TimeUnit.SECONDS);
            assertThat(msg).isNotNull();
            assertThat(new String(msg.getData())).isEqualTo("hello");

            // 2. Re-enable evaluation and lower subscriptionPatternMaxLength below pattern length ->
            //    new watchers are rejected by the new cap, while existing watcher 201 reconciles with its snapshot
            superUserAdmin.namespaces().setBrokerSideSubscriptionPatternEvaluation(ns, true);
            superUserAdmin.namespaces().setSubscriptionPatternMaxLength(ns, 10);
            Awaitility.await().untilAsserted(() -> {
                ExecutionException newWatchCapErr = expectThrows(ExecutionException.class, () ->
                        cnx.newWatchTopicList(20004L, 203L, ns, pattern, null).get(10, TimeUnit.SECONDS));
                assertThat(newWatchCapErr.getCause().getMessage())
                        .contains("Pattern longer than maximum: 10");
            });

            CommandWatchTopicListSuccess reconcileAfterCap =
                    cnx.newWatchTopicList(20005L, 201L, ns, pattern, null).get(10, TimeUnit.SECONDS);
            assertThat(reconcileAfterCap.getTopicsList()).containsExactlyInAnyOrder(topic1, topicInit, topic2);
        } finally {
            cnx.newWatchTopicListClose(Commands.newWatchTopicListClose(201L, 20006L), 20006L)
                    .get(10, TimeUnit.SECONDS);
        }
    }
}
