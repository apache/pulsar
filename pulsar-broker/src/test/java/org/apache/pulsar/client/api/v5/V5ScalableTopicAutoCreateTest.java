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
package org.apache.pulsar.client.api.v5;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.pulsar.broker.service.SharedPulsarCluster;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.client.impl.ClientCnx;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.common.api.proto.ScalableTopicDAG;
import org.apache.pulsar.common.api.proto.ServerError;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.AutoTopicCreationOverride;
import org.apache.pulsar.common.policies.data.ScalableTopicMetadata;
import org.apache.pulsar.common.protocol.Commands;
import org.testng.annotations.Test;

/**
 * A V5 client looking up a {@code topic://...} scalable topic that doesn't exist yet should
 * have it auto-created with a single initial segment — gated by the same broker/namespace
 * auto-topic-creation policy as regular topics (PIP-468 / PIP-483). When the policy disallows
 * it, the lookup fails as before.
 */
public class V5ScalableTopicAutoCreateTest extends V5ClientBaseTest {

    private String freshTopic() {
        return "topic://" + getNamespace() + "/autocreate-"
                + UUID.randomUUID().toString().substring(0, 8);
    }

    @Test
    public void testProducerAutoCreatesScalableTopicWithOneSegment() throws Exception {
        String topic = freshTopic();

        // No admin.createScalableTopic — the producer's lookup must create it.
        @Cleanup
        Producer<String> producer = v5Client.newProducer(Schema.string())
                .topic(topic)
                .create();
        assertNotNull(producer.newMessage().value("hello").send());

        ScalableTopicMetadata md = admin.scalableTopics().getMetadata(topic);
        assertNotNull(md, "scalable topic must have been auto-created");
        assertEquals(md.getSegments().size(), 1, "auto-create uses a single initial segment");
    }

    @Test
    public void testConsumerAutoCreatesScalableTopic() throws Exception {
        String topic = freshTopic();

        @Cleanup
        QueueConsumer<String> consumer = v5Client.newQueueConsumer(Schema.string())
                .topic(topic)
                .subscriptionName("sub")
                .subscribe();

        ScalableTopicMetadata md = admin.scalableTopics().getMetadata(topic);
        assertNotNull(md);
        assertEquals(md.getSegments().size(), 1);
    }

    @Test
    public void testStreamConsumerAutoCreatesScalableTopic() throws Exception {
        String topic = freshTopic();

        @Cleanup
        StreamConsumer<String> consumer = v5Client.newStreamConsumer(Schema.string())
                .topic(topic)
                .subscriptionName("sub")
                .subscribe();

        ScalableTopicMetadata md = admin.scalableTopics().getMetadata(topic);
        assertNotNull(md);
        assertEquals(md.getSegments().size(), 1);
    }

    @Test
    public void testNoAutoCreateWhenNamespaceDisallows() throws Exception {
        // Turn auto-topic-creation off for this namespace; a lookup of a non-existent
        // scalable topic must then fail instead of creating one.
        admin.namespaces().setAutoTopicCreation(getNamespace(),
                AutoTopicCreationOverride.builder().allowAutoTopicCreation(false).build());
        try {
            String topic = freshTopic();
            // The lookup must surface a typed not-found, exactly as a non-existent regular
            // topic does — not a generic PulsarClientException.
            assertThrows(PulsarClientException.NotFoundException.class, () ->
                    v5Client.newProducer(Schema.string()).topic(topic).create());
            assertThrows(PulsarClientException.NotFoundException.class, () ->
                    v5Client.newQueueConsumer(Schema.string()).topic(topic).subscriptionName("sub").subscribe());
            assertThrows(PulsarClientException.NotFoundException.class, () ->
                    v5Client.newStreamConsumer(Schema.string()).topic(topic).subscriptionName("sub").subscribe());
            assertThrows(PulsarClientException.NotFoundException.class, () ->
                    v5Client.newCheckpointConsumer(Schema.string()).topic(topic).create());
        } finally {
            admin.namespaces().removeAutoTopicCreation(getNamespace());
        }
    }

    @Test
    public void testLookupDoesNotAutoCreateInMissingNamespace() throws Exception {
        String namespace = SharedPulsarCluster.TENANT_NAME + "/missing-"
                + UUID.randomUUID().toString().substring(0, 8);
        String topic = "topic://" + namespace + "/t1";

        assertLookupNotFound(topic, "Namespace not found");

        admin.namespaces().createNamespace(namespace, Set.of(SharedPulsarCluster.CLUSTER_NAME));
        try {
            assertTrue(admin.scalableTopics().listScalableTopics(namespace).isEmpty());
        } finally {
            admin.namespaces().deleteNamespace(namespace, true);
        }
    }

    @Test
    public void testLookupDoesNotAutoCreateInMissingTenant() throws Exception {
        String tenant = "missing-" + UUID.randomUUID().toString().substring(0, 8);
        assertLookupNotFound("topic://" + tenant + "/ns/t1", "Namespace not found");
    }

    @Test
    public void testLookupDoesNotAutoCreateInDeletedNamespace() throws Exception {
        String namespace = createNewNamespace();
        getPulsar().getPulsarResources().getNamespaceResources().setPolicies(NamespaceName.get(namespace),
                policies -> {
                    policies.deleted = true;
                    return policies;
                });

        assertLookupNotFound("topic://" + namespace + "/t1", "Scalable topic not found");
    }

    private void assertLookupNotFound(String topic, String expectedMessagePart) throws Exception {
        @Cleanup
        PulsarClientImpl client = (PulsarClientImpl) newPulsarClient();
        ClientCnx cnx = client.getConnectionToServiceUrl().get(10, TimeUnit.SECONDS);
        long sessionId = ThreadLocalRandom.current().nextLong();
        CompletableFuture<LookupOutcome> outcome = new CompletableFuture<>();
        cnx.registerDagWatchSession(sessionId, new org.apache.pulsar.client.impl.DagWatchSession() {
            @Override
            public void onUpdate(ScalableTopicDAG dag, String resolvedTopicName) {
                outcome.complete(new LookupOutcome(null, null));
            }

            @Override
            public void onError(ServerError error, String message) {
                outcome.complete(new LookupOutcome(error, message));
            }

            @Override
            public void connectionClosed() {
                outcome.completeExceptionally(new IllegalStateException("connection closed"));
            }
        });
        try {
            cnx.ctx().writeAndFlush(Commands.newScalableTopicLookup(sessionId, topic, true)).sync();
            LookupOutcome result = outcome.get(10, TimeUnit.SECONDS);
            assertEquals(result.error(), ServerError.TopicNotFound, "lookup outcome of " + topic);
            assertNotNull(result.message());
            assertTrue(result.message().contains(expectedMessagePart), result.message());
        } finally {
            cnx.removeDagWatchSession(sessionId);
        }
        assertTrue(getPulsar().getPulsarResources().getScalableTopicResources()
                .getScalableTopicMetadataAsync(TopicName.get(topic)).get().isEmpty(),
                "scalable topic metadata must not be created for " + topic);
    }

    private record LookupOutcome(ServerError error, String message) {
    }
}
