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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.pulsar.broker.service.BrokerServiceException.TopicFencedException;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.admin.PulsarAdminException.ServerSideErrorException;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.PulsarClientException.LookupException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.common.schema.SchemaType;
import org.awaitility.Awaitility;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class UnsubscribeFromClosingTopicTest extends SharedPulsarBaseTest {

    @Test(timeOut = 60_000)
    public void testUnsubscribeSucceedsAfterTopicIsLoadedAgain() throws Exception {
        String topic = newTopicName();
        admin.topics().createNonPartitionedTopic(topic);
        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic).subscriptionName("sub").subscribe();
        PersistentTopic closing = (PersistentTopic) getTopicReference(topic).orElseThrow();
        // The first of the two steps of a transfer to another broker keeps the clients connected.
        closing.close(false, false).get(30, TimeUnit.SECONDS);

        assertThatThrownBy(consumer::unsubscribe).isInstanceOf(LookupException.class)
                .hasMessageContaining("Topic is closed");
        assertThatThrownBy(() -> admin.topics().deleteSubscription(topic, "sub", true))
                .isInstanceOf(ServerSideErrorException.class);

        // The second step disconnects the consumer, which subscribes to the topic that is loaded again.
        closing.close(true, false).get(30, TimeUnit.SECONDS);
        Awaitility.await().untilAsserted(() -> assertThat(getTopicReference(topic)).hasValueSatisfying(loaded -> {
            assertThat(loaded).isNotSameAs(closing);
            assertThat(loaded.getSubscription("sub").getConsumers()).hasSize(1);
        }));
        Awaitility.await().untilAsserted(() -> assertThat(consumer.isConnected()).isTrue());
        consumer.unsubscribe();
        assertThat(admin.topics().getSubscriptions(topic)).isEmpty();
    }

    @Test(timeOut = 60_000)
    public void testUnsubscribeWhileTopicIsClosing() throws Exception {
        String topic = newTopicName();
        admin.topics().createNonPartitionedTopic(topic);
        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic).subscriptionName("sub").subscribe();
        CompletableFuture<Void> otherSubscriptionClosed = new CompletableFuture<>();
        PersistentTopic closing = holdCloseOfOtherSubscription(topic, otherSubscriptionClosed);
        CompletableFuture<Void> firstStep = closing.close(false, false);
        assertThat(closing.isClosingOrDeleting()).isTrue();

        // The managed ledger is still open: no other instance of the topic can have been loaded.
        consumer.unsubscribe();

        otherSubscriptionClosed.complete(null);
        firstStep.get(30, TimeUnit.SECONDS);
        closing.close(true, true).get(30, TimeUnit.SECONDS);
        assertThat(admin.topics().getSubscriptions(topic)).containsExactly("other");
    }

    @Test(timeOut = 60_000)
    public void testUnsubscribeAfterFailureOfOvertakenClose() throws Exception {
        String topic = newTopicName();
        admin.topics().createNonPartitionedTopic(topic);
        admin.topics().createSubscription(topic, "sub", MessageId.earliest);
        CompletableFuture<Void> otherSubscriptionClosed = new CompletableFuture<>();
        PersistentTopic closed = holdCloseOfOtherSubscription(topic, otherSubscriptionClosed);
        CompletableFuture<Void> firstStep = closed.close(false, false);
        // The second step closes the managed ledger without waiting for the first one, whose failure comes too late.
        closed.close(true, true);
        Awaitility.await().untilAsserted(() -> assertThat(getTopicReference(topic)).isEmpty());
        Topic reloaded = getTopicIfExists(topic).get(30, TimeUnit.SECONDS).orElseThrow();
        assertThat(reloaded).isNotSameAs(closed);
        otherSubscriptionClosed.completeExceptionally(new IllegalStateException("close failed"));
        assertThat(firstStep).failsWithin(30, TimeUnit.SECONDS);
        assertThat(closed.isClosingOrDeleting()).isFalse();

        assertThat(closed.unsubscribe("sub")).failsWithin(30, TimeUnit.SECONDS)
                .withThrowableOfType(ExecutionException.class).withCauseInstanceOf(TopicFencedException.class);

        admin.topics().unload(topic);
        assertThat(admin.topics().getSubscriptions(topic)).containsExactlyInAnyOrder("sub", "other");
    }

    @Test(timeOut = 60_000)
    public void testDeleteTopicAfterFailureOfSecondStepKeepsSchema() throws Exception {
        String topic = newTopicName();
        admin.topics().createNonPartitionedTopic(topic);
        admin.schemas().createSchema(topic, Schema.STRING.getSchemaInfo());
        admin.topics().createSubscription(topic, "sub", MessageId.earliest);
        PersistentTopic closed = (PersistentTopic) getTopicReference(topic).orElseThrow();
        PersistentSubscription subscription = spy(closed.getSubscription("sub"));
        doReturn(CompletableFuture.failedFuture(new IllegalStateException("disconnect failed")))
                .when(subscription).disconnect(any());
        closed.getSubscriptions().put("sub", subscription);
        closed.close(false, false).get(30, TimeUnit.SECONDS);
        assertThat(closed.close(true, false)).failsWithin(30, TimeUnit.SECONDS);
        // The topic is open again, although its managed ledger is closed.
        assertThat(closed.isClosingOrDeleting()).isFalse();
        assertThat(getTopicReference(topic)).containsSame(closed);

        assertThatThrownBy(() -> admin.topics().delete(topic, true))
                .isInstanceOfSatisfying(PulsarAdminException.class, error -> assertThat(error.getStatusCode())
                        .as("status code of the delete of the closed topic").isEqualTo(503));
        assertThat(admin.schemas().getSchemaInfo(topic).getType()).isEqualTo(SchemaType.STRING);
        assertThat(admin.topics().getSubscriptions(topic)).containsExactly("sub");

        // The topic can be deleted once it is unloaded.
        doCallRealMethod().when(subscription).disconnect(any());
        admin.topics().unload(topic);
        admin.topics().delete(topic, true);
        assertThat(getTopicIfExists(topic).get(30, TimeUnit.SECONDS)).isEmpty();
    }

    /** Adds the subscription "other", whose close in the first step of a transfer ends with the given future. */
    private PersistentTopic holdCloseOfOtherSubscription(String topicName, CompletableFuture<Void> closed)
            throws Exception {
        admin.topics().createSubscription(topicName, "other", MessageId.earliest);
        PersistentTopic topic = (PersistentTopic) getTopicReference(topicName).orElseThrow();
        PersistentSubscription subscription = spy(topic.getSubscription("other"));
        doReturn(closed).when(subscription).close(false, Optional.empty());
        topic.getSubscriptions().put("other", subscription);
        return topic;
    }
}
