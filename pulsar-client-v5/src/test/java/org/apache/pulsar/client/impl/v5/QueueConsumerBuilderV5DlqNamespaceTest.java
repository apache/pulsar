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
package org.apache.pulsar.client.impl.v5;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import com.google.common.util.concurrent.MoreExecutors;
import io.netty.util.Timer;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.client.api.v5.PulsarClientException;
import org.apache.pulsar.client.api.v5.config.DeadLetterPolicy;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * A namespace queue consumer watches every scalable topic in its namespace, including the
 * dead-letter topics it writes to, so a dead-letter policy whose DLQ resolves inside the
 * watched namespace (the default) must be rejected at subscribe time instead of letting
 * the consumer consume its own DLQ. An explicit DLQ outside the namespace is accepted and
 * reaches the multi-topic consumer creation path. Unusable DLQ names (unparseable or
 * non-persistent) are likewise rejected up front rather than failing per message in the
 * receive loop forever.
 */
public class QueueConsumerBuilderV5DlqNamespaceTest {

    private static QueueConsumerBuilderV5<byte[]> namespaceBuilder(String deadLetterTopic) {
        QueueConsumerBuilderV5<byte[]> builder =
                new QueueConsumerBuilderV5<>(mock(PulsarClientV5.class), Schema.bytes());
        builder.namespace("tenant/ns").subscriptionName("sub");
        DeadLetterPolicy.Builder policy = DeadLetterPolicy.builder().maxRedeliverCount(3);
        if (deadLetterTopic != null) {
            policy.deadLetterTopic(deadLetterTopic);
        }
        builder.deadLetterPolicy(policy.build());
        return builder;
    }

    private static Throwable subscribeFailure(QueueConsumerBuilderV5<byte[]> builder) throws Exception {
        try {
            builder.subscribeAsync().get(5, TimeUnit.SECONDS);
            fail("subscribeAsync should have failed");
            return null;
        } catch (ExecutionException e) {
            return e.getCause();
        }
    }

    @DataProvider(name = "dlqInWatchedNamespace")
    public Object[][] dlqInWatchedNamespace() {
        return new Object[][] {
            {null},
            {""},
            {"topic://tenant/ns/orders-DLQ"},
            {"persistent://tenant/ns/orders-DLQ"},
            {"tenant/ns/orders-DLQ"},
            {"topic://tenant/ns/orders-DLQ-partition-0"},
        };
    }

    @Test(dataProvider = "dlqInWatchedNamespace")
    public void testRejectsDlqInsideWatchedNamespace(String deadLetterTopic) throws Exception {
        Throwable cause = subscribeFailure(namespaceBuilder(deadLetterTopic));
        assertTrue(cause instanceof PulsarClientException.InvalidConfigurationException,
                "expected InvalidConfigurationException, got: " + cause);
        assertTrue(cause.getMessage().contains("outside the watched namespace"),
                "error must explain the DLQ placement: " + cause.getMessage());
    }

    @DataProvider(name = "unusableDlq")
    public Object[][] unusableDlq() {
        return new Object[][] {
            {"a/b"},
            {"non-persistent://other/ns/dlq"},
        };
    }

    @Test(dataProvider = "unusableDlq")
    public void testRejectsUnusableDlqTopicAtSubscribe(String deadLetterTopic) throws Exception {
        Throwable cause = subscribeFailure(namespaceBuilder(deadLetterTopic));
        assertTrue(cause instanceof PulsarClientException.InvalidConfigurationException,
                "expected InvalidConfigurationException, got: " + cause);
        assertTrue(cause.getMessage().contains("not a usable topic name"),
                "error must name the unusable DLQ topic: " + cause.getMessage());
    }

    private static PulsarClientV5 clientWithoutBroker() {
        PulsarClientImpl v4 = mock(PulsarClientImpl.class);
        PulsarClientV5 client = mock(PulsarClientV5.class);
        ExecutorProvider external = mock(ExecutorProvider.class);
        when(client.v4Client()).thenReturn(v4);
        when(v4.externalExecutorProvider()).thenReturn(external);
        when(external.getExecutor()).thenReturn(MoreExecutors.newDirectExecutorService());
        when(v4.timer()).thenReturn(mock(Timer.class));
        when(v4.getAnyBrokerProxyConnection()).thenReturn(
                CompletableFuture.failedFuture(new RuntimeException("no broker in test")));
        when(v4.getConnection(anyString())).thenReturn(
                CompletableFuture.failedFuture(new RuntimeException("no broker in test")));
        return client;
    }

    @Test
    public void testRejectsRetryLetterTopicAtSubscribe() throws Exception {
        DeadLetterPolicy policy = DeadLetterPolicy.builder().maxRedeliverCount(3)
                .deadLetterTopic("topic://tenant/other-ns/orders-DLQ")
                .retryLetterTopic("topic://tenant/ns/orders-RETRY").build();
        PulsarClientV5 client = clientWithoutBroker();
        QueueConsumerBuilderV5<byte[]> singleTopic = new QueueConsumerBuilderV5<>(client, Schema.bytes())
                .topic("topic://tenant/ns/orders").subscriptionName("sub").deadLetterPolicy(policy);
        assertThat(subscribeFailure(singleTopic))
                .isInstanceOf(PulsarClientException.InvalidConfigurationException.class)
                .hasMessageContaining("retryLetterTopic");

        QueueConsumerBuilderV5<byte[]> namespace = new QueueConsumerBuilderV5<>(client, Schema.bytes())
                .namespace("tenant/ns").subscriptionName("sub").deadLetterPolicy(policy);
        assertThatThrownBy(namespace::subscribe)
                .isInstanceOf(PulsarClientException.InvalidConfigurationException.class)
                .hasMessageContaining("retryLetterTopic");
    }

    @Test
    public void testExplicitDlqOutsideWatchedNamespacePassesGuard() throws Exception {
        // No broker in this test: creation must get past the DLQ guard and fail only when
        // the namespace watcher tries to reach a broker.
        QueueConsumerBuilderV5<byte[]> builder = new QueueConsumerBuilderV5<>(clientWithoutBroker(), Schema.bytes());
        builder.namespace("tenant/ns").subscriptionName("sub")
                .deadLetterPolicy(DeadLetterPolicy.builder().maxRedeliverCount(3)
                        .deadLetterTopic("topic://tenant/other-ns/orders-DLQ").build());

        Throwable cause = subscribeFailure(builder);
        assertFalse(cause instanceof PulsarClientException.InvalidConfigurationException,
                "DLQ outside the watched namespace must pass the guard, got: " + cause);
        StringBuilder chain = new StringBuilder();
        for (Throwable t = cause; t != null; t = t.getCause()) {
            chain.append(t.getMessage()).append('\n');
        }
        assertTrue(chain.toString().contains("no broker in test"),
                "failure must come from reaching the broker, got: " + chain);
    }
}
