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

import io.netty.handler.codec.haproxy.HAProxyMessage;
import io.netty.util.concurrent.Promise;
import java.net.SocketAddress;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;
import org.apache.pulsar.broker.authentication.AuthenticationDataSource;
import org.apache.pulsar.broker.authentication.AuthenticationDataSubscription;
import org.apache.pulsar.broker.loadbalance.extensions.data.BrokerLookupData;
import org.apache.pulsar.common.api.proto.FeatureFlags;
import org.apache.pulsar.common.api.proto.ScalableConsumerAssignment;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.TopicOperation;

public interface TransportCnx {

    String getClientVersion();
    String getProxyVersion();

    SocketAddress clientAddress();

    String clientSourceAddressAndPort();

    BrokerService getBrokerService();

    PulsarCommandSender getCommandSender();

    boolean isBatchMessageCompatibleVersion();

    /**
     * The security role for this connection.
     *
     * @return the role
     */
    String getAuthRole();

    AuthenticationDataSource getAuthenticationData();

    /**
     * Check whether an existing producer or consumer of this connection is still allowed to perform its operation on
     * the topic. Must only be called when the broker has an authorization service.
     *
     * @param topicName the topic of the producer or consumer
     * @param subscriptionName the subscription of the consumer, null for a producer
     * @param operation the operation to check
     * @param role the role the producer or consumer was created with; an implementation that knows all roles of the
     *             connection may check those instead
     * @return a future with true when the operation is still allowed
     */
    default CompletableFuture<Boolean> isTopicOperationStillAllowed(TopicName topicName, String subscriptionName,
                                                                    TopicOperation operation, String role) {
        AuthenticationDataSource authData = getAuthenticationData();
        if (subscriptionName != null) {
            authData = new AuthenticationDataSubscription(authData, subscriptionName);
        }
        return getBrokerService().getAuthorizationService()
                .allowTopicOperationAsync(topicName, operation, role, authData);
    }

    boolean isActive();

    boolean isWritable();

    void completedSendOperation(boolean isNonPersistentTopic, int msgSize);

    void removedProducer(Producer producer);

    default void notifyProducerClosed(Producer producer) {
    }

    /**
     * Run {@link #notifyProducerClosed} on the connection event loop, so plugin code does not run under the caller's
     * topic/subscription locks. If the event loop rejects the task (shutdown), it runs on the calling thread, which
     * may hold those locks; see {@link #executeOrRunInline}.
     */
    default void scheduleNotifyProducerClosed(Producer producer) {
        executeOrRunInline(() -> notifyProducerClosed(producer));
    }

    void closeProducer(Producer producer);
    void closeProducer(Producer producer, Optional<BrokerLookupData> assignedBrokerLookupData);

    void execute(Runnable runnable);

    void removedConsumer(Consumer consumer);

    default void notifyConsumerClosed(Consumer consumer) {
    }

    /**
     * Run {@link #notifyConsumerClosed} on the connection event loop, so plugin code does not run under the caller's
     * topic/subscription locks. If the event loop rejects the task (shutdown), it runs on the calling thread, which
     * may hold those locks; see {@link #executeOrRunInline}.
     */
    default void scheduleNotifyConsumerClosed(Consumer consumer) {
        executeOrRunInline(() -> notifyConsumerClosed(consumer));
    }

    /**
     * Queues the task on the connection event loop, or runs it on the calling thread if the event loop rejects it
     * (it is shutting down), so lifecycle callbacks are not lost at shutdown. In that case the task runs under any
     * locks the caller holds (e.g. the topic or subscription lock in {@code Producer#closeNow} or
     * {@code Consumer#close}).
     */
    default void executeOrRunInline(Runnable task) {
        try {
            execute(task);
        } catch (RejectedExecutionException e) {
            task.run();
        }
    }

    void closeConsumer(Consumer consumer, Optional<BrokerLookupData> assignedBrokerLookupData);

    boolean isPreciseDispatcherFlowControl();

    Promise<Void> newPromise();

    boolean hasHAProxyMessage();

    HAProxyMessage getHAProxyMessage();

    String clientSourceAddress();

    /***
     * Check if the connection is still alive
     * by actively sending a Ping message to the client.
     *
     * @return a completable future where the result is true if the connection is alive, false otherwise. The result
     * is empty if the connection liveness check is disabled.
     */
    CompletableFuture<Optional<Boolean>> checkConnectionLiveness();

    /**
     * Get the throttle tracker for this connection.
     */
    ServerCnxThrottleTracker getThrottleTracker();

    FeatureFlags getFeatures();

    default boolean isClientSupportsReplDedupByLidAndEid() {
        return getFeatures() != null && getFeatures().hasSupportsReplDedupByLidAndEid()
                && getFeatures().isSupportsReplDedupByLidAndEid();
    }

    /**
     * Send a scalable-topic consumer an assignment pushed by its controller: as the response to the
     * consumer's subscribe while that is unanswered on this connection, as an assignment update
     * otherwise.
     */
    void sendScalableConsumerAssignment(long consumerId, ScalableConsumerAssignment assignment);

    /**
     * Make a scalable-topic consumer subscribe again: the controller holding its session stopped
     * serving as the leader, and the consumer must subscribe with the one that leads now.
     */
    void closeScalableConsumerSession(long consumerId);
}
