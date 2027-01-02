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
package org.apache.pulsar.client.admin;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import org.apache.pulsar.common.policies.data.AuthAction;
import org.apache.pulsar.common.policies.data.AutoScalePolicyOverride;
import org.apache.pulsar.common.policies.data.ScalableSubscriptionType;
import org.apache.pulsar.common.policies.data.ScalableTopicMetadata;
import org.apache.pulsar.common.policies.data.ScalableTopicStats;
import org.apache.pulsar.common.policies.data.SegmentTopicStats;

/**
 * Admin interface for scalable topic management.
 *
 * <p>Scalable topics (topic:// domain) are composed of a DAG of hash-range segments
 * that can be dynamically split and merged.
 */
public interface ScalableTopics {

    /**
     * Get the list of scalable topics under a namespace.
     *
     * @param namespace Namespace name in the format "tenant/namespace"
     * @return list of scalable topic names
     */
    List<String> listScalableTopics(String namespace) throws PulsarAdminException;

    /**
     * Get the list of scalable topics under a namespace asynchronously.
     *
     * @param namespace Namespace name in the format "tenant/namespace"
     * @return list of scalable topic names
     */
    CompletableFuture<List<String>> listScalableTopicsAsync(String namespace);

    /**
     * Get the list of scalable topics under a namespace whose properties contain
     * every key/value pair in {@code propertyFilters} (AND semantics).
     *
     * <p>Backed by the secondary index registered on the topic properties at
     * create/update time. On stores with native index support the lookup uses one
     * filter to narrow the candidate set and verifies the rest on the loaded record;
     * stores without index support fall back to a per-record check.
     *
     * @param namespace       Namespace name in the format "tenant/namespace"
     * @param propertyFilters Property names and exact values that all must match
     * @return list of matching scalable topic names; an empty filter returns the full
     *         namespace listing
     */
    List<String> listScalableTopicsByProperties(String namespace, Map<String, String> propertyFilters)
            throws PulsarAdminException;

    /**
     * Async variant of {@link #listScalableTopicsByProperties(String, Map)}.
     */
    CompletableFuture<List<String>> listScalableTopicsByPropertiesAsync(String namespace,
                                                                         Map<String, String> propertyFilters);

    /**
     * Create a new scalable topic.
     *
     * @param topic              Topic name in the format "tenant/namespace/topic"
     * @param numInitialSegments Number of initial segments (must be >= 1)
     */
    void createScalableTopic(String topic, int numInitialSegments) throws PulsarAdminException;

    /**
     * Create a new scalable topic asynchronously.
     *
     * @param topic              Topic name in the format "tenant/namespace/topic"
     * @param numInitialSegments Number of initial segments (must be >= 1)
     */
    CompletableFuture<Void> createScalableTopicAsync(String topic, int numInitialSegments);

    /**
     * Create a new scalable topic with properties.
     *
     * @param topic              Topic name in the format "tenant/namespace/topic"
     * @param numInitialSegments Number of initial segments (must be >= 1)
     * @param properties         Key-value properties for the topic metadata
     */
    void createScalableTopic(String topic, int numInitialSegments, Map<String, String> properties)
            throws PulsarAdminException;

    /**
     * Create a new scalable topic with properties asynchronously.
     *
     * @param topic              Topic name in the format "tenant/namespace/topic"
     * @param numInitialSegments Number of initial segments (must be >= 1)
     * @param properties         Key-value properties for the topic metadata
     */
    CompletableFuture<Void> createScalableTopicAsync(String topic, int numInitialSegments,
                                                      Map<String, String> properties);

    /**
     * Migrate an existing regular (partitioned or non-partitioned) topic to a scalable topic.
     *
     * <p>The old partitions become sealed parent segments of the new scalable topic and the
     * old topics are terminated; new active segments take over. Fails if the topic is already
     * scalable, if it doesn't exist, or if any legacy v4 client is still connected (unless
     * {@code force} is set).
     *
     * <p>If a migration was interrupted after the topic became scalable, some old topics may still
     * accept writes from v4 clients. Calling this again then terminates them, also without
     * {@code force}.
     *
     * @param topic Topic name in the format "tenant/namespace/topic"
     * @param force Migrate even if legacy v4 clients are still connected
     */
    void migrateToScalable(String topic, boolean force) throws PulsarAdminException;

    /**
     * Migrate an existing regular topic to a scalable topic asynchronously.
     *
     * @param topic Topic name in the format "tenant/namespace/topic"
     * @param force Migrate even if legacy v4 clients are still connected
     */
    CompletableFuture<Void> migrateToScalableAsync(String topic, boolean force);

    /**
     * Get scalable topic metadata.
     *
     * @param topic Topic name in the format "tenant/namespace/topic"
     * @return the scalable topic metadata including segment DAG
     */
    ScalableTopicMetadata getMetadata(String topic) throws PulsarAdminException;

    /**
     * Get scalable topic metadata asynchronously.
     *
     * @param topic Topic name in the format "tenant/namespace/topic"
     * @return the scalable topic metadata including segment DAG
     */
    CompletableFuture<ScalableTopicMetadata> getMetadataAsync(String topic);

    /**
     * Set the per-topic auto split/merge policy override (PIP-483). Overrides the namespace
     * policy and the broker defaults for this topic; unset fields fall through.
     *
     * @param topic    Topic name in the format "tenant/namespace/topic"
     * @param override the override to apply
     */
    void setAutoScalePolicy(String topic, AutoScalePolicyOverride override) throws PulsarAdminException;

    /**
     * Set the per-topic auto split/merge policy override asynchronously.
     *
     * @param topic    Topic name in the format "tenant/namespace/topic"
     * @param override the override to apply
     */
    CompletableFuture<Void> setAutoScalePolicyAsync(String topic, AutoScalePolicyOverride override);

    /**
     * Get the per-topic auto split/merge policy override.
     *
     * @param topic Topic name in the format "tenant/namespace/topic"
     * @return the override, or {@code null} if none is set
     */
    AutoScalePolicyOverride getAutoScalePolicy(String topic) throws PulsarAdminException;

    /**
     * Get the per-topic auto split/merge policy override asynchronously.
     *
     * @param topic Topic name in the format "tenant/namespace/topic"
     * @return the override, or {@code null} if none is set
     */
    CompletableFuture<AutoScalePolicyOverride> getAutoScalePolicyAsync(String topic);

    /**
     * Remove the per-topic auto split/merge policy override, letting the namespace policy
     * and broker defaults apply.
     *
     * @param topic Topic name in the format "tenant/namespace/topic"
     */
    void removeAutoScalePolicy(String topic) throws PulsarAdminException;

    /**
     * Remove the per-topic auto split/merge policy override asynchronously.
     *
     * @param topic Topic name in the format "tenant/namespace/topic"
     */
    CompletableFuture<Void> removeAutoScalePolicyAsync(String topic);

    /**
     * Get permissions on a scalable topic.
     *
     * <p>Retrieve the effective permissions for a scalable topic. These permissions are defined by the
     * permissions set at the namespace level combined (union) with any eventual specific permission set on
     * the topic, and apply to every segment of the topic.
     *
     * <p>Response Example:
     *
     * <pre>
     * <code>{
     *   "role-1" : [ "produce" ],
     *   "role-2" : [ "consume" ]
     * }</code>
     * </pre>
     *
     * @param topic Topic name in the format "tenant/namespace/topic"
     * @return a map of roles and their permissions
     * @throws PulsarAdminException.NotAuthorizedException Don't have admin permission
     * @throws PulsarAdminException.NotFoundException Scalable topic does not exist
     * @throws PulsarAdminException Unexpected error
     */
    Map<String, Set<AuthAction>> getPermissions(String topic) throws PulsarAdminException;

    /**
     * Get permissions on a scalable topic asynchronously.
     *
     * @param topic Topic name in the format "tenant/namespace/topic"
     * @return a map of roles and their permissions
     */
    CompletableFuture<Map<String, Set<AuthAction>>> getPermissionsAsync(String topic);

    /**
     * Grant a new permission to a client role on a scalable topic. The permission applies to every segment
     * of the topic.
     *
     * <p>Request parameter example:
     *
     * <pre>
     * <code>["produce", "consume"]</code>
     * </pre>
     *
     * @param topic   Topic name in the format "tenant/namespace/topic"
     * @param role    Client role to which grant permission
     * @param actions Auth actions (produce and consume)
     * @throws PulsarAdminException.NotAuthorizedException Don't have admin permission
     * @throws PulsarAdminException.NotFoundException Scalable topic does not exist
     * @throws PulsarAdminException.ConflictException Concurrent modification
     * @throws PulsarAdminException Unexpected error
     */
    void grantPermission(String topic, String role, Set<AuthAction> actions) throws PulsarAdminException;

    /**
     * Grant a new permission to a client role on a scalable topic asynchronously.
     *
     * @param topic   Topic name in the format "tenant/namespace/topic"
     * @param role    Client role to which grant permission
     * @param actions Auth actions (produce and consume)
     */
    CompletableFuture<Void> grantPermissionAsync(String topic, String role, Set<AuthAction> actions);

    /**
     * Revoke the permissions granted to a client role on a scalable topic. Permissions granted at the
     * namespace level are not affected.
     *
     * @param topic Topic name in the format "tenant/namespace/topic"
     * @param role  Client role to which remove permission
     * @throws PulsarAdminException.NotAuthorizedException Don't have admin permission
     * @throws PulsarAdminException.NotFoundException Scalable topic does not exist
     * @throws PulsarAdminException Unexpected error
     */
    void revokePermissions(String topic, String role) throws PulsarAdminException;

    /**
     * Revoke the permissions granted to a client role on a scalable topic asynchronously.
     *
     * @param topic Topic name in the format "tenant/namespace/topic"
     * @param role  Client role to which remove permission
     */
    CompletableFuture<Void> revokePermissionsAsync(String topic, String role);

    /**
     * Delete a scalable topic and all its underlying segment topics.
     *
     * @param topic Topic name in the format "tenant/namespace/topic"
     * @param force Force deletion even if topic has active subscriptions
     */
    void deleteScalableTopic(String topic, boolean force) throws PulsarAdminException;

    /**
     * Delete a scalable topic and all its underlying segment topics asynchronously.
     *
     * @param topic Topic name in the format "tenant/namespace/topic"
     * @param force Force deletion even if topic has active subscriptions
     */
    CompletableFuture<Void> deleteScalableTopicAsync(String topic, boolean force);

    /**
     * Delete a scalable topic and all its underlying segment topics.
     *
     * @param topic Topic name in the format "tenant/namespace/topic"
     */
    default void deleteScalableTopic(String topic) throws PulsarAdminException {
        deleteScalableTopic(topic, false);
    }

    /**
     * Delete a scalable topic and all its underlying segment topics asynchronously.
     *
     * @param topic Topic name in the format "tenant/namespace/topic"
     */
    default CompletableFuture<Void> deleteScalableTopicAsync(String topic) {
        return deleteScalableTopicAsync(topic, false);
    }

    /**
     * Get the stats of a scalable topic as a whole: the segment DAG with per-segment load,
     * every subscription with its backlog broken down across segments, and the producers
     * attached to the topic.
     *
     * @param topic Topic name in the format "tenant/namespace/topic"
     * @return the aggregated stats
     */
    ScalableTopicStats getStats(String topic) throws PulsarAdminException;

    /**
     * Get the stats of a scalable topic as a whole, asynchronously.
     */
    CompletableFuture<ScalableTopicStats> getStatsAsync(String topic);

    /**
     * Start offloading closed ledgers for every segment in a snapshot of the topic layout.
     * Includes the last ledger of a terminated segment. If any trigger fails, the call fails but
     * other segments may still be offloading. Check {@link #offloadStatus} before retrying.
     */
    void triggerOffload(String topic) throws PulsarAdminException;

    /** Asynchronous version of {@link #triggerOffload}. */
    CompletableFuture<Void> triggerOffloadAsync(String topic);

    /** Start offloading closed ledgers for one segment. */
    void triggerSegmentOffload(String topic, long segmentId) throws PulsarAdminException;

    /** Asynchronous version of {@link #triggerSegmentOffload}. */
    CompletableFuture<Void> triggerSegmentOffloadAsync(String topic, long segmentId);

    /**
     * Get the latest offload status keyed by segment ID for all segments in the current layout.
     * If any status cannot be retrieved, the call fails. Use {@link #segmentOffloadStatus}
     * to query individual segments in that case.
     */
    Map<Long, OffloadProcessStatus> offloadStatus(String topic) throws PulsarAdminException;

    /** Asynchronous version of {@link #offloadStatus}. */
    CompletableFuture<Map<Long, OffloadProcessStatus>> offloadStatusAsync(String topic);

    /** Get the latest offload status for one segment. */
    OffloadProcessStatus segmentOffloadStatus(String topic, long segmentId) throws PulsarAdminException;

    /** Asynchronous version of {@link #segmentOffloadStatus}. */
    CompletableFuture<OffloadProcessStatus> segmentOffloadStatusAsync(String topic, long segmentId);

    /**
     * Get the stats of a single segment of a scalable topic: the {@link SegmentTopicStats} of
     * the topic backing the segment, as served by its owning broker.
     *
     * @param topic     Topic name in the format "tenant/namespace/topic"
     * @param segmentId ID of the segment, as listed in the topic metadata or stats
     * @return the segment's topic stats
     */
    SegmentTopicStats getSegmentStats(String topic, long segmentId) throws PulsarAdminException;

    /**
     * Get the stats of a single segment of a scalable topic, asynchronously.
     */
    CompletableFuture<SegmentTopicStats> getSegmentStatsAsync(String topic, long segmentId);

    /**
     * Get the stats of a single segment of a scalable topic, addressed by its name as listed
     * in the topic stats: {@code segment://tenant/namespace/topic/<hashStart>-<hashEnd>-<segmentId>}.
     * The name carries the parent topic and the segment ID, so this is equivalent to
     * {@link #getSegmentStats(String, long)} for that segment.
     *
     * @param segmentTopic Full segment name ({@code segment://tenant/namespace/topic/descriptor})
     * @return the segment's topic stats
     */
    SegmentTopicStats getSegmentStats(String segmentTopic) throws PulsarAdminException;

    /**
     * Get the stats of a single segment of a scalable topic by its name, asynchronously.
     */
    CompletableFuture<SegmentTopicStats> getSegmentStatsAsync(String segmentTopic);

    /**
     * Create a subscription on a scalable topic. The controller leader propagates the
     * subscription to all active segment topics.
     *
     * @param topic        Topic name in the format "tenant/namespace/topic"
     * @param subscription Name of the subscription to create
     * @param type         Subscription type: {@link ScalableSubscriptionType#STREAM} for
     *                     controller-managed ordered subscriptions, or
     *                     {@link ScalableSubscriptionType#QUEUE} for unordered per-segment
     *                     fan-out.
     */
    void createSubscription(String topic, String subscription, ScalableSubscriptionType type)
            throws PulsarAdminException;

    /**
     * Create a subscription on a scalable topic asynchronously.
     */
    CompletableFuture<Void> createSubscriptionAsync(String topic, String subscription,
                                                     ScalableSubscriptionType type);

    /**
     * Delete a subscription from a scalable topic. Removes the subscription from every segment topic.
     *
     * <p>Fails with {@link PulsarAdminException.PreconditionFailedException} if the subscription has active
     * consumers: close them and call it again. Also fails if a segment can't delete the subscription. It may
     * have been deleted from other segments after a failure.
     *
     * @param topic        Topic name in the format "tenant/namespace/topic"
     * @param subscription Name of the subscription to delete
     */
    void deleteSubscription(String topic, String subscription) throws PulsarAdminException;

    /**
     * Delete a subscription from a scalable topic asynchronously.
     */
    CompletableFuture<Void> deleteSubscriptionAsync(String topic, String subscription);

    /**
     * Reset a subscription's cursor across every segment to the given wall-clock
     * timestamp. The controller uses each segment's recorded sealed-time window to
     * dispatch the cheapest per-segment op.
     *
     * @param topic        Topic name in the format "tenant/namespace/topic"
     * @param subscription Subscription name
     * @param timestampMs  Wall-clock millis since the unix epoch
     */
    void seekSubscription(String topic, String subscription, long timestampMs)
            throws PulsarAdminException;

    /**
     * Reset a subscription's cursor across every segment, asynchronously.
     */
    CompletableFuture<Void> seekSubscriptionAsync(String topic, String subscription,
                                                   long timestampMs);

    /**
     * Skip every undelivered message on the subscription, across every segment in the
     * DAG (advance each per-segment cursor to the end).
     *
     * @param topic        Topic name in the format "tenant/namespace/topic"
     * @param subscription Subscription name
     */
    void clearBacklog(String topic, String subscription) throws PulsarAdminException;

    /**
     * Skip every undelivered message on the subscription, asynchronously.
     */
    CompletableFuture<Void> clearBacklogAsync(String topic, String subscription);

    /**
     * Split a segment into two halves.
     *
     * @param topic     Topic name in the format "tenant/namespace/topic"
     * @param segmentId ID of the segment to split
     */
    void splitSegment(String topic, long segmentId) throws PulsarAdminException;

    /**
     * Split a segment into two halves asynchronously.
     *
     * @param topic     Topic name in the format "tenant/namespace/topic"
     * @param segmentId ID of the segment to split
     */
    CompletableFuture<Void> splitSegmentAsync(String topic, long segmentId);

    /**
     * Rebucket a segment: roll it over to a same-range successor segment with the given
     * entry-bucket count (PIP-486). The sealed predecessor drains under its old buckets while
     * the successor takes new writes under the new ones.
     *
     * @param topic       Topic name in the format "tenant/namespace/topic"
     * @param segmentId   ID of the segment to rebucket
     * @param bucketCount entry-bucket count for the successor segment
     */
    void rebucketSegment(String topic, long segmentId, int bucketCount) throws PulsarAdminException;

    /**
     * Rebucket a segment asynchronously.
     *
     * @param topic       Topic name in the format "tenant/namespace/topic"
     * @param segmentId   ID of the segment to rebucket
     * @param bucketCount entry-bucket count for the successor segment
     */
    CompletableFuture<Void> rebucketSegmentAsync(String topic, long segmentId, int bucketCount);

    /**
     * Merge two adjacent segments into one.
     *
     * @param topic      Topic name in the format "tenant/namespace/topic"
     * @param segmentId1 First segment ID to merge
     * @param segmentId2 Second segment ID to merge
     */
    void mergeSegments(String topic, long segmentId1, long segmentId2) throws PulsarAdminException;

    /**
     * Merge two adjacent segments into one asynchronously.
     *
     * @param topic      Topic name in the format "tenant/namespace/topic"
     * @param segmentId1 First segment ID to merge
     * @param segmentId2 Second segment ID to merge
     */
    CompletableFuture<Void> mergeSegmentsAsync(String topic, long segmentId1, long segmentId2);

    // --- Segment topic operations ---

    /**
     * Create a segment topic on the broker that owns its namespace bundle.
     * Optionally creates subscriptions on the new segment.
     *
     * @param segmentTopic Full segment topic name (segment://tenant/namespace/topic/descriptor)
     * @param subscriptions Optional list of subscription names to create at earliest position
     */
    void createSegment(String segmentTopic, List<String> subscriptions) throws PulsarAdminException;

    /**
     * Create a segment topic asynchronously.
     */
    CompletableFuture<Void> createSegmentAsync(String segmentTopic, List<String> subscriptions);

    /**
     * Terminate a segment topic so that no more messages can be published to it.
     *
     * @param segmentTopic Full segment topic name (segment://tenant/namespace/topic/descriptor)
     */
    void terminateSegment(String segmentTopic) throws PulsarAdminException;

    /**
     * Terminate a segment topic asynchronously.
     */
    CompletableFuture<Void> terminateSegmentAsync(String segmentTopic);

    /**
     * Delete a segment topic.
     *
     * @param segmentTopic Full segment topic name (segment://tenant/namespace/topic/descriptor)
     * @param force Force deletion even if topic has active producers/subscriptions
     */
    void deleteSegment(String segmentTopic, boolean force) throws PulsarAdminException;

    /**
     * Delete a segment topic asynchronously.
     */
    CompletableFuture<Void> deleteSegmentAsync(String segmentTopic, boolean force);

    /**
     * Create a subscription cursor on the given segment topic at the earliest position.
     * The call routes to the broker that owns the segment.
     *
     * <p>Used internally by {@link org.apache.pulsar.broker.service.scalable.ScalableTopicController
     * ScalableTopicController} to fan a new scalable-topic subscription out across every
     * active segment so a future consumer doesn't drop the backlog.
     *
     * @param segmentTopic Full segment topic name ({@code segment://tenant/namespace/topic/descriptor})
     * @param subscription Subscription name
     */
    CompletableFuture<Void> createSegmentSubscriptionAsync(String segmentTopic, String subscription);

    /**
     * As {@link #createSegmentSubscriptionAsync(String, String)}, with the properties of the subscription. A
     * subscription that already exists keeps its own properties. A broker that predates this method creates the
     * subscription without the properties.
     *
     * @param segmentTopic Full segment topic name ({@code segment://tenant/namespace/topic/descriptor})
     * @param subscription Subscription name
     * @param subscriptionProperties Properties of the subscription
     */
    CompletableFuture<Void> createSegmentSubscriptionAsync(String segmentTopic, String subscription,
                                                           Map<String, String> subscriptionProperties);

    /**
     * Delete a subscription cursor on the given segment topic. The call routes to the broker
     * that owns the segment.
     *
     * <p>Used internally by {@link org.apache.pulsar.broker.service.scalable.ScalableTopicController
     * ScalableTopicController} when a scalable-topic subscription is deleted, so no orphan
     * cursors remain on any segment in the DAG.
     *
     * @param segmentTopic Full segment topic name ({@code segment://tenant/namespace/topic/descriptor})
     * @param subscription Subscription name
     */
    CompletableFuture<Void> deleteSegmentSubscriptionAsync(String segmentTopic, String subscription);

    /**
     * Returns the number of unconsumed entries in the given subscription's cursor on the
     * segment topic — i.e. the per-subscription backlog. The call routes to the broker
     * that owns the segment topic, so it works whether the caller is colocated with the
     * segment or not.
     *
     * <p>Used internally by the {@link org.apache.pulsar.broker.service.scalable.SubscriptionCoordinator
     * SubscriptionCoordinator} to detect when a sealed parent has been drained and its
     * children can be unblocked. Callers can also use it for diagnostics; a returned
     * {@code 0} on a sealed segment indicates the subscription has nothing left to
     * consume there.
     *
     * @param segmentTopic Full segment topic name ({@code segment://tenant/namespace/topic/descriptor})
     * @param subscription Subscription name
     */
    CompletableFuture<Long> getSegmentSubscriptionBacklogAsync(String segmentTopic,
                                                                String subscription);

    /**
     * Reset the segment topic's subscription cursor to the given wall-clock timestamp.
     * Routes to the broker that owns the segment topic.
     *
     * <p>Used internally by the parent-topic seek operation in
     * {@link org.apache.pulsar.broker.service.scalable.ScalableTopicController
     * ScalableTopicController}: the controller classifies each segment by its
     * {@code [createdAtMs, sealedAtMs)} window against the requested timestamp and
     * dispatches per-segment seek / skip-all calls.
     *
     * @param segmentTopic Full segment topic name ({@code segment://tenant/namespace/topic/descriptor})
     * @param subscription Subscription name
     * @param timestampMs Wall-clock millis since the unix epoch
     */
    CompletableFuture<Void> seekSegmentSubscriptionAsync(String segmentTopic, String subscription,
                                                          long timestampMs);

    /**
     * Skip every undelivered message on the segment topic's subscription — advance the
     * cursor to the end of the segment.
     *
     * @param segmentTopic Full segment topic name ({@code segment://tenant/namespace/topic/descriptor})
     * @param subscription Subscription name
     */
    CompletableFuture<Void> clearSegmentSubscriptionBacklogAsync(String segmentTopic,
                                                                  String subscription);
}
