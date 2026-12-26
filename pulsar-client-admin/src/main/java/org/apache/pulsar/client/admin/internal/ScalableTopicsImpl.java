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
package org.apache.pulsar.client.admin.internal;

import jakarta.ws.rs.client.Entity;
import jakarta.ws.rs.client.WebTarget;
import jakarta.ws.rs.core.GenericType;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response.Status;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import org.apache.pulsar.client.admin.OffloadProcessStatus;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.admin.PulsarAdminException.PreconditionFailedException;
import org.apache.pulsar.client.admin.ScalableTopics;
import org.apache.pulsar.client.api.Authentication;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.AuthAction;
import org.apache.pulsar.common.policies.data.AutoScalePolicyOverride;
import org.apache.pulsar.common.policies.data.ScalableTopicMetadata;
import org.apache.pulsar.common.policies.data.ScalableTopicStats;
import org.apache.pulsar.common.policies.data.SegmentTopicStats;
import org.apache.pulsar.common.scalable.SegmentTopicName;
import org.apache.pulsar.common.util.FutureUtil;
import org.glassfish.jersey.uri.UriComponent;

public class ScalableTopicsImpl extends BaseResource implements ScalableTopics {
    private final WebTarget adminScalable;
    private final WebTarget adminSegments;

    public ScalableTopicsImpl(WebTarget web, Authentication auth, long requestTimeoutMs) {
        super(auth, requestTimeoutMs);
        adminScalable = web.path("/admin/v2/scalable");
        adminSegments = web.path("/admin/v2/segments");
    }

    private WebTarget namespacePath(NamespaceName ns) {
        return adminScalable.path(ns.getTenant()).path(ns.getLocalName());
    }

    private WebTarget topicPath(TopicName tn) {
        return topicPath(adminScalable, tn);
    }

    private static WebTarget topicPath(WebTarget root, TopicName tn) {
        return root.path(tn.getTenant()).path(tn.getNamespacePortion())
                .path(UriComponent.encode(tn.getLocalName(), UriComponent.Type.PATH_SEGMENT));
    }

    private WebTarget segmentPath(TopicName tn) {
        return topicPath(adminSegments, tn).path(tn.getSegmentDescriptor());
    }

    private WebTarget subscriptionPath(TopicName tn, String subscription) {
        return topicPath(tn).path("subscriptions")
                .path(UriComponent.encode(subscription, UriComponent.Type.PATH_SEGMENT));
    }

    private WebTarget segmentSubscriptionPath(TopicName tn, String subscription) {
        return segmentPath(tn).path("subscription")
                .path(UriComponent.encode(subscription, UriComponent.Type.PATH_SEGMENT));
    }

    // --- List ---

    @Override
    public List<String> listScalableTopics(String namespace) throws PulsarAdminException {
        return sync(() -> listScalableTopicsAsync(namespace));
    }

    @Override
    public CompletableFuture<List<String>> listScalableTopicsAsync(String namespace) {
        return FutureUtil.supplySafely(() -> {
            NamespaceName ns = NamespaceName.get(namespace);
            return asyncGetRequest(namespacePath(ns), new GenericType<List<String>>() {});
        });
    }

    @Override
    public List<String> listScalableTopicsByProperties(String namespace, Map<String, String> propertyFilters)
            throws PulsarAdminException {
        return sync(() -> listScalableTopicsByPropertiesAsync(namespace, propertyFilters));
    }

    @Override
    public CompletableFuture<List<String>> listScalableTopicsByPropertiesAsync(String namespace,
                                                                                Map<String, String> propertyFilters) {
        return FutureUtil.supplySafely(() -> {
            NamespaceName ns = NamespaceName.get(namespace);
            WebTarget path = namespacePath(ns);
            if (propertyFilters != null) {
                // Each filter becomes a repeated `?property=k=v` query parameter; the broker
                // collects them into a list and AND-merges before issuing the index lookup.
                for (Map.Entry<String, String> e : propertyFilters.entrySet()) {
                    path = path.queryParam("property", e.getKey() + "=" + e.getValue());
                }
            }
            return asyncGetRequest(path, new GenericType<List<String>>() {});
        });
    }

    // --- Create ---

    @Override
    public void createScalableTopic(String topic, int numInitialSegments) throws PulsarAdminException {
        sync(() -> createScalableTopicAsync(topic, numInitialSegments));
    }

    @Override
    public CompletableFuture<Void> createScalableTopicAsync(String topic, int numInitialSegments) {
        return createScalableTopicAsync(topic, numInitialSegments, null);
    }

    @Override
    public void createScalableTopic(String topic, int numInitialSegments, Map<String, String> properties)
            throws PulsarAdminException {
        sync(() -> createScalableTopicAsync(topic, numInitialSegments, properties));
    }

    @Override
    public CompletableFuture<Void> createScalableTopicAsync(String topic, int numInitialSegments,
                                                              Map<String, String> properties) {
        return FutureUtil.supplySafely(() -> {
            TopicName tn = validateTopic(topic);
            try {
                TopicName.validateTopicNameForCreation(tn);
            } catch (IllegalArgumentException e) {
                return FutureUtil.failedFuture(
                        new PreconditionFailedException(e, e.getMessage(), Status.PRECONDITION_FAILED.getStatusCode()));
            }
            WebTarget path = topicPath(tn).queryParam("numInitialSegments", numInitialSegments);
            Entity<?> entity = (properties != null && !properties.isEmpty())
                    ? Entity.entity(properties, MediaType.APPLICATION_JSON)
                    : Entity.entity("", MediaType.APPLICATION_JSON);
            return asyncPutRequest(path, entity);
        });
    }

    // --- Migrate ---

    @Override
    public void migrateToScalable(String topic, boolean force) throws PulsarAdminException {
        sync(() -> migrateToScalableAsync(topic, force));
    }

    @Override
    public CompletableFuture<Void> migrateToScalableAsync(String topic, boolean force) {
        return FutureUtil.supplySafely(() -> {
            TopicName tn = validateTopic(topic);
            WebTarget path = topicPath(tn).path("migrate").queryParam("force", force);
            return asyncPostRequest(path, Entity.entity("", MediaType.APPLICATION_JSON));
        });
    }

    // --- Get metadata ---

    @Override
    public ScalableTopicMetadata getMetadata(String topic) throws PulsarAdminException {
        return sync(() -> getMetadataAsync(topic));
    }

    @Override
    public CompletableFuture<ScalableTopicMetadata> getMetadataAsync(String topic) {
        return FutureUtil.supplySafely(() -> {
            TopicName tn = validateTopic(topic);
            return asyncGetRequest(topicPath(tn), ScalableTopicMetadata.class);
        });
    }

    // --- Auto split/merge policy override (PIP-483) ---

    @Override
    public void setAutoScalePolicy(String topic, AutoScalePolicyOverride override)
            throws PulsarAdminException {
        sync(() -> setAutoScalePolicyAsync(topic, override));
    }

    @Override
    public CompletableFuture<Void> setAutoScalePolicyAsync(String topic, AutoScalePolicyOverride override) {
        return FutureUtil.supplySafely(() -> {
            TopicName tn = validateTopic(topic);
            WebTarget path = topicPath(tn).path("autoScalePolicy");
            return asyncPostRequest(path, Entity.entity(override, MediaType.APPLICATION_JSON));
        });
    }

    @Override
    public AutoScalePolicyOverride getAutoScalePolicy(String topic) throws PulsarAdminException {
        return sync(() -> getAutoScalePolicyAsync(topic));
    }

    @Override
    public CompletableFuture<AutoScalePolicyOverride> getAutoScalePolicyAsync(String topic) {
        return FutureUtil.supplySafely(() -> {
            TopicName tn = validateTopic(topic);
            return asyncGetRequest(topicPath(tn).path("autoScalePolicy"), AutoScalePolicyOverride.class);
        });
    }

    @Override
    public void removeAutoScalePolicy(String topic) throws PulsarAdminException {
        sync(() -> removeAutoScalePolicyAsync(topic));
    }

    @Override
    public CompletableFuture<Void> removeAutoScalePolicyAsync(String topic) {
        return FutureUtil.supplySafely(() -> {
            TopicName tn = validateTopic(topic);
            return asyncDeleteRequest(topicPath(tn).path("autoScalePolicy"));
        });
    }

    // --- Permissions ---

    @Override
    public Map<String, Set<AuthAction>> getPermissions(String topic) throws PulsarAdminException {
        return sync(() -> getPermissionsAsync(topic));
    }

    @Override
    public CompletableFuture<Map<String, Set<AuthAction>>> getPermissionsAsync(String topic) {
        return FutureUtil.supplySafely(() -> {
            TopicName tn = validateTopic(topic);
            return asyncGetRequest(topicPath(tn).path("permissions"),
                    new GenericType<Map<String, Set<AuthAction>>>() {});
        });
    }

    @Override
    public void grantPermission(String topic, String role, Set<AuthAction> actions) throws PulsarAdminException {
        sync(() -> grantPermissionAsync(topic, role, actions));
    }

    @Override
    public CompletableFuture<Void> grantPermissionAsync(String topic, String role, Set<AuthAction> actions) {
        return FutureUtil.supplySafely(() -> {
            TopicName tn = validateTopic(topic);
            return asyncPostRequest(permissionsPath(tn, role), Entity.entity(actions, MediaType.APPLICATION_JSON));
        });
    }

    @Override
    public void revokePermissions(String topic, String role) throws PulsarAdminException {
        sync(() -> revokePermissionsAsync(topic, role));
    }

    @Override
    public CompletableFuture<Void> revokePermissionsAsync(String topic, String role) {
        return FutureUtil.supplySafely(() -> {
            TopicName tn = validateTopic(topic);
            return asyncDeleteRequest(permissionsPath(tn, role));
        });
    }

    /**
     * The role as a single path component, even if it contains a '/'. Unlike the form encoding of
     * {@link URLEncoder}, a space must be "%20" in a path: the broker reads a '+' of the path as a '+'.
     */
    private WebTarget permissionsPath(TopicName tn, String role) {
        String encodedRole = URLEncoder.encode(role, StandardCharsets.UTF_8).replace("+", "%20");
        return topicPath(tn).path("permissions").path(encodedRole);
    }

    // --- Delete ---

    @Override
    public void deleteScalableTopic(String topic, boolean force) throws PulsarAdminException {
        sync(() -> deleteScalableTopicAsync(topic, force));
    }

    @Override
    public CompletableFuture<Void> deleteScalableTopicAsync(String topic, boolean force) {
        return FutureUtil.supplySafely(() -> {
            TopicName tn = validateTopic(topic);
            WebTarget path = topicPath(tn).queryParam("force", force);
            return asyncDeleteRequest(path);
        });
    }

    // --- Stats ---

    @Override
    public ScalableTopicStats getStats(String topic) throws PulsarAdminException {
        return sync(() -> getStatsAsync(topic));
    }

    @Override
    public CompletableFuture<ScalableTopicStats> getStatsAsync(String topic) {
        return FutureUtil.supplySafely(() -> {
            TopicName tn = validateTopic(topic);
            return asyncGetRequest(topicPath(tn).path("stats"), ScalableTopicStats.class);
        });
    }

    @Override
    public void triggerOffload(String topic) throws PulsarAdminException {
        sync(() -> triggerOffloadAsync(topic));
    }

    @Override
    public CompletableFuture<Void> triggerOffloadAsync(String topic) {
        try {
            WebTarget path = topicPath(validateTopic(topic))
                    .path("offload");
            return asyncPutRequest(path, Entity.entity("", MediaType.APPLICATION_JSON));
        } catch (RuntimeException e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    @Override
    public void triggerSegmentOffload(String topic, long segmentId) throws PulsarAdminException {
        sync(() -> triggerSegmentOffloadAsync(topic, segmentId));
    }

    @Override
    public CompletableFuture<Void> triggerSegmentOffloadAsync(String topic, long segmentId) {
        try {
            WebTarget path = topicPath(validateTopic(topic)).path("segments").path(Long.toString(segmentId))
                    .path("offload");
            return asyncPutRequest(path, Entity.entity("", MediaType.APPLICATION_JSON));
        } catch (RuntimeException e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    @Override
    public Map<Long, OffloadProcessStatus> offloadStatus(String topic) throws PulsarAdminException {
        return sync(() -> offloadStatusAsync(topic));
    }

    @Override
    public CompletableFuture<Map<Long, OffloadProcessStatus>> offloadStatusAsync(String topic) {
        try {
            WebTarget path = topicPath(validateTopic(topic))
                    .path("offload");
            return asyncGetRequest(path, new GenericType<Map<Long, OffloadProcessStatus>>() {});
        } catch (RuntimeException e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    @Override
    public OffloadProcessStatus segmentOffloadStatus(String topic, long segmentId) throws PulsarAdminException {
        return sync(() -> segmentOffloadStatusAsync(topic, segmentId));
    }

    @Override
    public CompletableFuture<OffloadProcessStatus> segmentOffloadStatusAsync(String topic, long segmentId) {
        try {
            WebTarget path = topicPath(validateTopic(topic)).path("segments").path(Long.toString(segmentId))
                    .path("offload");
            return asyncGetRequest(path, OffloadProcessStatus.class);
        } catch (RuntimeException e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    @Override
    public SegmentTopicStats getSegmentStats(String topic, long segmentId) throws PulsarAdminException {
        return sync(() -> getSegmentStatsAsync(topic, segmentId));
    }

    @Override
    public CompletableFuture<SegmentTopicStats> getSegmentStatsAsync(String topic, long segmentId) {
        return FutureUtil.supplySafely(() -> {
            TopicName tn = validateTopic(topic);
            WebTarget path = topicPath(tn).path("segments").path(String.valueOf(segmentId)).path("stats");
            return asyncGetRequest(path, SegmentTopicStats.class);
        });
    }

    @Override
    public SegmentTopicStats getSegmentStats(String segmentTopic) throws PulsarAdminException {
        return sync(() -> getSegmentStatsAsync(segmentTopic));
    }

    @Override
    public CompletableFuture<SegmentTopicStats> getSegmentStatsAsync(String segmentTopic) {
        final TopicName tn;
        try {
            tn = TopicName.get(segmentTopic);
        } catch (IllegalArgumentException e) {
            return FutureUtil.failedFuture(e);
        }
        if (!tn.isSegment()) {
            return FutureUtil.failedFuture(new IllegalArgumentException(
                    "Expected a segment name (segment://tenant/namespace/topic/<descriptor>), got: "
                            + segmentTopic));
        }
        // The name encodes the parent topic and the segment ID; the endpoint is keyed by those.
        return getSegmentStatsAsync(SegmentTopicName.getParentTopicName(tn).toString(), tn.getSegmentId());
    }

    // --- Subscription operations ---

    @Override
    public void createSubscription(String topic, String subscription,
            org.apache.pulsar.common.policies.data.ScalableSubscriptionType type)
            throws PulsarAdminException {
        sync(() -> createSubscriptionAsync(topic, subscription, type));
    }

    @Override
    public CompletableFuture<Void> createSubscriptionAsync(String topic, String subscription,
            org.apache.pulsar.common.policies.data.ScalableSubscriptionType type) {
        return FutureUtil.supplySafely(() -> {
            TopicName tn = validateTopic(topic);
            WebTarget path = subscriptionPath(tn, subscription)
                    .queryParam("type", type.name());
            return asyncPutRequest(path, Entity.entity("", MediaType.APPLICATION_JSON));
        });
    }

    @Override
    public void deleteSubscription(String topic, String subscription) throws PulsarAdminException {
        sync(() -> deleteSubscriptionAsync(topic, subscription));
    }

    @Override
    public CompletableFuture<Void> deleteSubscriptionAsync(String topic, String subscription) {
        return FutureUtil.supplySafely(() -> {
            TopicName tn = validateTopic(topic);
            WebTarget path = subscriptionPath(tn, subscription);
            return asyncDeleteRequest(path);
        });
    }

    @Override
    public void seekSubscription(String topic, String subscription, long timestampMs)
            throws PulsarAdminException {
        sync(() -> seekSubscriptionAsync(topic, subscription, timestampMs));
    }

    @Override
    public CompletableFuture<Void> seekSubscriptionAsync(String topic, String subscription,
                                                          long timestampMs) {
        return FutureUtil.supplySafely(() -> {
            TopicName tn = validateTopic(topic);
            WebTarget path = subscriptionPath(tn, subscription).path("seek")
                    .queryParam("timestamp", timestampMs);
            return asyncPostRequest(path, Entity.entity("", MediaType.APPLICATION_JSON));
        });
    }

    @Override
    public void clearBacklog(String topic, String subscription) throws PulsarAdminException {
        sync(() -> clearBacklogAsync(topic, subscription));
    }

    @Override
    public CompletableFuture<Void> clearBacklogAsync(String topic, String subscription) {
        return FutureUtil.supplySafely(() -> {
            TopicName tn = validateTopic(topic);
            WebTarget path = subscriptionPath(tn, subscription).path("skip-all");
            return asyncPostRequest(path, Entity.entity("", MediaType.APPLICATION_JSON));
        });
    }

    // --- Split ---

    @Override
    public void splitSegment(String topic, long segmentId) throws PulsarAdminException {
        sync(() -> splitSegmentAsync(topic, segmentId));
    }

    @Override
    public CompletableFuture<Void> splitSegmentAsync(String topic, long segmentId) {
        return FutureUtil.supplySafely(() -> {
            TopicName tn = validateTopic(topic);
            WebTarget path = topicPath(tn).path("split").path(String.valueOf(segmentId));
            return asyncPostRequest(path, Entity.entity("", MediaType.APPLICATION_JSON));
        });
    }

    @Override
    public void rebucketSegment(String topic, long segmentId, int bucketCount)
            throws PulsarAdminException {
        sync(() -> rebucketSegmentAsync(topic, segmentId, bucketCount));
    }

    @Override
    public CompletableFuture<Void> rebucketSegmentAsync(String topic, long segmentId, int bucketCount) {
        return FutureUtil.supplySafely(() -> {
            TopicName tn = validateTopic(topic);
            WebTarget path = topicPath(tn).path("rebucket").path(String.valueOf(segmentId))
                    .queryParam("bucketCount", bucketCount);
            return asyncPostRequest(path, Entity.entity("", MediaType.APPLICATION_JSON));
        });
    }

    // --- Merge ---

    @Override
    public void mergeSegments(String topic, long segmentId1, long segmentId2) throws PulsarAdminException {
        sync(() -> mergeSegmentsAsync(topic, segmentId1, segmentId2));
    }

    @Override
    public CompletableFuture<Void> mergeSegmentsAsync(String topic, long segmentId1, long segmentId2) {
        return FutureUtil.supplySafely(() -> {
            TopicName tn = validateTopic(topic);
            WebTarget path = topicPath(tn).path("merge")
                    .path(String.valueOf(segmentId1))
                    .path(String.valueOf(segmentId2));
            return asyncPostRequest(path, Entity.entity("", MediaType.APPLICATION_JSON));
        });
    }

    // --- Segment topic operations ---

    @Override
    public void createSegment(String segmentTopic, List<String> subscriptions) throws PulsarAdminException {
        sync(() -> createSegmentAsync(segmentTopic, subscriptions));
    }

    @Override
    public CompletableFuture<Void> createSegmentAsync(String segmentTopic, List<String> subscriptions) {
        return FutureUtil.supplySafely(() -> {
            TopicName tn = TopicName.get(segmentTopic);
            WebTarget path = segmentPath(tn);
            Entity<?> entity = (subscriptions != null && !subscriptions.isEmpty())
                    ? Entity.entity(subscriptions, MediaType.APPLICATION_JSON)
                    : Entity.entity("", MediaType.APPLICATION_JSON);
            return asyncPutRequest(path, entity);
        });
    }

    @Override
    public void terminateSegment(String segmentTopic) throws PulsarAdminException {
        sync(() -> terminateSegmentAsync(segmentTopic));
    }

    @Override
    public CompletableFuture<Void> terminateSegmentAsync(String segmentTopic) {
        return FutureUtil.supplySafely(() -> {
            TopicName tn = TopicName.get(segmentTopic);
            WebTarget path = segmentPath(tn)
                    .path("terminate");
            return asyncPostRequest(path, Entity.entity("", MediaType.APPLICATION_JSON));
        });
    }

    @Override
    public void deleteSegment(String segmentTopic, boolean force) throws PulsarAdminException {
        sync(() -> deleteSegmentAsync(segmentTopic, force));
    }

    @Override
    public CompletableFuture<Void> deleteSegmentAsync(String segmentTopic, boolean force) {
        return FutureUtil.supplySafely(() -> {
            TopicName tn = TopicName.get(segmentTopic);
            WebTarget path = segmentPath(tn)
                    .queryParam("force", force);
            return asyncDeleteRequest(path);
        });
    }

    @Override
    public CompletableFuture<Void> createSegmentSubscriptionAsync(String segmentTopic,
                                                                   String subscription) {
        return createSegmentSubscriptionAsync(segmentTopic, subscription, Map.of());
    }

    @Override
    public CompletableFuture<Void> createSegmentSubscriptionAsync(String segmentTopic, String subscription,
                                                                   Map<String, String> subscriptionProperties) {
        return FutureUtil.supplySafely(() -> {
            TopicName tn = TopicName.get(segmentTopic);
            WebTarget path = segmentSubscriptionPath(tn, subscription);
            Entity<?> entity = (subscriptionProperties != null && !subscriptionProperties.isEmpty())
                    ? Entity.entity(subscriptionProperties, MediaType.APPLICATION_JSON)
                    : Entity.entity("", MediaType.APPLICATION_JSON);
            return asyncPutRequest(path, entity);
        });
    }

    @Override
    public CompletableFuture<Void> deleteSegmentSubscriptionAsync(String segmentTopic,
                                                                   String subscription) {
        return FutureUtil.supplySafely(() -> {
            TopicName tn = TopicName.get(segmentTopic);
            WebTarget path = segmentSubscriptionPath(tn, subscription);
            return asyncDeleteRequest(path);
        });
    }

    @Override
    public CompletableFuture<Long> getSegmentSubscriptionBacklogAsync(String segmentTopic,
                                                                      String subscription) {
        return FutureUtil.supplySafely(() -> {
            TopicName tn = TopicName.get(segmentTopic);
            WebTarget path = segmentSubscriptionPath(tn, subscription)
                    .path("backlog");
            return asyncGetRequest(path, Long.class);
        });
    }

    @Override
    public CompletableFuture<Void> seekSegmentSubscriptionAsync(String segmentTopic,
                                                                 String subscription,
                                                                 long timestampMs) {
        return FutureUtil.supplySafely(() -> {
            TopicName tn = TopicName.get(segmentTopic);
            WebTarget path = segmentSubscriptionPath(tn, subscription)
                    .path("seek")
                    .queryParam("timestamp", timestampMs);
            return asyncPostRequest(path, Entity.entity("", MediaType.APPLICATION_JSON));
        });
    }

    @Override
    public CompletableFuture<Void> clearSegmentSubscriptionBacklogAsync(String segmentTopic,
                                                                        String subscription) {
        return FutureUtil.supplySafely(() -> {
            TopicName tn = TopicName.get(segmentTopic);
            WebTarget path = segmentSubscriptionPath(tn, subscription)
                    .path("skip-all");
            return asyncPostRequest(path, Entity.entity("", MediaType.APPLICATION_JSON));
        });
    }

    // --- Helpers ---

    private static TopicName validateTopic(String topic) {
        // Accept "tenant/namespace/topic" or fully qualified "topic://tenant/namespace/topic"
        if (!topic.contains("://")) {
            topic = "topic://" + topic;
        }
        return TopicName.get(topic);
    }
}
