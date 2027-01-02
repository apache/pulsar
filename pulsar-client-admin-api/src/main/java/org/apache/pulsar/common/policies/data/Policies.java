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
package org.apache.pulsar.common.policies.data;

import com.fasterxml.jackson.annotation.JsonIgnore;
import java.beans.Transient;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import lombok.ToString;
import org.apache.pulsar.common.policies.data.impl.DispatchRateImpl;

/**
 * Definition of Pulsar policies.
 */
@ToString
public class Policies {

    @SuppressWarnings("checkstyle:MemberName")
    public final AuthPolicies auth_policies = AuthPolicies.builder().build();
    @SuppressWarnings("checkstyle:MemberName")
    public Set<String> replication_clusters = new HashSet<>();
    /**
     * This field has a unique usage: defines whether a namespace is allowed to access by the current cluster.
     * Instead of access this field directly, please call {@link BrokerService#isCurrentClusterAllowed}.
     */
    @SuppressWarnings("checkstyle:MemberName")
    public Set<String> allowed_clusters = new HashSet<>();
    public BundlesData bundles;
    @SuppressWarnings("checkstyle:MemberName")
    public Map<BacklogQuota.BacklogQuotaType, BacklogQuota> backlog_quota_map = new HashMap<>();
    @Deprecated
    public Map<String, DispatchRateImpl> clusterDispatchRate = new HashMap<>();
    public Map<String, DispatchRateImpl> topicDispatchRate = new HashMap<>();
    public Map<String, DispatchRateImpl> subscriptionDispatchRate = new HashMap<>();
    public Map<String, DispatchRateImpl> replicatorDispatchRate = new HashMap<>();
    public Map<String, SubscribeRate> clusterSubscribeRate = new HashMap<>();
    public PersistencePolicies persistence = null;

    // If set, it will override the broker settings for enabling deduplication
    public Boolean deduplicationEnabled = null;
    // If set, it will override the broker settings for allowing auto topic creation
    public AutoTopicCreationOverride autoTopicCreationOverride = null;
    // If set, it will override the broker settings for allowing auto subscription creation
    public AutoSubscriptionCreationOverride autoSubscriptionCreationOverride = null;
    // If set, it will override the broker's scalable-topic auto split/merge settings (PIP-483)
    public AutoScalePolicyOverride scalableTopicAutoScalePolicy = null;
    public Map<String, PublishRate> publishMaxMessageRate = new HashMap<>();

    @SuppressWarnings("checkstyle:MemberName")
    public Map<String, Integer> latency_stats_sample_rate = new HashMap<>();
    @SuppressWarnings("checkstyle:MemberName")
    public Integer message_ttl_in_seconds = null;
    @SuppressWarnings("checkstyle:MemberName")
    public Integer subscription_expiration_time_minutes = null;
    @SuppressWarnings("checkstyle:MemberName")
    public RetentionPolicies retention_policies = null;
    public boolean deleted = false;
    public static final String FIRST_BOUNDARY = "0x00000000";
    public static final String LAST_BOUNDARY = "0xffffffff";

    @SuppressWarnings("checkstyle:MemberName")
    public boolean encryption_required = false;
    @SuppressWarnings("checkstyle:MemberName")
    public DelayedDeliveryPolicies delayed_delivery_policies = null;
    @SuppressWarnings("checkstyle:MemberName")
    public InactiveTopicPolicies inactive_topic_policies = null;
    @SuppressWarnings("checkstyle:MemberName")
    public SubscriptionAuthMode subscription_auth_mode = SubscriptionAuthMode.None;

    @SuppressWarnings("checkstyle:MemberName")
    public Integer max_producers_per_topic = null;
    @SuppressWarnings("checkstyle:MemberName")
    public Integer max_consumers_per_topic = null;
    @SuppressWarnings("checkstyle:MemberName")
    public Integer max_consumers_per_subscription = null;
    @SuppressWarnings("checkstyle:MemberName")
    public Integer max_unacked_messages_per_consumer = null;
    @SuppressWarnings("checkstyle:MemberName")
    public Integer max_unacked_messages_per_subscription = null;
    @SuppressWarnings("checkstyle:MemberName")
    public Integer max_subscriptions_per_topic = null;

    @SuppressWarnings("checkstyle:MemberName")
    public Long compaction_threshold = null;
    @SuppressWarnings("checkstyle:MemberName")
    public long offload_threshold = -1;
    @SuppressWarnings("checkstyle:MemberName")
    public long offload_threshold_in_seconds = -1;
    @SuppressWarnings("checkstyle:MemberName")
    public Long offload_deletion_lag_ms = null;
    @SuppressWarnings("checkstyle:MemberName")
    public Integer max_topics_per_namespace = null;

    @SuppressWarnings("checkstyle:MemberName")
    @Deprecated
    public SchemaAutoUpdateCompatibilityStrategy schema_auto_update_compatibility_strategy = null;

    @SuppressWarnings("checkstyle:MemberName")
    public SchemaCompatibilityStrategy schema_compatibility_strategy = SchemaCompatibilityStrategy.UNDEFINED;

    @SuppressWarnings("checkstyle:MemberName")
    public Boolean is_allow_auto_update_schema = null;

    @SuppressWarnings("checkstyle:MemberName")
    public Boolean is_allow_auto_update_schema_with_replicator = true;

    @SuppressWarnings("checkstyle:MemberName")
    public boolean schema_validation_enforced = false;

    @SuppressWarnings("checkstyle:MemberName")
    public OffloadPolicies offload_policies = null;

    public Integer deduplicationSnapshotIntervalSeconds = null;

    @SuppressWarnings("checkstyle:MemberName")
    public Set<String> subscription_types_enabled = new HashSet<>();

    @SuppressWarnings("checkstyle:MemberName")
    // Default to null to fallback to broker level configuration
    public Set<String> allowed_topic_property_keys_for_metrics = null;

    public Map<String, String> properties = new HashMap<>();

    @SuppressWarnings("checkstyle:MemberName")
    public String resource_group_name = null;

    public boolean migrated;

    public Boolean dispatcherPauseOnAckStatePersistentEnabled;

    public enum BundleType {
        LARGEST, HOT;
    }

    @SuppressWarnings("checkstyle:MemberName")
    public EntryFilters entryFilters = null;

    /**
     * If set, overrides the broker's {@code enableBrokerSideSubscriptionPatternEvaluation} setting for this namespace.
     *
     * <p>Runtime changes apply to {@code GetTopicsOfNamespace} requests and newly registered topic list watchers;
     * already-active watchers stay open on their existing connections so existing consumers are not disrupted.
     * Note that disabling evaluation can still prevent older clients (e.g. Java 4.0.0 prior to periodic polling
     * fallback) from re-establishing watchers after a reconnect without falling back to polling, the same as
     * disabling it in {@code broker.conf} and restarting brokers.
     *
     * <p><b>Mixed-version rollout note:</b> Only set this override after all brokers that may write the shared
     * namespace {@code Policies} record have been upgraded to a version that recognizes this field. Older brokers
     * ignore unknown fields when deserializing {@code Policies}, so an unrelated policy update (such as changing TTL)
     * written by an older broker will quietly drop this override.
     */
    public Boolean enableBrokerSideSubscriptionPatternEvaluation = null;

    /**
     * If set, overrides the broker's {@code subscriptionPatternMaxLength} setting for this namespace.
     *
     * <p>Runtime changes apply to {@code GetTopicsOfNamespace} requests and newly registered topic list watchers;
     * each registered watcher snapshots its registration-time limit so existing watchers and their reconciliation
     * remain unaffected while connected. Note that lowering this cap below an existing consumer's pattern can still
     * cause re-registration on reconnect to be rejected for older clients without polling fallback.
     *
     * <p><b>Mixed-version rollout note:</b> Only set this override after all brokers that may write the shared
     * namespace {@code Policies} record have been upgraded to a version that recognizes this field. Older brokers
     * ignore unknown fields when deserializing {@code Policies}, so an unrelated policy update (such as changing TTL)
     * written by an older broker will quietly drop this override.
     */
    public Integer subscriptionPatternMaxLength = null;

    @Override
    public int hashCode() {
        return Objects.hash(auth_policies, replication_clusters, allowed_clusters,
                backlog_quota_map, publishMaxMessageRate, clusterDispatchRate,
                topicDispatchRate, subscriptionDispatchRate, replicatorDispatchRate,
                clusterSubscribeRate, deduplicationEnabled, deduplicationSnapshotIntervalSeconds,
                autoTopicCreationOverride,
                autoSubscriptionCreationOverride, scalableTopicAutoScalePolicy, persistence,
                bundles, latency_stats_sample_rate,
                message_ttl_in_seconds, subscription_expiration_time_minutes, retention_policies,
                encryption_required, delayed_delivery_policies, inactive_topic_policies,
                subscription_auth_mode,
                max_producers_per_topic,
                max_consumers_per_topic, max_consumers_per_subscription,
                max_unacked_messages_per_consumer, max_unacked_messages_per_subscription,
                max_subscriptions_per_topic, max_topics_per_namespace,
                compaction_threshold, offload_threshold, offload_threshold_in_seconds,
                offload_deletion_lag_ms,
                schema_auto_update_compatibility_strategy,
                schema_validation_enforced,
                schema_compatibility_strategy,
                is_allow_auto_update_schema,
                is_allow_auto_update_schema_with_replicator,
                offload_policies,
                subscription_types_enabled,
                allowed_topic_property_keys_for_metrics,
                properties,
                resource_group_name, entryFilters, migrated,
                dispatcherPauseOnAckStatePersistentEnabled,
                enableBrokerSideSubscriptionPatternEvaluation,
                subscriptionPatternMaxLength);
    }

    @Override
    public boolean equals(Object obj) {
        if (obj instanceof Policies) {
            Policies other = (Policies) obj;
            return Objects.equals(auth_policies, other.auth_policies)
                    && Objects.equals(replication_clusters, other.replication_clusters)
                    && Objects.equals(allowed_clusters, other.allowed_clusters)
                    && Objects.equals(backlog_quota_map, other.backlog_quota_map)
                    && Objects.equals(clusterDispatchRate, other.clusterDispatchRate)
                    && Objects.equals(topicDispatchRate, other.topicDispatchRate)
                    && Objects.equals(subscriptionDispatchRate, other.subscriptionDispatchRate)
                    && Objects.equals(replicatorDispatchRate, other.replicatorDispatchRate)
                    && Objects.equals(clusterSubscribeRate, other.clusterSubscribeRate)
                    && Objects.equals(publishMaxMessageRate, other.publishMaxMessageRate)
                    && Objects.equals(deduplicationEnabled, other.deduplicationEnabled)
                    && Objects.equals(deduplicationSnapshotIntervalSeconds, other.deduplicationSnapshotIntervalSeconds)
                    && Objects.equals(autoTopicCreationOverride, other.autoTopicCreationOverride)
                    && Objects.equals(autoSubscriptionCreationOverride, other.autoSubscriptionCreationOverride)
                    && Objects.equals(scalableTopicAutoScalePolicy, other.scalableTopicAutoScalePolicy)
                    && Objects.equals(persistence, other.persistence) && Objects.equals(bundles, other.bundles)
                    && Objects.equals(latency_stats_sample_rate, other.latency_stats_sample_rate)
                    && Objects.equals(message_ttl_in_seconds,
                            other.message_ttl_in_seconds)
                    && Objects.equals(subscription_expiration_time_minutes, other.subscription_expiration_time_minutes)
                    && Objects.equals(retention_policies, other.retention_policies)
                    && Objects.equals(encryption_required, other.encryption_required)
                    && Objects.equals(delayed_delivery_policies, other.delayed_delivery_policies)
                    && Objects.equals(inactive_topic_policies, other.inactive_topic_policies)
                    && Objects.equals(subscription_auth_mode, other.subscription_auth_mode)
                    && Objects.equals(max_producers_per_topic, other.max_producers_per_topic)
                    && Objects.equals(max_consumers_per_topic, other.max_consumers_per_topic)
                    && Objects.equals(max_unacked_messages_per_consumer, other.max_unacked_messages_per_consumer)
                    && Objects.equals(max_unacked_messages_per_subscription,
                        other.max_unacked_messages_per_subscription)
                    && Objects.equals(max_consumers_per_subscription, other.max_consumers_per_subscription)
                    && Objects.equals(max_subscriptions_per_topic, other.max_subscriptions_per_topic)
                    && Objects.equals(max_topics_per_namespace, other.max_topics_per_namespace)
                    && Objects.equals(compaction_threshold, other.compaction_threshold)
                    && offload_threshold == other.offload_threshold
                    && offload_threshold_in_seconds == other.offload_threshold_in_seconds
                    && Objects.equals(offload_deletion_lag_ms, other.offload_deletion_lag_ms)
                    && schema_auto_update_compatibility_strategy == other.schema_auto_update_compatibility_strategy
                    && schema_validation_enforced == other.schema_validation_enforced
                    && schema_compatibility_strategy == other.schema_compatibility_strategy
                    && is_allow_auto_update_schema == other.is_allow_auto_update_schema
                    && Objects.equals(is_allow_auto_update_schema_with_replicator,
                        other.is_allow_auto_update_schema_with_replicator)
                    && Objects.equals(offload_policies, other.offload_policies)
                    && Objects.equals(subscription_types_enabled, other.subscription_types_enabled)
                    && Objects.equals(allowed_topic_property_keys_for_metrics,
                            other.allowed_topic_property_keys_for_metrics)
                    && Objects.equals(properties, other.properties)
                    && Objects.equals(migrated, other.migrated)
                    && Objects.equals(resource_group_name, other.resource_group_name)
                    && Objects.equals(entryFilters, other.entryFilters)
                    && Objects.equals(dispatcherPauseOnAckStatePersistentEnabled,
                    other.dispatcherPauseOnAckStatePersistentEnabled)
                    && Objects.equals(enableBrokerSideSubscriptionPatternEvaluation,
                    other.enableBrokerSideSubscriptionPatternEvaluation)
                    && Objects.equals(subscriptionPatternMaxLength, other.subscriptionPatternMaxLength);
        }
        return false;
    }

    /**
     * Get the cluster that can delete the namespace.
     */
    @JsonIgnore
    @Transient
    public String getClusterThatCanDeleteNamespace() {
        if (this.replication_clusters.size() != 1 ||  this.allowed_clusters.size() > 1) {
            return null;
        }
        String cluster = this.replication_clusters.iterator().next();
        // The namespace can be deleted if the current cluster is the only one cluster who can access it.
        if (!this.allowed_clusters.isEmpty() && this.allowed_clusters.contains(cluster)) {
            return cluster;
        } else {
            return cluster;
        }
    }

    /**
     * Replication clusters should be included in allowed clusters.
     */
    public static boolean checkNewReplicationClusters(Policies oldNsPolicies, Set<String> newReplicationClusters) {
        if (oldNsPolicies.allowed_clusters.isEmpty()) {
            return true;
        }
        for (String newCluster : newReplicationClusters) {
            if (!oldNsPolicies.allowed_clusters.contains(newCluster)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Allowed cluster should contain all clusters that are defined in replication clusters.
     */
    public static boolean checkNewAllowedClusters(Policies oldNsPolicies, Set<String> newAllowedClusters) {
        for (String oldReplicationCluster : oldNsPolicies.replication_clusters) {
            if (!newAllowedClusters.contains(oldReplicationCluster)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Replication clusters should be included in allowed clusters if allowed clusters are not empty.
     */
    public boolean checkAllowedAndReplicationClusters() {
        if (this.allowed_clusters.isEmpty()) {
            return true;
        }
        for (String replicationCluster : this.replication_clusters) {
            if (!this.allowed_clusters.contains(replicationCluster)) {
                return false;
            }
        }
        return true;
    }
}
