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
package org.apache.pulsar.broker.authorization;

import static java.util.Objects.requireNonNull;
import static org.apache.commons.lang3.StringUtils.isBlank;
import static org.apache.commons.lang3.StringUtils.isNotBlank;
import com.google.common.collect.Sets;
import jakarta.ws.rs.core.Response;
import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import lombok.CustomLog;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.authentication.AuthenticationDataSource;
import org.apache.pulsar.broker.resources.NamespaceResources;
import org.apache.pulsar.broker.resources.PulsarResources;
import org.apache.pulsar.client.admin.GrantTopicPermissionOptions;
import org.apache.pulsar.client.admin.RevokeTopicPermissionOptions;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.AuthAction;
import org.apache.pulsar.common.policies.data.AuthPolicies;
import org.apache.pulsar.common.policies.data.BrokerOperation;
import org.apache.pulsar.common.policies.data.ClusterOperation;
import org.apache.pulsar.common.policies.data.NamespaceOperation;
import org.apache.pulsar.common.policies.data.Policies;
import org.apache.pulsar.common.policies.data.PolicyName;
import org.apache.pulsar.common.policies.data.PolicyOperation;
import org.apache.pulsar.common.policies.data.SubscriptionAuthMode;
import org.apache.pulsar.common.policies.data.TenantOperation;
import org.apache.pulsar.common.policies.data.TopicOperation;
import org.apache.pulsar.common.scalable.SegmentTopicName;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.RestException;
import org.apache.pulsar.metadata.api.MetadataStoreException.NotFoundException;

/**
 * Default authorization provider that stores authorization policies under local-zookeeper.
 *
 */
@CustomLog
public class PulsarAuthorizationProvider implements AuthorizationProvider {

    public ServiceConfiguration conf;

    protected PulsarResources pulsarResources;


    public PulsarAuthorizationProvider() {
    }

    public PulsarAuthorizationProvider(ServiceConfiguration conf, PulsarResources resources)
            throws IOException {
        initialize(conf, resources);
    }

    @Deprecated
    @Override
    public void initialize(ServiceConfiguration conf, PulsarResources pulsarResources) throws IOException {
        this.conf = requireNonNull(conf, "ServiceConfiguration can't be null");
        this.pulsarResources = requireNonNull(pulsarResources, "PulsarResources can't be null");
    }

    @Override
    public void initialize(InitialContext context) throws IOException {
        // Preserve initialization in third-party subclasses that override the legacy two-argument method.
        // Keep field assignment in that method so overrides can call super without recursing here.
        initialize(context.config(), context.pulsarResources());
    }

    /**
     * Check if the specified role has permission to send messages to the specified fully qualified topic name.
     *
     * @param topicName
     *            the fully qualified topic name associated with the topic.
     * @param role
     *            the app id used to send messages to the topic.
     */
    @Override
    public CompletableFuture<Boolean> canProduceAsync(TopicName topicName, String role,
            AuthenticationDataSource authenticationData) {
        return checkAuthorization(topicName, role, AuthAction.produce);
    }

    /**
     * Check if the specified role has permission to receive messages from the specified fully qualified topic
     * name.
     *
     * @param topicName
     *            the fully qualified topic name associated with the topic.
     * @param role
     *            the app id used to receive messages from the topic.
     * @param subscription
     *            the subscription name defined by the client
     */
    @Override
    public CompletableFuture<Boolean> canConsumeAsync(TopicName topicName, String role,
            AuthenticationDataSource authenticationData, String subscription) {
        return pulsarResources.getNamespaceResources().getPoliciesAsync(topicName.getNamespaceObject())
                .thenCompose(policies -> {
                    if (!policies.isPresent()) {
                        log.debug().attr("topic", topicName).log("Policies node couldn't be found for topic");
                    } else {
                        if (isNotBlank(subscription)) {
                            // validate if role is authorized to access subscription. (skip validation if authorization
                            // list is empty)
                            Set<String> roles = policies.get().auth_policies
                                    .getSubscriptionAuthentication().get(subscription);
                            if (roles != null && !roles.isEmpty() && !roles.contains(role)) {
                                log.warn()
                                        .attr("role", role)
                                        .attr("topic", topicName)
                                        .attr("subscription", subscription)
                                        .log("is not authorized to subscribe on");
                                return CompletableFuture.completedFuture(false);
                            }

                            // validate if subscription-auth mode is configured
                            if (policies.get().subscription_auth_mode != null) {
                                switch (policies.get().subscription_auth_mode) {
                                    case Prefix:
                                        if (!subscription.startsWith(role)) {
                                            PulsarServerException ex = new PulsarServerException(String.format(
                                                 "Failed to create consumer - The subscription name needs to be"
                                                 + " prefixed by the authentication role, like %s-xxxx for topic: %s",
                                                 role, topicName));
                                            return FutureUtil.failedFuture(ex);
                                        }
                                        break;
                                    default:
                                        break;
                                }
                            }
                        }
                    }
                    return checkAuthorization(topicName, role, AuthAction.consume);
                });
    }

    /**
     * Check whether the specified role can perform a lookup for the specified topic.
     *
     * For that the caller needs to have producer or consumer permission.
     *
     * @param topicName
     * @param role
     * @return
     * @throws Exception
     */
    @Override
    public CompletableFuture<Boolean> canLookupAsync(TopicName topicName, String role,
            AuthenticationDataSource authenticationData) {
        return canProduceAsync(topicName, role, authenticationData)
                .thenCompose(canProduce -> {
                    if (canProduce) {
                        return CompletableFuture.completedFuture(true);
                    }
                    return canConsumeAsync(topicName, role, authenticationData, null);
                });
    }

    @Override
    public CompletableFuture<Boolean> allowFunctionOpsAsync(NamespaceName namespaceName, String role,
                                                            AuthenticationDataSource authenticationData) {
        return allowTheSpecifiedActionOpsAsync(namespaceName, role, authenticationData, AuthAction.functions);
    }

    @Override
    public CompletableFuture<Boolean> allowSourceOpsAsync(NamespaceName namespaceName, String role,
                                                          AuthenticationDataSource authenticationData) {
        return allowTheSpecifiedActionOpsAsync(namespaceName, role, authenticationData, AuthAction.sources);
    }

    @Override
    public CompletableFuture<Boolean> allowSinkOpsAsync(NamespaceName namespaceName, String role,
                                                        AuthenticationDataSource authenticationData) {
        return allowTheSpecifiedActionOpsAsync(namespaceName, role, authenticationData, AuthAction.sinks);
    }

    private CompletableFuture<Boolean> allowConsumeOrProduceOpsAsync(NamespaceName namespaceName,
                                                                     String role,
                                                                     AuthenticationDataSource authenticationData) {
        return allowTheSpecifiedActionOpsAsync(namespaceName, role, authenticationData, AuthAction.consume)
                .thenCompose(canConsumer -> {
                    if (canConsumer) {
                        return CompletableFuture.completedFuture(true);
                    }
                    return allowTheSpecifiedActionOpsAsync(namespaceName, role, authenticationData, AuthAction.produce);
                });
    }

    /**
     * Applies the namespace subscription policies, as {@link #canConsumeAsync} does for topic operations.
     */
    private CompletableFuture<Boolean> allowNamespaceSubscriptionOpsAsync(NamespaceName namespaceName, String role,
                                                                          AuthenticationDataSource authData,
                                                                          NamespaceOperation operation) {
        final String subscription = authData != null ? authData.getSubscription() : null;
        if (isBlank(subscription)) {
            return allowTheSpecifiedActionOpsAsync(namespaceName, role, authData, AuthAction.consume);
        }
        return pulsarResources.getNamespaceResources().getPoliciesAsync(namespaceName).thenCompose(policies -> {
            if (policies.isPresent() && !isSubscriptionAllowed(policies.get(), role, subscription)) {
                log.debug()
                        .attr("role", role)
                        .attr("namespace", namespaceName)
                        .attr("subscription", subscription)
                        .attr("operation", operation)
                        .log("Role is not allowed to access the subscription");
                return CompletableFuture.completedFuture(false);
            }
            return allowTheSpecifiedActionOpsAsync(namespaceName, role, authData, AuthAction.consume);
        });
    }

    private static boolean isSubscriptionAllowed(Policies policies, String role, String subscription) {
        Set<String> roles = policies.auth_policies.getSubscriptionAuthentication().get(subscription);
        if (roles != null && !roles.isEmpty() && !roles.contains(role)) {
            return false;
        }
        if (policies.subscription_auth_mode == SubscriptionAuthMode.Prefix) {
            return role != null && subscription.startsWith(role);
        }
        return true;
    }

    private CompletableFuture<Boolean> allowTheSpecifiedActionOpsAsync(NamespaceName namespaceName, String role,
                                                                       AuthenticationDataSource authenticationData,
                                                                       AuthAction authAction) {
        return pulsarResources.getNamespaceResources().getPoliciesAsync(namespaceName).thenApply(policies -> {
            if (!policies.isPresent()) {
                log.debug().attr("namespace", namespaceName).log("Policies node couldn't be found for namespace");
            } else {
                Map<String, Set<AuthAction>> namespaceRoles = policies.get()
                        .auth_policies.getNamespaceAuthentication();
                Set<AuthAction> namespaceActions = namespaceRoles.get(role);
                if (namespaceActions != null && namespaceActions.contains(authAction)) {
                    // The role has namespace level permission
                    return true;
                }

                // Using wildcard
                if (conf.isAuthorizationAllowWildcardsMatching()) {
                    if (checkWildcardPermission(role, authAction, namespaceRoles)) {
                        // The role has namespace level permission by wildcard match
                        return true;
                    }
                }
            }
            return false;
        });
    }

    @Override
    public CompletableFuture<Void> grantPermissionAsync(TopicName topicName, Set<AuthAction> actions,
                                                        String role, String authDataJson) {

        return getPoliciesReadOnlyAsync().thenCompose(readonly -> {
            if (readonly) {
                log.debug("Policies are read-only. Broker cannot do read-write operations");
                throw new IllegalStateException("policies are in readonly mode");
            }
            String topicUri = topicName.toString();
            return pulsarResources.getNamespaceResources()
                    .setPoliciesAsync(topicName.getNamespaceObject(), policies -> {
                        policies.auth_policies.getTopicAuthentication()
                                .computeIfAbsent(topicUri, __ -> new HashMap<>())
                                .put(role, actions);
                        return policies;
                    }).whenComplete((__, ex) -> {
                        if (ex != null) {
                            log.error()
                                    .attr("role", role)
                                    .attr("topic", topicName)
                                    .exception(ex)
                                    .log("Failed to set permissions for role on topic");
                        } else {
                            log.info()
                                    .attr("role", role)
                                    .attr("actions", actions)
                                    .attr("topic", topicUri)
                                    .log("Successfully granted access for role : - topic");
                        }
                    });
        });
    }

    public CompletableFuture<Void> grantPermissionAsync(List<GrantTopicPermissionOptions> options) {
        return checkNamespace(options.stream().map(o -> TopicName.get(o.getTopic()).getNamespace()))
                .thenCompose(__ -> getPoliciesReadOnlyAsync())
                .thenCompose(readonly -> {
                    if (readonly) {
                        log.debug("Policies are read-only. Broker cannot do read-write operations");
                        throw new IllegalStateException("policies are in readonly mode");
                    }
                    TopicName topicName = TopicName.get(options.get(0).getTopic());
                    return pulsarResources.getNamespaceResources()
                            .setPoliciesAsync(topicName.getNamespaceObject(), policies -> {
                                options.stream().forEach(o -> {
                                    final String topicUri = TopicName.get(o.getTopic()).toString();
                                    policies.auth_policies.getTopicAuthentication()
                                            .computeIfAbsent(topicUri, __ -> new HashMap<>())
                                            .put(o.getRole(), o.getActions());
                                });
                                return policies;
                            }).whenComplete((__, ex) -> {
                                if (ex != null) {
                                    log.error().attr("permissions", options).log("Failed to grant permissions for");
                                } else {
                                    log.info().attr("access", options).log("Successfully granted access for");
                                }
                            });
                });
    }

    @Override
    public CompletableFuture<Void> revokePermissionAsync(List<RevokeTopicPermissionOptions> options) {
        return checkNamespace(options.stream().map(o -> TopicName.get(o.getTopic()).getNamespace()))
                .thenCompose(__ -> getPoliciesReadOnlyAsync())
                .thenCompose(readonly -> {
                    if (readonly) {
                        log.debug("Policies are read-only. Broker cannot do read-write operations");
                        throw new IllegalStateException("policies are in readonly mode");
                    }
                    TopicName topicName = TopicName.get(options.get(0).getTopic());
                    return pulsarResources.getNamespaceResources()
                            .setPoliciesAsync(topicName.getNamespaceObject(), policies -> {
                                options.stream().forEach(o -> {
                                    final String topicUri = TopicName.get(o.getTopic()).toString();
                                    policies.auth_policies.getTopicAuthentication()
                                            .computeIfPresent(topicUri, (topicNameUri, roles) -> {
                                                roles.remove(o.getRole());
                                                if (roles.isEmpty()) {
                                                    return  null;
                                                }
                                                return roles;
                                            });
                                });
                                return policies;
                            }).whenComplete((__, ex) -> {
                                if (ex != null) {
                                    log.error()
                                            .attr("permissions", options)
                                            .exception(ex)
                                            .log("Failed to revoke permissions for");
                                } else {
                                    log.info().attr("permissions", options).log("Successfully revoke permissions for");
                                }
                            });
                 });
    }

    private CompletableFuture<Void> checkNamespace(Stream<String> namespaces) {
        boolean sameNamespace = namespaces.distinct().count() == 1;
        if (!sameNamespace) {
            return FutureUtil.failedFuture(new IllegalArgumentException("The namespace should be the same"));
        }
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public CompletableFuture<Void> revokePermissionAsync(TopicName topicName, String role) {
        return getPoliciesReadOnlyAsync().thenCompose(readonly -> {
            if (readonly) {
                log.debug("Policies are read-only. Broker cannot do read-write operations");
                throw new IllegalStateException("policies are in readonly mode");
            }
            return pulsarResources.getNamespaceResources()
                    .setPoliciesAsync(topicName.getNamespaceObject(), policies -> {
                        policies.auth_policies.getTopicAuthentication()
                                .computeIfPresent(topicName.toString(), (topicNameUri, roles) -> {
                                        roles.remove(role);
                                        if (roles.isEmpty()) {
                                            return  null;
                                        }
                                        return roles;
                                });
                        return policies;
                    }).whenComplete((__, ex) -> {
                        if (ex != null) {
                            log.error()
                                    .attr("role", role)
                                    .attr("topic", topicName)
                                    .exception(ex)
                                    .log("Failed to revoke permissions for role on topic");
                        } else {
                            log.info()
                                    .attr("role", role)
                                    .attr("topic", topicName)
                                    .log("Successfully revoke permissions for role on topic");
                        }
                    });
        });
    }

    @Override
    public CompletableFuture<Void> grantPermissionAsync(NamespaceName namespaceName, Set<AuthAction> actions,
                                                        String role, String authDataJson) {
        return getPoliciesReadOnlyAsync().thenCompose(readonly -> {
            if (readonly) {
                log.debug("Policies are read-only. Broker cannot do read-write operations");
                throw new IllegalStateException("policies are in readonly mode");
            }
            return pulsarResources.getNamespaceResources()
                    .setPoliciesAsync(namespaceName, policies -> {
                        policies.auth_policies.getNamespaceAuthentication().put(role, actions);
                        return policies;
                    }).whenComplete((__, ex) -> {
                        if (ex != null) {
                            log.error()
                                    .attr("role", role)
                                    .attr("namespace", namespaceName)
                                    .exception(ex)
                                    .log("Failed to set permissions for role namespace");
                        } else {
                            log.info()
                                    .attr("role", role)
                                    .attr("actions", actions)
                                    .attr("namespace", namespaceName)
                                    .log("Successfully granted access for role : - namespace");
                        }
                    });
        });
    }

    @Override
    public CompletableFuture<Void> revokePermissionAsync(NamespaceName namespaceName, String role) {
        return getPoliciesReadOnlyAsync().thenCompose(readonly -> {
            if (readonly) {
                log.debug("Policies are read-only. Broker cannot do read-write operations");
                throw new RestException(Response.Status.FORBIDDEN, "Broker is forbidden to do read-write operations");
            }
            return pulsarResources.getNamespaceResources()
                    .setPoliciesAsync(namespaceName, policies -> {
                        policies.auth_policies.getNamespaceAuthentication().remove(role);
                        return policies;
                    }).whenComplete((__, ex) -> {
                        if (ex != null) {
                            log.error()
                                    .attr("role", role)
                                    .attr("namespace", namespaceName)
                                    .exception(ex)
                                    .log("Failed to revoke permissions for role namespace");
                        } else {
                            log.info()
                                    .attr("role", role)
                                    .attr("namespace", namespaceName)
                                    .log("Successfully revoke permissions for role namespace");
                        }
                    });
        });
    }

    @Override
    public CompletableFuture<Void> grantSubscriptionPermissionAsync(NamespaceName namespace, String subscriptionName,
                                                                    Set<String> roles, String authDataJson) {
        return updateSubscriptionPermissionAsync(namespace, subscriptionName, roles, false);
    }

    @Override
    public CompletableFuture<Void> revokeSubscriptionPermissionAsync(NamespaceName namespace, String subscriptionName,
                                                                     String role, String authDataJson) {
        return updateSubscriptionPermissionAsync(namespace, subscriptionName, Collections.singleton(role), true);
    }

    private CompletableFuture<Void> updateSubscriptionPermissionAsync(NamespaceName namespace, String subscriptionName,
                                                                      Set<String> roles, boolean remove) {
        return getPoliciesReadOnlyAsync().thenCompose(readonly -> {
            if (readonly) {
                log.debug("Policies are read-only. Broker cannot do read-write operations");
                if (remove) {
                    throw new RestException(Response.Status.FORBIDDEN,
                            "Broker is forbidden to do read-write operations");
                }
                throw new IllegalStateException("policies are in readonly mode");
            }
            return pulsarResources.getNamespaceResources()
                    .setPoliciesAsync(namespace, policies -> {
                        if (remove) {
                            Set<String> subscriptionAuth =
                                    policies.auth_policies.getSubscriptionAuthentication().get(subscriptionName);
                            if (subscriptionAuth != null) {
                                subscriptionAuth.removeAll(roles);
                                if (subscriptionAuth.isEmpty()) {
                                    policies.auth_policies.getSubscriptionAuthentication().remove(subscriptionName);
                                }
                            } else {
                                log.info()
                                        .attr("namespace", namespace)
                                        .attr("role", roles)
                                        .attr("sub", subscriptionName)
                                        .log("Couldn't find role while revoking for sub");
                                throw new RestException(Response.Status.NOT_FOUND, String.format(
                                        "Subscription %s has no permissions on namespace %s",
                                        subscriptionName, namespace));
                            }
                        } else {
                            policies.auth_policies.getSubscriptionAuthentication().put(subscriptionName, roles);
                        }
                        return policies;
                    }).whenComplete((__, throwable) -> {
                        if (throwable != null) {
                            log.error()
                                    .attr("subscriptionName", subscriptionName)
                                    .attr("role", roles)
                                    .attr("namespace", namespace)
                                    .exception(throwable)
                                    .log("Failed to set permissions for role on namespace");
                        } else {
                            log.info()
                                    .attr("namespace", namespace)
                                    .attr("role", roles)
                                    .attr("sub", subscriptionName)
                                    .log("Successfully granted access for role for sub");
                        }
                    });
        });
    }

    private CompletableFuture<Boolean> checkAuthorization(TopicName topicName, String role, AuthAction action) {
        return checkPermission(topicName, role, action);
    }

    public CompletableFuture<Boolean> checkPermission(TopicName topicName, String role, AuthAction action) {
        // A segment of a scalable topic has no permissions of its own: it is authorized with the
        // topic-level permissions granted on its parent topic://.
        TopicName permissionsTopicName =
                topicName.isSegment() ? SegmentTopicName.getParentTopicName(topicName) : topicName;
        return pulsarResources.getNamespaceResources().getPoliciesAsync(topicName.getNamespaceObject())
                .thenApply(policies -> {
                    if (!policies.isPresent()) {
                        log.debug().attr("topic", topicName).log("Policies node couldn't be found for topic");
                    } else {
                        Map<String, Set<AuthAction>> namespaceRoles = policies.get().auth_policies
                                .getNamespaceAuthentication();
                        Set<AuthAction> namespaceActions = namespaceRoles.get(role);
                        if (namespaceActions != null && namespaceActions.contains(action)) {
                            // The role has namespace level permission
                            return true;
                        }

                        Map<String, Set<AuthAction>> topicRoles = policies.get().auth_policies.getTopicAuthentication()
                                .get(permissionsTopicName.toString());
                        if (topicRoles != null && role != null) {
                            // Topic has custom policy
                            Set<AuthAction> topicActions = topicRoles.get(role);
                            if (topicActions != null && topicActions.contains(action)) {
                                // The role has topic level permission
                                return true;
                            }
                        }

                        // Using wildcard
                        if (conf.isAuthorizationAllowWildcardsMatching()) {
                            if (checkWildcardPermission(role, action, namespaceRoles)) {
                                // The role has namespace level permission by wildcard match
                                return true;
                            }

                            if (topicRoles != null && checkWildcardPermission(role, action, topicRoles)) {
                                // The role has topic level permission by wildcard match
                                return true;
                            }
                        }

                        // If the partition number of the partitioned topic having topic level policy is updated,
                        // the new sub partitions may not inherit the policy of the partition topic.
                        // We can also check the permission of partitioned topic.
                        // For https://github.com/apache/pulsar/issues/10300
                        // A scalable topic has no partitions: a "-partition-N" suffix is part of its name.
                        if (permissionsTopicName.isPartitioned() && !permissionsTopicName.isScalable()) {
                            topicRoles = policies.get().auth_policies
                                    .getTopicAuthentication().get(permissionsTopicName.getPartitionedTopicName());
                            if (topicRoles != null) {
                                // Topic has custom policy
                                Set<AuthAction> topicActions = topicRoles.get(role);
                                if (topicActions != null && topicActions.contains(action)) {
                                    // The role has topic level permission
                                    return true;
                                }
                            }
                        }
                    }
                    return false;
                });
    }

    private boolean checkWildcardPermission(String checkedRole, AuthAction checkedAction,
            Map<String, Set<AuthAction>> permissionMap) {
        for (Map.Entry<String, Set<AuthAction>> permissionData : permissionMap.entrySet()) {
            String permittedRole = permissionData.getKey();
            Set<AuthAction> permittedActions = permissionData.getValue();

            // Prefix match
            if (checkedRole != null) {
                if (permittedRole.charAt(permittedRole.length() - 1) == '*'
                        && checkedRole.startsWith(permittedRole.substring(0, permittedRole.length() - 1))
                        && permittedActions.contains(checkedAction)) {
                    return true;
                }

                // Suffix match
                if (permittedRole.charAt(0) == '*' && checkedRole.endsWith(permittedRole.substring(1))
                        && permittedActions.contains(checkedAction)) {
                    return true;
                }
            }
        }
        return false;
    }


    @Override
    public void close() throws IOException {
        // No-op
    }

    private CompletableFuture<Boolean> getPoliciesReadOnlyAsync() {
        return pulsarResources.getNamespaceResources().getPoliciesReadOnlyAsync();
    }

    @Override
    public CompletableFuture<Boolean> allowTenantOperationAsync(String tenantName,
                                                                String role,
                                                                TenantOperation operation,
                                                                AuthenticationDataSource authData) {
        return validateTenantAdminAccess(tenantName, role, authData);
    }

    @Override
    public CompletableFuture<Boolean> allowNamespaceOperationAsync(NamespaceName namespaceName,
                                                                   String role,
                                                                   NamespaceOperation operation,
                                                                   AuthenticationDataSource authData) {
        log.debug()
                .attr("allowNamespaceOperationAsync", operation.name())
                .attr("namespaceName", namespaceName)
                .log("Check allowNamespaceOperationAsync on");

        return validateTenantAdminAccess(namespaceName.getTenant(), role, authData)
                .thenCompose(isSuperUserOrAdmin -> {
                    log.debug()
                            .attr("role", role)
                            .attr("allowed", operation)
                            .attr("namespace", namespaceName)
                            .attr("isSuperUserOrAdmin", isSuperUserOrAdmin)
                            .log("Verify if role is allowed to to namespace : isSuperUserOrAdmin");
                    if (isSuperUserOrAdmin) {
                        return CompletableFuture.completedFuture(true);
                    } else {
                        switch (operation) {
                            case PACKAGES:
                                return allowTheSpecifiedActionOpsAsync(
                                        namespaceName, role, authData, AuthAction.packages);
                            case GET_TOPIC:
                            case GET_TOPICS:
                            case GET_BUNDLE:
                                return allowConsumeOrProduceOpsAsync(namespaceName, role, authData);
                            case UNSUBSCRIBE:
                            case CLEAR_BACKLOG:
                                return allowNamespaceSubscriptionOpsAsync(namespaceName, role, authData, operation);
                            case TRIM_TOPIC:
                                return allowTheSpecifiedActionOpsAsync(
                                        namespaceName, role, authData, AuthAction.consume);
                            case CREATE_TOPIC:
                            case DELETE_TOPIC:
                            case ADD_BUNDLE:
                            case DELETE_BUNDLE:
                            case GRANT_PERMISSION:
                            case GET_PERMISSION:
                            case REVOKE_PERMISSION:
                                return CompletableFuture.completedFuture(false);
                            default:
                                return FutureUtil.failedFuture(new IllegalStateException(
                                        "NamespaceOperation [" + operation.name() + "] is not supported."));
                        }
                    }
                });
    }

    @Override
    public CompletableFuture<Boolean> allowNamespacePolicyOperationAsync(NamespaceName namespaceName,
                                                                         PolicyName policy,
                                                                         PolicyOperation operation,
                                                                         String role,
                                                                         AuthenticationDataSource authData) {
        return validateTenantAdminAccess(namespaceName.getTenant(), role, authData);
    }

    @Override
    public CompletableFuture<Boolean> allowTopicOperationAsync(TopicName topicName,
                                                               String role,
                                                               TopicOperation operation,
                                                               AuthenticationDataSource authData) {
        log.debug()
                .attr("allowTopicOperationAsync", operation.name())
                .attr("topicName", topicName)
                .log("Check allowTopicOperationAsync on");

        return validateTenantAdminAccess(topicName.getTenant(), role, authData)
                .thenCompose(isSuperUserOrAdmin -> {
                    log.debug()
                            .attr("role", role)
                            .attr("allowed", operation)
                            .attr("topic", topicName)
                            .attr("isSuperUserOrAdmin", isSuperUserOrAdmin)
                            .log("Verify if role is allowed to to topic : isSuperUserOrAdmin");
                    if (isSuperUserOrAdmin) {
                        return CompletableFuture.completedFuture(true);
                    } else {
                        switch (operation) {
                            case LOOKUP:
                            case GET_STATS:
                            case GET_METADATA:
                                return canLookupAsync(topicName, role, authData);
                            case PRODUCE:
                                return canProduceAsync(topicName, role, authData);
                            case GET_SUBSCRIPTIONS:
                            case CONSUME:
                            case SUBSCRIBE:
                            case UNSUBSCRIBE:
                            case SKIP:
                            case EXPIRE_MESSAGES:
                            case PEEK_MESSAGES:
                            case RESET_CURSOR:
                            case GET_BACKLOG_SIZE:
                            case SET_REPLICATED_SUBSCRIPTION_STATUS:
                            case GET_REPLICATED_SUBSCRIPTION_STATUS:
                                return canConsumeAsync(topicName, role, authData, authData.getSubscription());
                            case TERMINATE:
                            case MIGRATE_TO_SCALABLE:
                            case COMPACT:
                            case OFFLOAD:
                            case UNLOAD:
                            case TRIM_TOPIC:
                            case DELETE_METADATA:
                            case UPDATE_METADATA:
                            case ADD_BUNDLE_RANGE:
                            case GET_BUNDLE_RANGE:
                            case DELETE_BUNDLE_RANGE:
                                return CompletableFuture.completedFuture(false);
                            default:
                                return FutureUtil.failedFuture(new IllegalStateException(
                                        "TopicOperation [" + operation.name() + "] is not supported."));
                        }
                    }
                });
    }

    @Override
    public CompletableFuture<Boolean> allowBrokerOperationAsync(String clusterName, String brokerId,
                                                                BrokerOperation brokerOperation, String role,
                                                                AuthenticationDataSource authData) {
        return isSuperUser(role, authData, conf);
    }

    @Override
    public CompletableFuture<Boolean> allowTopicPolicyOperationAsync(TopicName topicName, String role,
                                                                     PolicyName policyName,
                                                                     PolicyOperation policyOperation,
                                                                     AuthenticationDataSource authData) {
        return validateTenantAdminAccess(topicName.getTenant(), role, authData);
    }

    public CompletableFuture<Boolean> validateTenantAdminAccess(String tenantName, String role,
                                                                AuthenticationDataSource authData) {
        return isSuperUser(role, authData, conf)
                .thenCompose(isSuperUser -> {
                    if (isSuperUser) {
                        return CompletableFuture.completedFuture(true);
                    }
                    return pulsarResources.getTenantResources()
                            .getTenantAsync(tenantName)
                            // Failing to read the tenant is a broker-side fault, so it is handled here, on the
                            // stage that can actually fail. Keeping this handler off the stage below prevents the
                            // expected "tenant does not exist" rejection from being reported as an error.
                            .exceptionally(ex -> {
                                Throwable cause = FutureUtil.unwrapCompletionException(ex);
                                if (cause instanceof NotFoundException) {
                                    log.warn()
                                            .attr("tenant", tenantName)
                                            .log("Failed to get tenant info data for non existing tenant");
                                    return Optional.empty();
                                }
                                log.error().attr("tenant", tenantName).exception(cause).log("Failed to get tenant");
                                throw new RestException(cause);
                            })
                            .thenCompose(op -> {
                                if (op.isPresent()) {
                                    return isTenantAdmin(tenantName, role, op.get(), authData);
                                }
                                // A client naming a tenant that does not exist is a client error, not a broker
                                // fault: reject it without logging. Any client can trigger this at will, and the
                                // caller (e.g. ServerCnx) already logs the rejection at its own level.
                                throw new RestException(Response.Status.NOT_FOUND, "Tenant does not exist");
                            });
                });
    }

    @Override
    public CompletableFuture<Void> removePermissionsAsync(TopicName topicName) {
        return getPoliciesReadOnlyAsync().thenCompose(readonly -> {
            if (readonly) {
                log.debug("Policies are read-only. Broker cannot do read-write operations");
                throw new IllegalStateException("policies are in readonly mode");
            }
            return pulsarResources.getNamespaceResources().getPoliciesAsync(topicName.getNamespaceObject())
                    .thenCompose(policies -> {
                        if (!policies.isPresent()
                                || !policies.get().auth_policies.getTopicAuthentication()
                                .containsKey(topicName.toString())) {
                            return CompletableFuture.completedFuture(null);
                        }
                        return pulsarResources.getNamespaceResources().
                                setPoliciesAsync(topicName.getNamespaceObject(), policies2 -> {
                                    policies2.auth_policies.getTopicAuthentication().remove(topicName.toString());
                                    return policies2;
                            }).whenComplete((__, ex) -> {
                                if (ex != null) {
                                    log.error()
                                            .attr("topic", topicName)
                                            .exception(ex)
                                            .log("Failed to remove permissions on topic");
                                } else {
                                    log.info().attr("topic", topicName).log("Successfully remove permissions on topic");
                                }
                            });
                    });
        });
    }

    @Override
    public CompletableFuture<Void> copyPermissionsAsync(TopicName sourceTopicName, TopicName targetTopicName) {
        NamespaceName namespace = sourceTopicName.getNamespaceObject();
        if (!namespace.equals(targetTopicName.getNamespaceObject())) {
            return FutureUtil.failedFuture(new IllegalArgumentException("Can't copy the permissions of "
                    + sourceTopicName + " to a topic of another namespace: " + targetTopicName));
        }
        String sourceTopicUri = sourceTopicName.toString();
        String targetTopicUri = targetTopicName.toString();
        NamespaceResources namespaceResources = pulsarResources.getNamespaceResources();
        // Not the cached policies: they may miss a permission granted on another broker just before.
        return namespaceResources.refreshAndGetPoliciesAsync(namespace).thenCompose(latestPolicies -> {
            if (!latestPolicies.map(policies -> hasTopicPermissions(policies, sourceTopicUri)).orElse(false)) {
                // Nothing to copy: don't require the policies to be writable.
                return CompletableFuture.completedFuture(null);
            }
            return getPoliciesReadOnlyAsync().thenCompose(readonly -> {
                if (readonly) {
                    log.debug("Policies are read-only. Broker cannot do read-write operations");
                    throw new IllegalStateException("policies are in readonly mode");
                }
                AtomicReference<Set<String>> copiedRoles = new AtomicReference<>(Set.of());
                return namespaceResources.setPoliciesAsync(namespace, policies -> {
                    // Read the source permissions from the version of the policies being updated, which is the
                    // latest one when the update is retried after a concurrent change: a permission revoked
                    // meanwhile must not be copied.
                    Map<String, Map<String, Set<AuthAction>>> topicPermissions =
                            policies.auth_policies.getTopicAuthentication();
                    Map<String, Set<AuthAction>> sourceRoles = topicPermissions.getOrDefault(sourceTopicUri, Map.of());
                    copiedRoles.set(Set.copyOf(sourceRoles.keySet()));
                    if (!sourceRoles.isEmpty()) {
                        Map<String, Set<AuthAction>> targetRoles =
                                topicPermissions.computeIfAbsent(targetTopicUri, __ -> new HashMap<>());
                        sourceRoles.forEach((role, actions) -> {
                            Set<AuthAction> granted = new HashSet<>(actions);
                            granted.addAll(targetRoles.getOrDefault(role, Set.of()));
                            targetRoles.put(role, granted);
                        });
                    }
                    return policies;
                }).whenComplete((__, ex) -> {
                    if (ex != null) {
                        log.error()
                                .attr("sourceTopic", sourceTopicName)
                                .attr("targetTopic", targetTopicName)
                                .exception(ex)
                                .log("Failed to copy permissions to topic");
                    } else {
                        log.info()
                                .attr("sourceTopic", sourceTopicName)
                                .attr("targetTopic", targetTopicName)
                                .attr("roles", copiedRoles.get())
                                .log("Successfully copied permissions to topic");
                    }
                });
            });
        });
    }

    private static boolean hasTopicPermissions(Policies policies, String topicUri) {
        Map<String, Set<AuthAction>> roles = policies.auth_policies.getTopicAuthentication().get(topicUri);
        return roles != null && !roles.isEmpty();
    }

    @Override
    public CompletableFuture<Map<String, Set<AuthAction>>> getPermissionsAsync(TopicName topicName) {
        return getPoliciesReadOnlyAsync().thenCompose(readonly -> {
            if (readonly) {
                log.debug("Policies are read-only. Broker cannot do read-write operations");
                throw new IllegalStateException("policies are in readonly mode");
            }
            return pulsarResources.getNamespaceResources().getPoliciesAsync(topicName.getNamespaceObject())
                    .thenApply(policies -> {
                        if (!policies.isPresent()) {
                            throw new RestException(Response.Status.NOT_FOUND, "Namespace does not exist");
                        }
                        Map<String, Set<AuthAction>> permissions = new HashMap<>();
                        String topicUri = topicName.toString();
                        AuthPolicies auth = policies.get().auth_policies;
                        // First add namespace level permissions
                        permissions.putAll(auth.getNamespaceAuthentication());
                        // Then add topic level permissions
                        if (auth.getTopicAuthentication().containsKey(topicUri)) {
                            for (Map.Entry<String, Set<AuthAction>> entry :
                                    auth.getTopicAuthentication().get(topicUri).entrySet()) {
                                String role = entry.getKey();
                                Set<AuthAction> topicPermissions = entry.getValue();

                                if (!permissions.containsKey(role)) {
                                    permissions.put(role, topicPermissions);
                                } else {
                                    // Do the union between namespace and topic level
                                    Set<AuthAction> union = Sets.union(permissions.get(role), topicPermissions);
                                    permissions.put(role, union);
                                }
                            }
                        }
                        return permissions;
                    }).whenComplete((__, ex) -> {
                        if (ex != null) {
                            log.error()
                                    .attr("topic", topicName)
                                    .exception(ex)
                                    .log("Failed to get permissions on topic");
                        } else {
                            log.info().attr("topic", topicName).log("Successfully get permissions on topic");
                        }
                    });
        });
    }

    @Override
    public CompletableFuture<Map<String, Set<String>>> getSubscriptionPermissionsAsync(NamespaceName namespaceName) {
        return getPoliciesReadOnlyAsync().thenCompose(readonly -> {
            if (readonly) {
                log.debug("Policies are read-only. Broker cannot do read-write operations");
                throw new IllegalStateException("policies are in readonly mode");
            }
            return pulsarResources.getNamespaceResources().getPoliciesAsync(namespaceName)
                    .thenApply(policies -> {
                        if (!policies.isPresent()) {
                            throw new RestException(Response.Status.NOT_FOUND, "Namespace does not exist");
                        }

                        return policies.get().auth_policies.getSubscriptionAuthentication();
                    }).whenComplete((__, ex) -> {
                        if (ex != null) {
                            log.error()
                                    .attr("namespace", namespaceName)
                                    .exception(ex)
                                    .log("Failed to get subscription permissions on namespace");
                        } else {
                            log.info()
                                    .attr("namespaceName", namespaceName)
                                    .log("Successfully get subscription permissions on namespaceName");
                        }
                    });
        });
    }

    @Override
    public CompletableFuture<Map<String, Set<AuthAction>>> getPermissionsAsync(NamespaceName namespaceName) {
        return getPoliciesReadOnlyAsync().thenCompose(readonly -> {
            if (readonly) {
                log.debug("Policies are read-only. Broker cannot do read-write operations");
                throw new IllegalStateException("policies are in readonly mode");
            }
            return pulsarResources.getNamespaceResources().getPoliciesAsync(namespaceName)
                    .thenApply(policies -> {
                        if (!policies.isPresent()) {
                            throw new RestException(Response.Status.NOT_FOUND, "Namespace does not exist");
                        }
                        return policies.get().auth_policies.getNamespaceAuthentication();
                    }).whenComplete((__, ex) -> {
                        if (ex != null) {
                            log.error()
                                    .attr("namespaceName", namespaceName)
                                    .exception(ex)
                                    .log("Failed to get permissions on namespaceName");
                        } else {
                            log.info()
                                    .attr("namespaceName", namespaceName)
                                    .log("Successfully get permissions on namespaceName");
                        }
                    });
        });
    }

    @Override
    public CompletableFuture<Boolean> allowClusterOperationAsync(String clusterName, ClusterOperation clusterOperation,
                                                                 String role, AuthenticationDataSource authData) {
        return isSuperUser(role, authData, conf);
    }

    @Override
    public CompletableFuture<Boolean> allowClusterPolicyOperationAsync(String clusterName, String role,
                                                                       PolicyName policy,
                                                                       PolicyOperation operation,
                                                                       AuthenticationDataSource authData) {
        return isSuperUser(role, authData, conf);
    }
}
