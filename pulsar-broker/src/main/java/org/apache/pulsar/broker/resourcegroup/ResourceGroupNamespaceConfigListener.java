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
package org.apache.pulsar.broker.resourcegroup;

import static org.apache.pulsar.common.util.Runnables.catchingAndLoggingThrowables;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Supplier;
import lombok.CustomLog;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.resources.NamespaceResources;
import org.apache.pulsar.broker.resources.TenantResources;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.policies.data.Policies;
import org.apache.pulsar.common.util.Backoff;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.api.Notification;
import org.apache.pulsar.metadata.api.NotificationType;

/**
 * Resource Group Namespace Config Listener.
 *
 * <P>Meta data store listener of updates to namespace attachment to resource groups.
 * <P>Listens to namespace(policy) config changes and updates internal data structures.
 *
 * @see <a href="https://github.com/apache/pulsar/wiki/PIP-82%3A-Tenant-and-namespace-level-rate-limiting">Global-quotas</a>
 *
 */
@CustomLog
public class ResourceGroupNamespaceConfigListener implements Consumer<Notification>, AutoCloseable {
    private final ResourceGroupService rgService;
    private final PulsarService pulsarService;
    private final NamespaceResources namespaceResources;
    private final TenantResources tenantResources;
    private final ResourceGroupConfigListener rgConfigListener;
    private final Runnable cancelListener;
    private final ConcurrentHashMap<NamespaceName, CompletableFuture<Void>> pendingNamespaceUpdates =
            new ConcurrentHashMap<>();
    // Repeated reloads share one scheduled retry of the existence check per namespace.
    private final Map<NamespaceName, ScheduledFuture<?>> pendingRetries = new ConcurrentHashMap<>();
    // Policy changes can supersede a pending policy read independently of an existence check.
    private final Map<NamespaceName, PolicyRetry> pendingPolicyRetries = new ConcurrentHashMap<>();
    private volatile boolean closed;

    private static final class PolicyRetry {
        private final Backoff backoff = Backoff.create();
        private ScheduledFuture<?> task;
    }

    public ResourceGroupNamespaceConfigListener(ResourceGroupService rgService, PulsarService pulsarService,
            ResourceGroupConfigListener rgConfigListener) {
        this.rgService = rgService;
        this.pulsarService = pulsarService;
        this.namespaceResources = pulsarService.getPulsarResources().getNamespaceResources();
        this.tenantResources = pulsarService.getPulsarResources().getTenantResources();
        this.rgConfigListener = rgConfigListener;
        loadAllNamespaceResourceGroups();
        cancelListener = this.namespaceResources.getStore().registerCancellableListener(this);
    }

    /**
     * Stop following the changes of the namespaces in the metadata store.
     */
    @Override
    public void close() {
        closed = true;
        cancelListener.run();
        cancelPendingRetries();
    }

    // The executor still runs delayed tasks after its shutdown, so a pending retry would delay the broker shutdown
    private void cancelPendingRetries() {
        pendingRetries.values().forEach(retry -> retry.cancel(false));
        pendingPolicyRetries.keySet().forEach(this::cancelPolicyRetry);
    }

    private void enqueueNamespaceUpdate(NamespaceName nsName, Supplier<CompletableFuture<Void>> update) {
        // Publish the new tail before attaching any callbacks that may reenter the map.
        CompletableFuture<Void> next = new CompletableFuture<>();
        CompletableFuture<Void> previous = pendingNamespaceUpdates.put(nsName, next);
        // Dispatch queued updates on the executor so synchronous completions cannot grow the call stack.
        CompletableFuture<Void> start = previous == null ? CompletableFuture.completedFuture(null)
                : previous.handleAsync((__, ex) -> null, pulsarService.getExecutor());
        start.thenCompose(__ -> update.get()).whenComplete((__, ex) -> {
            if (ex != null) {
                log.error()
                        .attr("namespace", nsName)
                        .exception(ex)
                        .log("Exception when updating namespace resource group");
            }
            pendingNamespaceUpdates.remove(nsName, next);
            if (ex == null) {
                next.complete(null);
            } else {
                next.completeExceptionally(ex);
            }
        });
    }

    private void updateNamespaceResourceGroup(NamespaceName nsName) {
        enqueueNamespaceUpdate(nsName, () -> {
            cancelPolicyRetry(nsName);
            return readNamespacePolicies(nsName, null);
        });
    }

    private CompletableFuture<Void> readNamespacePolicies(NamespaceName nsName, PolicyRetry retry) {
        if (closed) {
            return CompletableFuture.completedFuture(null);
        }
        return FutureUtil.supplySafely(() -> namespaceResources.getPoliciesAsync(nsName))
                .handleAsync((policies, error) -> {
                    if (closed) {
                        return null;
                    }
                    if (error == null) {
                        reconcileNamespaceResourceGroup(nsName, policies.orElse(null));
                    } else if (FutureUtil.unwrapCompletionException(error) instanceof Error) {
                        throw FutureUtil.wrapToCompletionException(error);
                    } else {
                        schedulePolicyRetry(nsName, retry, error);
                    }
                    return null;
                }, pulsarService.getExecutor());
    }

    private void schedulePolicyRetry(NamespaceName nsName, PolicyRetry previous, Throwable error) {
        PolicyRetry retry = previous == null ? new PolicyRetry() : previous;
        long delayMs = retry.backoff.next().toMillis();
        var event = log.warn().attr("namespace", nsName).attr("afterMs", delayMs);
        (previous == null ? event.exception(error) : event.exceptionMessage(error))
                .log("Failed to read namespace policies for resource group, retrying");
        // Release the queue during backoff. A newer update or deletion can supersede even an enqueued retry.
        retry.task = pulsarService.getExecutor().schedule(() -> enqueueNamespaceUpdate(nsName, () -> {
            if (!pendingPolicyRetries.remove(nsName, retry)) {
                return CompletableFuture.completedFuture(null);
            }
            return readNamespacePolicies(nsName, retry);
        }), delayMs, TimeUnit.MILLISECONDS);
        pendingPolicyRetries.put(nsName, retry);
        if (closed) {
            // The listener may have closed while the retry was being scheduled.
            cancelPolicyRetry(nsName);
        }
    }

    private void cancelPolicyRetry(NamespaceName nsName) {
        PolicyRetry retry = pendingPolicyRetries.remove(nsName);
        if (retry != null) {
            retry.task.cancel(false);
        }
    }

    private void unregisterNamespaceResourceGroup(NamespaceName nsName) {
        enqueueNamespaceUpdate(nsName, () -> {
            cancelPolicyRetry(nsName);
            ResourceGroup rg = rgService.getNamespaceResourceGroup(nsName);
            if (rg != null) {
                try {
                    rgService.unRegisterNameSpace(rg.resourceGroupName, nsName);
                } catch (PulsarAdminException e) {
                    log.error().exception(e).log("Failed to unregister namespace");
                }
            }
            return CompletableFuture.completedFuture(null);
        });
    }

    private void loadAllNamespaceResourceGroups() {
        tenantResources.listTenantsAsync().whenComplete((tenantList, ex) -> {
            if (ex != null) {
                log.error().exception(ex).log("Exception when fetching tenants");
                return;
            }
            for (String ts: tenantList) {
                namespaceResources.listNamespacesAsync(ts).whenComplete((nsList, ex1) -> {
                    if (ex1 != null) {
                        log.error().exception(ex1).log("Exception when fetching namespaces");
                    } else {
                        for (String ns : nsList) {
                            loadNamespaceResourceGroup(NamespaceName.get(ts, ns), Backoff.create(), true);
                        }
                    }
                });
            }
        });
    }

    private void loadNamespaceResourceGroup(NamespaceName nsName, Backoff backoff, boolean firstAttempt) {
        namespaceResources.namespaceExistsAsync(nsName).whenComplete((exists, ex) -> {
            if (ex != null) {
                retryLoadNamespaceResourceGroup(nsName, backoff, firstAttempt, ex);
            } else if (exists) {
                updateNamespaceResourceGroup(nsName);
            }
        });
    }

    private void retryLoadNamespaceResourceGroup(NamespaceName nsName, Backoff backoff, boolean firstAttempt,
                                                 Throwable ex) {
        if (closed) {
            return;
        }
        pendingRetries.computeIfAbsent(nsName, __ -> {
            long delayMs = backoff.next().toMillis();
            var event = log.warn().attr("namespace", nsName).attr("afterMs", delayMs);
            // The stack trace is only logged once, to keep the log readable during a long outage
            (firstAttempt ? event.exception(ex) : event.exceptionMessage(ex))
                    .log("Failed to check if the namespace exists while loading its resource group, retrying later");
            return pulsarService.getExecutor().schedule(catchingAndLoggingThrowables(() -> {
                pendingRetries.remove(nsName);
                if (!closed) {
                    loadNamespaceResourceGroup(nsName, backoff, false);
                }
            }), delayMs, TimeUnit.MILLISECONDS);
        });
        if (closed) {
            // The listener was closed in the meantime, and close() may have missed this retry
            cancelPendingRetries();
        }
    }

    public void reloadAllNamespaceResourceGroups() {
        loadAllNamespaceResourceGroups();
    }

    public void reconcileNamespaceResourceGroup(NamespaceName ns, Policies policy) {
        boolean delete = false, add = false;
        org.apache.pulsar.broker.resourcegroup.ResourceGroup current = rgService
                .getNamespaceResourceGroup(ns);

        if (policy == null || policy.resource_group_name == null) {
            if (current != null) {
                delete = true;
            }
        } else {
            if (current == null) {
                add = true;
            }
            if (current != null && !policy.resource_group_name.equals(current.resourceGroupName)) {
                delete = true;
                add = true;
            }
        }
        boolean unregistering = delete;
        try {
            if (delete) {
                log.info()
                        .attr("namespace", ns)
                        .attr("resourceGroup", current.resourceGroupName)
                        .log("Unregistering namespace from resource group");
                rgService.unRegisterNameSpace(current.resourceGroupName, ns);
            }
            if (add) {
                unregistering = false;
                log.info()
                        .attr("namespace", ns)
                        .attr("resourceGroup", policy.resource_group_name)
                        .log("Registering namespace with resource group");
                rgService.registerNameSpace(policy.resource_group_name, ns);
            }
        } catch (PulsarAdminException e) {
            log.error()
                    .attr("operation", unregistering ? "unregister" : "register")
                    .attr("namespace", ns)
                    .attr("resourceGroup", unregistering ? current.resourceGroupName : policy.resource_group_name)
                    .exception(e)
                    .log("Failed to update namespace with resource group");
        }
    }

    @Override
    public void accept(Notification notification) {
        String notifyPath = notification.getPath();

        if (!NamespaceResources.pathIsFromNamespace(notifyPath)) {
            return;
        }
        String[] parts = notifyPath.split("/");
        if (parts.length < 4) {
            // We are only interested in the tenant and namespace level notifications
            return;
        }
        log.info()
                .attr("path", notifyPath)
                .attr("type", notification.getType())
                .log("Metadata store notification: Path , Type");

        if (parts.length == 4 && notification.getType() == NotificationType.ChildrenChanged) {
            // Namespace add/delete
            reloadAllNamespaceResourceGroups();
        } else if (parts.length == 5) {
            switch (notification.getType()) {
                case Modified: {
                    NamespaceName nsName = NamespaceResources.namespaceFromPath(notifyPath);
                    updateNamespaceResourceGroup(nsName);
                    break;
                }
                case Deleted: {
                    NamespaceName nsName = NamespaceResources.namespaceFromPath(notifyPath);
                    unregisterNamespaceResourceGroup(nsName);
                    break;
                }
            default:
                break;
            }
        }
    }
}
