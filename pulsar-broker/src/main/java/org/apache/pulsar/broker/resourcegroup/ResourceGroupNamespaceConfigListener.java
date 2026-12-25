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
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import lombok.CustomLog;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.resources.NamespaceResources;
import org.apache.pulsar.broker.resources.TenantResources;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.policies.data.Policies;
import org.apache.pulsar.common.util.Backoff;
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
    // Namespaces with a scheduled retry, so that repeated reloads don't add more retries for the same namespace
    private final Set<NamespaceName> pendingRetries = ConcurrentHashMap.newKeySet();
    private volatile boolean closed;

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
    }

    private void updateNamespaceResourceGroup(NamespaceName nsName) {
        namespaceResources.getPoliciesAsync(nsName).whenCompleteAsync((optionalPolicies, ex) -> {
            if (ex != null) {
                log.error().attr("namespace", nsName).exception(ex).log("Exception when getting namespace");
                return;
            }
            Policies policy = optionalPolicies.get();
            reconcileNamespaceResourceGroup(nsName, policy);
        }, pulsarService.getExecutor());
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
                            loadNamespaceResourceGroup(NamespaceName.get(ts, ns), Backoff.create());
                        }
                    }
                });
            }
        });
    }

    private void loadNamespaceResourceGroup(NamespaceName nsName, Backoff backoff) {
        namespaceResources.namespaceExistsAsync(nsName).whenComplete((exists, ex) -> {
            if (ex != null) {
                retryLoadNamespaceResourceGroup(nsName, backoff, ex);
            } else if (exists) {
                updateNamespaceResourceGroup(nsName);
            }
        });
    }

    private void retryLoadNamespaceResourceGroup(NamespaceName nsName, Backoff backoff, Throwable ex) {
        if (closed || !pendingRetries.add(nsName)) {
            return;
        }
        long delayMs = backoff.next().toMillis();
        log.warn()
                .attr("namespace", nsName)
                .attr("afterMs", delayMs)
                .exception(ex)
                .log("Failed to check if the namespace exists while loading its resource group, retrying later");
        pulsarService.getExecutor().schedule(catchingAndLoggingThrowables(() -> {
            pendingRetries.remove(nsName);
            if (!closed) {
                loadNamespaceResourceGroup(nsName, backoff);
            }
        }), delayMs, TimeUnit.MILLISECONDS);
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
            }
        }
        try {
            if (delete) {
                log.info()
                        .attr("namespace", ns)
                        .attr("resourceGroup", current.resourceGroupName)
                        .log("Unregistering namespace from resource group");
                rgService.unRegisterNameSpace(current.resourceGroupName, ns);
            }
            if (add) {
                log.info()
                        .attr("namespace", ns)
                        .attr("resourceGroup", policy.resource_group_name)
                        .log("Registering namespace with resource group");
                rgService.registerNameSpace(policy.resource_group_name, ns);
            }
        } catch (PulsarAdminException e) {
            log.error()
                    .attr("operation", delete ? "unregister" : "register")
                    .attr("namespace", ns)
                    .attr("resourceGroup", policy.resource_group_name)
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
                    ResourceGroup rg = rgService
                            .getNamespaceResourceGroup(nsName);
                    if (rg != null) {
                        try {
                            rgService.unRegisterNameSpace(rg.resourceGroupName, nsName);
                        } catch (PulsarAdminException e) {
                            log.error().exception(e).log("Failed to unregister namespace");
                        }
                    }
                    break;
                }
            default:
                break;
            }
        }
    }
}