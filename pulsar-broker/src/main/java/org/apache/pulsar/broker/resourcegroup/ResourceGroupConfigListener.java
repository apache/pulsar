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
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Sets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import lombok.CustomLog;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.resources.ResourceGroupResources;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.common.policies.data.ResourceGroup;
import org.apache.pulsar.common.util.Backoff;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.api.Notification;
import org.apache.pulsar.metadata.api.NotificationType;

/**
 * Resource Group Config Listener.
 *
 * <P>Meta data store listener of updates to resource group config.
 * <P>Listens to resource group configuration changes and updates internal datastructures.
 *
 * @see <a href="https://github.com/apache/pulsar/wiki/PIP-82%3A-Tenant-and-namespace-level-rate-limiting">Global-quotas</a>
 *
 */
@CustomLog
public class ResourceGroupConfigListener implements Consumer<Notification>, AutoCloseable {
    private final ResourceGroupService rgService;
    private final PulsarService pulsarService;
    private final ResourceGroupResources rgResources;
    private final Runnable cancelListener;
    private final FutureUtil.Sequencer<Void> loadSequencer = FutureUtil.Sequencer.create();
    private final Backoff retryBackoff = Backoff.builder().initialDelay(Duration.ofMillis(500)).build();
    // Guarded by this
    private ScheduledFuture<?> loadRetry;
    // Guarded by this
    private ResourceGroupNamespaceConfigListener rgNamespaceConfigListener;
    // Guarded by this, together with deleteResourceGroup and the retry after the last unregister.
    private final Set<String> pendingDeletes = new HashSet<>();
    // Guarded by this
    private boolean closed;

    public ResourceGroupConfigListener(ResourceGroupService rgService, PulsarService pulsarService) {
        this.rgService = rgService;
        this.pulsarService = pulsarService;
        this.rgResources = pulsarService.getPulsarResources().getResourcegroupResources();
        cancelListener = this.rgResources.getStore().registerCancellableListener(this);
        execute(this::loadAllResourceGroupsWithRetryAsync);
    }

    private void loadAllResourceGroupsWithRetryAsync() {
        // A successful load must not clear a failure from a newer notification.
        loadSequencer.sequential(() -> {
            synchronized (this) {
                if (closed) {
                    return CompletableFuture.completedFuture(null);
                }
            }
            return FutureUtil.supplySafely(this::loadAllResourceGroupsAsync)
                    .thenRun(this::onResourceGroupsLoaded)
                    .exceptionally(e -> {
                        scheduleLoadRetry(e);
                        return null;
                    });
        });
    }

    private void onResourceGroupsLoaded() {
        ResourceGroupNamespaceConfigListener listener;
        synchronized (this) {
            if (closed) {
                return;
            }
            listener = rgNamespaceConfigListener;
            if (listener == null) {
                rgNamespaceConfigListener = new ResourceGroupNamespaceConfigListener(rgService, pulsarService, this);
            }
            if (loadRetry == null) {
                return;
            }
            loadRetry.cancel(false);
            loadRetry = null;
            retryBackoff.reset();
        }
        // A new listener already loads all namespaces. An existing one may have missed registrations.
        if (listener != null) {
            listener.reloadAllNamespaceResourceGroups();
        }
    }

    private synchronized void scheduleLoadRetry(Throwable error) {
        if (closed) {
            return;
        }
        if (loadRetry != null) {
            loadRetry.cancel(false);
        }
        long delay = retryBackoff.next().toMillis();
        log.error().attr("afterMs", delay).exception(error).log("Failed to load resource groups, retrying later");
        schedule(this::loadAllResourceGroupsWithRetryAsync, delay);
    }

    private CompletableFuture<Void> loadAllResourceGroupsAsync() {
        return rgResources.listResourceGroupsAsync().thenCompose(rgList -> {
            final Set<String> existingSet = rgService.resourceGroupGetAll();
            HashSet<String> newSet = new HashSet<>();

            newSet.addAll(rgList);

            synchronized (this) {
                // The name may have reappeared while the broker was still applying namespace changes.
                pendingDeletes.removeAll(newSet);
                for (String rgName : Sets.difference(existingSet, newSet)) {
                    deleteResourceGroup(rgName);
                }
            }

            final Sets.SetView<String> addList = Sets.difference(newSet, existingSet);
            List<CompletableFuture<Void>> futures = new ArrayList<>();
            for (String rgName : addList) {
                futures.add(pulsarService.getPulsarResources()
                        .getResourcegroupResources()
                        .getResourceGroupAsync(rgName)
                        .thenAccept(optionalRg -> {
                            if (optionalRg.isPresent()) {
                                ResourceGroup rg = optionalRg.get();
                                createResourceGroup(rgName, rg);
                            }
                        })
                );
            }

            return FutureUtil.waitForAll(futures);
        });
    }

    public synchronized void deleteResourceGroup(String rgName) {
        if (closed) {
            return;
        }
        try {
            if (rgService.resourceGroupGet(rgName) != null) {
                log.info().attr("resourceGroup", rgName).log("Deleting resource group");
                rgService.resourceGroupDelete(rgName);
            }
            pendingDeletes.remove(rgName);
        } catch (PulsarAdminException e) {
            // Namespace policy changes and the group list are processed independently.
            if (pendingDeletes.add(rgName)) {
                log.warn().attr("resourceGroup", rgName).exceptionMessage(e)
                        .log("Deferring resource group deletion until its last reference is removed");
            }
        }
    }

    synchronized void retryPendingDelete(String rgName) {
        if (pendingDeletes.contains(rgName)) {
            deleteResourceGroup(rgName);
        }
    }

    public synchronized void createResourceGroup(String rgName, ResourceGroup rg) {
        if (!closed && rgService.resourceGroupGet(rgName) == null) {
            log.info().attr("resourceGroup", rgName).attr("value", rg).log("Creating resource group");
            try {
                rgService.resourceGroupCreate(rgName, rg);
            } catch (PulsarAdminException ex1) {
                log.error().attr("resourceGroup", rgName).exception(ex1).log("Got an exception while creating RG");
            }
        }
    }

    private void updateResourceGroup(String rgName) {
        rgResources.getResourceGroupAsync(rgName).whenComplete((optionalRg, ex) -> {
            if (ex != null) {
                log.error().attr("resourceGroup", rgName).exception(ex).log("Exception when getting resource group");
                return;
            }
            ResourceGroup rg = optionalRg.get();
            try {
                log.info().attr("resourceGroup", rgName).attr("value", rg).log("Updating resource group");
                rgService.resourceGroupUpdate(rgName, rg);
            } catch (PulsarAdminException ex1) {
                log.error().attr("resourceGroup", rgName).exception(ex1)
                        .log("Got an exception while creating resource group");
            }
        });
    }

    @Override
    public void accept(Notification notification) {
        String notifyPath = notification.getPath();

        if (!ResourceGroupResources.isResourceGroupPath(notifyPath)) {
            return;
        }
        log.info()
                .attr("path", notifyPath)
                .attr("type", notification.getType())
                .log("Metadata store notification: Path , Type");

        Optional<String> rgName = ResourceGroupResources.resourceGroupNameFromPath(notifyPath);
        if ((notification.getType() == NotificationType.ChildrenChanged)
            || (notification.getType() == NotificationType.Created)) {
            loadAllResourceGroupsWithRetryAsync();
        } else if (rgName.isPresent()) {
            switch (notification.getType()) {
            case Modified:
                updateResourceGroup(rgName.get());
                break;
            default:
                break;
            }
        }
    }

    protected void execute(Runnable runnable) {
        pulsarService.getExecutor().execute(catchingAndLoggingThrowables(runnable));
    }

    protected synchronized void schedule(Runnable runnable, long delayMs) {
        loadRetry = pulsarService.getExecutor().schedule(
                catchingAndLoggingThrowables(runnable), delayMs, TimeUnit.MILLISECONDS);
    }

    @VisibleForTesting
    synchronized ResourceGroupNamespaceConfigListener getRgNamespaceConfigListener() {
        return rgNamespaceConfigListener;
    }

    /**
     * Stop following the changes of the resource groups and of the namespaces in the metadata store.
     */
    @Override
    public synchronized void close() {
        closed = true;
        if (loadRetry != null) {
            loadRetry.cancel(false);
            loadRetry = null;
        }
        pendingDeletes.clear();
        cancelListener.run();
        if (rgNamespaceConfigListener != null) {
            rgNamespaceConfigListener.close();
        }
    }
}