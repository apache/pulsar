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
import io.prometheus.metrics.core.datapoints.Timer;
import io.prometheus.metrics.core.metrics.Counter;
import io.prometheus.metrics.core.metrics.Summary;
import io.prometheus.metrics.model.snapshots.SummarySnapshot;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Function;
import lombok.CustomLog;
import lombok.Getter;
import lombok.val;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.resourcegroup.ResourceGroup.BytesAndMessagesCount;
import org.apache.pulsar.broker.resourcegroup.ResourceGroup.ResourceGroupMonitoringClass;
import org.apache.pulsar.broker.resourcegroup.ResourceGroup.ResourceGroupRefTypes;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.TopicStats;
import org.apache.pulsar.common.policies.data.stats.TopicStatsImpl;

/**
 * The <code>ResourceGroupService</code> contains APIs to manipulate resource groups. It is assumed that there is a
 * single instance of the ResourceGroupService on each broker.
 * The control plane operations are somewhat stringent, and throw exceptions if (for instance) the op refers to a
 * resource group which does not exist.
 * The data plane operations (e.g., increment stats) throw exceptions as a last resort; if (e.g.) increment stats
 * refers to a non-existent resource group, the stats are quietly not incremented.
 *
 * @see PulsarService
 */
@CustomLog
public class ResourceGroupService implements AutoCloseable{
    /**
     * Default constructor.
     */
    public ResourceGroupService(PulsarService pulsar) {
        this.pulsar = pulsar;
        this.timeUnitScale = TimeUnit.SECONDS;
        this.quotaCalculator = new ResourceQuotaCalculatorImpl();
        this.resourceUsageTransportManagerMgr = pulsar.getResourceUsageTransportManager();
        this.rgConfigListener = new ResourceGroupConfigListener(this, pulsar);
        this.initialize();
    }

    // For testing only.
    public ResourceGroupService(PulsarService pulsar, TimeUnit timescale,
                                ResourceUsageTopicTransportManager transportMgr,
                                ResourceQuotaCalculator quotaCalc) {
        this.pulsar = pulsar;
        this.timeUnitScale = timescale;
        this.resourceUsageTransportManagerMgr = transportMgr;
        this.quotaCalculator = quotaCalc;
        this.rgConfigListener = new ResourceGroupConfigListener(this, pulsar);
        this.initialize();
    }

    protected enum ResourceGroupOpStatus {
        OK,
        Exists,
        DoesNotExist,
        NotSupported
    }

    // Types of RG-usage stats that UTs may ask for
    protected enum ResourceGroupUsageStatsType {
        Cumulative,   // Cumulative usage, since the RG was instantiated
        LocalSinceLastReported,  // Incremental usage since last report to the transport-manager
        ReportFromTransportMgr   // Last reported stats for this broker, as provided by transport-manager
    }

    /**
     * Create RG.
     *
     * @throws if RG with that name already exists.
     */
    public void resourceGroupCreate(String rgName, org.apache.pulsar.common.policies.data.ResourceGroup rgConfig)
      throws PulsarAdminException {
        groupLifecycleLock.writeLock().lock();
        try {
            this.checkRGCreateParams(rgName, rgConfig);
            ResourceGroup rg = new ResourceGroup(this, rgName, rgConfig);
            resourceGroupsMap.put(rgName, rg);
        } finally {
            groupLifecycleLock.writeLock().unlock();
        }
    }

    /**
     * Create RG, with non-default functions for resource-usage transport-manager.
     *
     * @throws if RG with that name already exists (even if the resource usage handlers are different).
     */
    public void resourceGroupCreate(String rgName,
                                    org.apache.pulsar.common.policies.data.ResourceGroup rgConfig,
                                    ResourceUsagePublisher rgPublisher,
                                    ResourceUsageConsumer rgConsumer) throws PulsarAdminException {
        groupLifecycleLock.writeLock().lock();
        try {
            this.checkRGCreateParams(rgName, rgConfig);
            ResourceGroup rg = new ResourceGroup(this, rgName, rgConfig, rgPublisher, rgConsumer);
            resourceGroupsMap.put(rgName, rg);
        } finally {
            groupLifecycleLock.writeLock().unlock();
        }
    }

    /**
     * Get a copy of the RG with the given name.
     */
    public ResourceGroup resourceGroupGet(String resourceGroupName) {
        ResourceGroup retrievedRG = this.getResourceGroupInternal(resourceGroupName);
        if (retrievedRG == null) {
            return null;
        }

        // Return a copy.
        return new ResourceGroup(retrievedRG);
    }

    /**
     * Update RG.
     *
     * @throws if RG with that name does not exist.
     */
    public void resourceGroupUpdate(String rgName, org.apache.pulsar.common.policies.data.ResourceGroup rgConfig)
      throws PulsarAdminException {
        if (rgConfig == null) {
            throw new IllegalArgumentException("ResourceGroupUpdate: Invalid null ResourceGroup config");
        }

        ResourceGroup rg = this.getResourceGroupInternal(rgName);
        if (rg == null) {
            throw new PulsarAdminException("Resource group does not exist: " + rgName);
        }
        if (!rg.updateResourceGroup(rgConfig)) {
            // The group is being deleted concurrently.
            throw new PulsarAdminException("Resource group does not exist: " + rgName);
        }
        rgUpdates.labelValues(rgName).inc();
    }

    public Set<String> resourceGroupGetAll() {
        return resourceGroupsMap.keySet();
    }

    /**
     * Delete RG.
     *
     * @throws if RG with that name does not exist, or if the RG exists but is still in use.
     */
    public void resourceGroupDelete(String name) throws PulsarAdminException {
        groupLifecycleLock.writeLock().lock();
        try {
            ResourceGroup rg = this.getResourceGroupInternal(name);
            if (rg == null) {
                throw new PulsarAdminException("Resource group does not exist: " + name);
            }

            long tenantRefCount = rg.getResourceGroupNumOfTenantRefs();
            long nsRefCount = rg.getResourceGroupNumOfNSRefs();
            if ((tenantRefCount + nsRefCount) > 0) {
                String errMesg = "Resource group " + name + " still has " + tenantRefCount + " tenant refs";
                errMesg += " and " + nsRefCount + " namespace refs on it";
                throw new PulsarAdminException(errMesg);
            }

            rg.markDeleted();
            rg.resourceGroupPublishLimiter = null;
            resourceGroupsMap.remove(name);
            rg.removeRemoteUsageMetrics();
            removeMetricSeries(name);
        } finally {
            groupLifecycleLock.writeLock().unlock();
        }
    }

    /**
     * Removes the series of the deleted resource group from the static counters. A child created by
     * {@code labelValues(...)} stays registered (and exported) until it is removed explicitly, so otherwise the
     * series of a deleted group would be exported with their last value for the lifetime of the JVM.
     */
    private static void removeMetricSeries(String rgName) {
        final Function<List<String>, Boolean> belongsToGroup = labelValues -> rgName.equals(labelValues.get(0));
        rgCalculatedQuotaBytes.removeIf(belongsToGroup);
        rgCalculatedQuotaMessages.removeIf(belongsToGroup);
        rgLocalUsageBytes.removeIf(belongsToGroup);
        rgLocalUsageMessages.removeIf(belongsToGroup);
        rgUpdates.removeIf(belongsToGroup);
        rgTenantRegisters.removeIf(belongsToGroup);
        rgTenantUnRegisters.removeIf(belongsToGroup);
        rgNamespaceRegisters.removeIf(belongsToGroup);
        rgNamespaceUnRegisters.removeIf(belongsToGroup);
        ResourceGroup.removeLocalUsageReportMetrics(rgName);
    }

    /**
     * Get the current number of RGs. For testing.
     */
    protected long getNumResourceGroups() {
        return resourceGroupsMap.mappingCount();
    }

    /**
     * Registers a tenant as a user of a resource group.
     *
     * @param resourceGroupName
     * @param tenantName
     * @throws if the RG does not exist, or if the NS already references the RG.
     */
    public void registerTenant(String resourceGroupName, String tenantName) throws PulsarAdminException {
        groupLifecycleLock.readLock().lock();
        try {
            ResourceGroup rg = checkResourceGroupExists(resourceGroupName);

            // Check that the tenant-name doesn't already have a RG association.
            // [If it does, that should be unregistered before putting a different association.]
            ResourceGroup oldRG = this.tenantToRGsMap.get(tenantName);
            if (oldRG != null) {
                String errMesg = "Tenant " + tenantName + " already references a resource group: " + oldRG.getID();
                throw new PulsarAdminException(errMesg);
            }

            ResourceGroupOpStatus status = rg.registerUsage(tenantName, ResourceGroupRefTypes.Tenants, true,
                                                            this.resourceUsageTransportManagerMgr);
            if (status == ResourceGroupOpStatus.Exists) {
                String errMesg = "Tenant " + tenantName + " already references the resource group " + resourceGroupName;
                errMesg += "; this is unexpected";
                throw new PulsarAdminException(errMesg);
            }

            synchronized (schedulersLock) {
                // Associate this tenant name with the RG.
                this.tenantToRGsMap.put(tenantName, rg);
                rgTenantRegisters.labelValues(resourceGroupName).inc();

                // Ensure schedulers are started if this is the first registration.
                maybeStartSchedulers();
            }
        } finally {
            groupLifecycleLock.readLock().unlock();
        }
    }

    /**
     * UnRegisters a tenant from a resource group.
     *
     * @param resourceGroupName
     * @param tenantName
     * @throws if the RG does not exist, or if the tenant does not references the RG yet.
     */
    public void unRegisterTenant(String resourceGroupName, String tenantName) throws PulsarAdminException {
        groupLifecycleLock.readLock().lock();
        try {
            ResourceGroup rg = checkResourceGroupExists(resourceGroupName);

            ResourceGroupOpStatus status = rg.registerUsage(tenantName, ResourceGroupRefTypes.Tenants, false,
                                                            this.resourceUsageTransportManagerMgr);
            if (status == ResourceGroupOpStatus.DoesNotExist) {
                String errMesg = "Tenant " + tenantName + " does not yet reference resource group " + resourceGroupName;
                throw new PulsarAdminException(errMesg);
            }

            synchronized (schedulersLock) {
                // Dissociate this tenant name from the RG.
                this.tenantToRGsMap.remove(tenantName, rg);
                rgTenantUnRegisters.labelValues(resourceGroupName).inc();

                // If this was the last registration (tenant or namespace), stop schedulers.
                maybeStopSchedulersIfIdle();
            }
        } finally {
            groupLifecycleLock.readLock().unlock();
        }
    }

    /**
     * Registers a namespace as a user of a resource group.
     *
     * @param resourceGroupName
     * @param fqNamespaceName (i.e., in "tenant/Namespace" format)
     * @throws if the RG does not exist, or if the NS already references the RG.
     */
    public void registerNameSpace(String resourceGroupName, NamespaceName fqNamespaceName) throws PulsarAdminException {
        groupLifecycleLock.readLock().lock();
        try {
            ResourceGroup rg = checkResourceGroupExists(resourceGroupName);

            // Check that the NS-name doesn't already have a RG association.
            // [If it does, that should be unregistered before putting a different association.]
            ResourceGroup oldRG = this.namespaceToRGsMap.get(fqNamespaceName);
            if (oldRG != null) {
                String errMesg = "Namespace " + fqNamespaceName + " already references a resource group: "
                        + oldRG.getID();
                throw new PulsarAdminException(errMesg);
            }

            ResourceGroupOpStatus status = rg.registerUsage(fqNamespaceName.toString(),
                    ResourceGroupRefTypes.Namespaces, true, this.resourceUsageTransportManagerMgr);
            if (status == ResourceGroupOpStatus.Exists) {
                String errMesg = String.format("Namespace %s already references the target resource group %s",
                        fqNamespaceName, resourceGroupName);
                throw new PulsarAdminException(errMesg);
            }

            synchronized (schedulersLock) {
                // Associate this NS-name with the RG.
                this.namespaceToRGsMap.put(fqNamespaceName, rg);
                rgNamespaceRegisters.labelValues(resourceGroupName).inc();

                // Ensure schedulers are started if this is the first registration.
                maybeStartSchedulers();
            }
        } finally {
            groupLifecycleLock.readLock().unlock();
        }
    }

    /**
     * UnRegisters a namespace from a resource group.
     *
     * @param resourceGroupName
     * @param fqNamespaceName i.e., in "tenant/Namespace" format)
     * @throws if the RG does not exist, or if the NS does not references the RG yet.
     */
    public void unRegisterNameSpace(String resourceGroupName, NamespaceName fqNamespaceName)
            throws PulsarAdminException {
        groupLifecycleLock.readLock().lock();
        try {
            ResourceGroup rg = checkResourceGroupExists(resourceGroupName);

            ResourceGroupOpStatus status = rg.registerUsage(fqNamespaceName.toString(),
                    ResourceGroupRefTypes.Namespaces, false, this.resourceUsageTransportManagerMgr);
            if (status == ResourceGroupOpStatus.DoesNotExist) {
                String errMesg = String.format("Namespace %s does not yet reference resource group %s",
                        fqNamespaceName, resourceGroupName);
                throw new PulsarAdminException(errMesg);
            }

            synchronized (schedulersLock) {
                // Dissociate this NS-name from the RG.
                this.namespaceToRGsMap.remove(fqNamespaceName, rg);
                rgNamespaceUnRegisters.labelValues(resourceGroupName).inc();

                // If this was the last registration (tenant or namespace), stop schedulers.
                maybeStopSchedulersIfIdle();
            }
        } finally {
            groupLifecycleLock.readLock().unlock();
        }
    }

    /**
     * Return the resource group associated with a namespace.
     *
     * @param namespaceName
     * @throws if the RG does not exist, or if the NS already references the RG.
     */
    public ResourceGroup getNamespaceResourceGroup(NamespaceName namespaceName) {
        return this.namespaceToRGsMap.get(namespaceName);
    }

    @Override
    public void close() throws Exception {
        rgConfigListener.close();
        synchronized (schedulersLock) {
            if (aggregateLocalUsagePeriodicTask != null) {
                aggregateLocalUsagePeriodicTask.cancel(true);
                aggregateLocalUsagePeriodicTask = null;
            }
            if (calculateQuotaPeriodicTask != null) {
                calculateQuotaPeriodicTask.cancel(true);
                calculateQuotaPeriodicTask = null;
            }

            // Ensure the flag is consistent with the stopped state.
            schedulersRunning.set(false);
        }

        resourceGroupsMap.clear();
        tenantToRGsMap.clear();
        namespaceToRGsMap.clear();
        topicProduceStats.clear();
        topicConsumeStats.clear();
    }

    /**
     * Increments usage stats for the resource groups associated with the given namespace and tenant.
     * Expected to be called when a message is produced or consumed on a topic, or when we calculate
     * usage periodically in the background by going through broker-service stats. [Not yet decided
     * which model we will follow.] Broker-service stats will be cumulative, while calls from the
     * topic produce/consume code will be per-produce/consume.
     *
     * If the tenant and NS are associated with different RGs, the statistics on both RGs are updated.
     * If the tenant and NS are associated with the same RG, the stats on the RG are updated only once
     * (to avoid a direct double-counting).
     * ToDo: will this distinction result in "expected semantics", or shock from users?
     * For now, the only caller is internal to this class.
     *
     * @param tenantName
     * @param nsName
     * @param monClass
     * @param incStats
     * @returns true if the stats were updated; false if nothing was updated.
     */
    protected boolean incrementUsage(String tenantName, String nsName,
                                  ResourceGroupMonitoringClass monClass,
                                  BytesAndMessagesCount incStats) throws PulsarAdminException {
        final ResourceGroup nsRG = this.namespaceToRGsMap.get(NamespaceName.get(tenantName, nsName));
        final ResourceGroup tenantRG = this.tenantToRGsMap.get(tenantName);
        if (tenantRG == null && nsRG == null) {
            return false;
        }

        // Expect stats to increase monotonically.
        if (incStats.bytes < 0 || incStats.messages < 0) {
            String errMesg = String.format("incrementUsage on tenant=%s, NS=%s: bytes (%s) or mesgs (%s) is negative",
                    tenantName, nsName, incStats.bytes, incStats.messages);
            throw new PulsarAdminException(errMesg);
        }

        if (nsRG == tenantRG) {
            // Update only once in this case.
            // Note that we will update both tenant and namespace RGs in other cases.
            nsRG.incrementLocalUsageStats(monClass, incStats);
            rgLocalUsageMessages.labelValues(nsRG.resourceGroupName, monClass.name()).inc(incStats.messages);
            rgLocalUsageBytes.labelValues(nsRG.resourceGroupName, monClass.name()).inc(incStats.bytes);
            return true;
        }

        if (tenantRG != null) {
            tenantRG.incrementLocalUsageStats(monClass, incStats);
            rgLocalUsageMessages.labelValues(tenantRG.resourceGroupName, monClass.name()).inc(incStats.messages);
            rgLocalUsageBytes.labelValues(tenantRG.resourceGroupName, monClass.name()).inc(incStats.bytes);
        }
        if (nsRG != null) {
            nsRG.incrementLocalUsageStats(monClass, incStats);
            rgLocalUsageMessages.labelValues(nsRG.resourceGroupName, monClass.name()).inc(incStats.messages);
            rgLocalUsageBytes.labelValues(nsRG.resourceGroupName, monClass.name()).inc(incStats.bytes);
        }

        return true;
    }

    // Visibility for testing.
    protected BytesAndMessagesCount getRGUsage(String rgName, ResourceGroupMonitoringClass monClass,
                                               ResourceGroupUsageStatsType statsType) throws PulsarAdminException {
        final ResourceGroup rg = this.getResourceGroupInternal(rgName);
        if (rg != null) {
            switch (statsType) {
                default:
                    String errStr = "Unsupported statsType: " + statsType;
                    throw new PulsarAdminException(errStr);
                case Cumulative:
                    return rg.getLocalUsageStatsCumulative(monClass);
                case LocalSinceLastReported:
                    return rg.getLocalUsageStats(monClass);
                case ReportFromTransportMgr:
                    return rg.getLocalUsageStatsFromBrokerReports(monClass);
            }
        }

        BytesAndMessagesCount retCount = new BytesAndMessagesCount();
        retCount.bytes = -1;
        retCount.messages = -1;
        return retCount;
    }

    /**
     * Get the RG with the given name. For internal operations only.
     */
    @VisibleForTesting
    ResourceGroup getResourceGroupInternal(String resourceGroupName) {
        if (resourceGroupName == null) {
            throw new IllegalArgumentException("Invalid null resource group name: " + resourceGroupName);
        }

        return resourceGroupsMap.get(resourceGroupName);
    }

    private ResourceGroup checkResourceGroupExists(String rgName) throws PulsarAdminException {
        ResourceGroup rg = this.getResourceGroupInternal(rgName);
        if (rg == null) {
            throw new PulsarAdminException("Resource group does not exist: " + rgName);
        }
        return rg;
    }

    // Find the difference between the last time stats were updated for this topic, and the current
    // time. If the difference is positive, update the stats.
    private void updateStatsWithDiff(String topicName, String tenantString, String nsString,
                                     long accByteCount, long accMesgCount, ResourceGroupMonitoringClass monClass) {
        ConcurrentHashMap<String, BytesAndMessagesCount> hm;
        switch (monClass) {
            default:
                log.error().attr("monClass", monClass).log("updateStatsWithDiff: Unknown monitoring class; ignoring");
                return;

            case Publish:
                hm = this.topicProduceStats;
                break;

            case Dispatch:
                hm = this.topicConsumeStats;
                break;
        }

        BytesAndMessagesCount bmDiff = new BytesAndMessagesCount();
        BytesAndMessagesCount bmOldCount;
        BytesAndMessagesCount bmNewCount = new BytesAndMessagesCount();

        bmNewCount.bytes = accByteCount;
        bmNewCount.messages = accMesgCount;

        bmOldCount = hm.get(topicName);
        if (bmOldCount == null) {
            bmDiff.bytes = bmNewCount.bytes;
            bmDiff.messages = bmNewCount.messages;
        } else {
            bmDiff.bytes = bmNewCount.bytes - bmOldCount.bytes;
            bmDiff.messages = bmNewCount.messages - bmOldCount.messages;
        }

        if (bmDiff.bytes <= 0 || bmDiff.messages <= 0) {
            return;
        }

        try {
            boolean statsUpdated = this.incrementUsage(tenantString, nsString, monClass, bmDiff);
                log.debug()
                        .attr("topic", topicName)
                        .attr("monClass", monClass)
                        .attr("statsUpdated", statsUpdated)
                        .attr("tenant", tenantString)
                        .attr("namespace", nsString)
                        .attr("bytes", bmDiff.bytes)
                        .attr("messages", bmDiff.messages)
                        .log("updateStatsWithDiff");
                        hm.put(topicName, bmNewCount);
        } catch (Throwable t) {
            log.error()
                    .exceptionMessage(t)
                    .attr("monClass", monClass)
                    .log("updateStatsWithDiff: got exception while aggregating");
        }
    }

    // Visibility for testing.
    protected BytesAndMessagesCount getPublishRateLimiters (String rgName) throws PulsarAdminException {
        ResourceGroup rg = this.getResourceGroupInternal(rgName);
        if (rg == null) {
            throw new PulsarAdminException("Resource group does not exist: " + rgName);
        }

        final BytesAndMessagesCount values = rg.getRgPublishRateLimiterValues();
        if (values == null) {
            // The group is being deleted concurrently.
            throw new PulsarAdminException("Resource group does not exist: " + rgName);
        }
        return values;
    }

    // Visibility for testing.
    protected static long getRgQuotaByteCount (String rgName, String monClassName) {
        return rgCalculatedQuotaBytes.labelValues(rgName, monClassName).getLongValue();
    }

    // Visibility for testing.
    protected static long getRgQuotaMessageCount (String rgName, String monClassName) {
        return rgCalculatedQuotaMessages.labelValues(rgName, monClassName).getLongValue();
    }

    // Visibility for testing.
    protected static long getRgLocalUsageByteCount (String rgName, String monClassName) {
        return rgLocalUsageBytes.labelValues(rgName, monClassName).getLongValue();
    }

    // Visibility for testing.
    protected static long getRgLocalUsageMessageCount (String rgName, String monClassName) {
        return rgLocalUsageMessages.labelValues(rgName, monClassName).getLongValue();
    }

    // Visibility for testing.
    protected static long getRgUpdatesCount (String rgName) {
        return rgUpdates.labelValues(rgName).getLongValue();
    }

    // Visibility for testing.
    protected static long getRgTenantRegistersCount (String rgName) {
        return rgTenantRegisters.labelValues(rgName).getLongValue();
    }

    // Visibility for testing.
    protected static long getRgTenantUnRegistersCount (String rgName) {
        return rgTenantUnRegisters.labelValues(rgName).getLongValue();
    }

    // Visibility for testing.
    protected static long getRgNamespaceRegistersCount (String rgName) {
        return rgNamespaceRegisters.labelValues(rgName).getLongValue();
    }

    // Visibility for testing.
    protected static long getRgNamespaceUnRegistersCount (String rgName) {
        return rgNamespaceUnRegisters.labelValues(rgName).getLongValue();
    }

    // Visibility for testing.
    protected static SummarySnapshot.SummaryDataPointSnapshot getRgUsageAggregationLatency() {
        return rgUsageAggregationLatency.collect().getDataPoints().get(0);
    }

    // Visibility for testing.
    protected static SummarySnapshot.SummaryDataPointSnapshot getRgQuotaCalculationTime() {
        return rgQuotaCalculationLatency.collect().getDataPoints().get(0);
    }

    // Periodically aggregate the usage from all topics known to the BrokerService.
    // Visibility for unit testing.
    protected void aggregateResourceGroupLocalUsages() {
        if (!shouldRunPeriodicTasks()) {
            return;
        }
        final Timer aggrUsageTimer = rgUsageAggregationLatency.startTimer();
        BrokerService bs = this.pulsar.getBrokerService();
        Map<String, TopicStatsImpl> topicStatsMap = bs.getTopicStats(BrokerService.SCALAR_STATS_OPTIONS);

        for (Map.Entry<String, TopicStatsImpl> entry : topicStatsMap.entrySet()) {
            final String topicName = entry.getKey();
            final TopicStats topicStats = entry.getValue();
            final TopicName topic = TopicName.get(topicName);
            final String tenantString = topic.getTenant();
            final String nsString = topic.getNamespacePortion();
            final NamespaceName fqNamespace = topic.getNamespaceObject();

            // Can't use containsKey here, as that checks for exact equality
            // (we need a check for string-comparison).
            val tenantRG = this.tenantToRGsMap.get(tenantString);
            val namespaceRG = this.namespaceToRGsMap.get(fqNamespace);
            if (tenantRG == null && namespaceRG == null) {
                // This topic's NS/tenant are not registered to any RG.
                continue;
            }

            this.updateStatsWithDiff(topicName, tenantString, nsString,
                    topicStats.getBytesInCounter(), topicStats.getMsgInCounter(),
                    ResourceGroupMonitoringClass.Publish);
            this.updateStatsWithDiff(topicName, tenantString, nsString,
                    topicStats.getBytesOutCounter(), topicStats.getMsgOutCounter(),
                    ResourceGroupMonitoringClass.Dispatch);
        }
        double diffTimeSeconds = aggrUsageTimer.observeDuration();
            log.debug().attr("took", diffTimeSeconds * 1000).log("aggregateResourceGroupLocalUsages took milliseconds");
                // Check any re-scheduling requirements for next time.
        // Use the same period as getResourceUsagePublishIntervalInSecs;
        // cancel and re-schedule this task if the period of execution has changed.
        synchronized (schedulersLock) {
            long newPeriodInSeconds = getPublishPeriodInSeconds(aggregateLocalUsagePeriodInSeconds);
            if (schedulersRunning.get() && newPeriodInSeconds != this.aggregateLocalUsagePeriodInSeconds) {
                if (this.aggregateLocalUsagePeriodicTask == null) {
                    log.error()
                            .attr("from", this.aggregateLocalUsagePeriodInSeconds)
                            .attr("to", newPeriodInSeconds)
                            .attr("timeUnitScale", timeUnitScale)
                            .log("aggregateResourceGroupLocalUsages: Unable to find running task to cancel when publish"
                                    + " period changed");
                } else {
                    boolean cancelStatus = this.aggregateLocalUsagePeriodicTask.cancel(true);
                    log.info()
                            .attr("cancelStatus", cancelStatus)
                            .attr("from", this.aggregateLocalUsagePeriodInSeconds)
                            .attr("to", newPeriodInSeconds)
                            .attr("timeUnitScale", timeUnitScale)
                            .log("aggregateResourceGroupLocalUsages: Got status in cancel of periodic when publish"
                                    + " period changed");
                }
                this.aggregateLocalUsagePeriodicTask = pulsar.getExecutor().scheduleAtFixedRate(
                        catchingAndLoggingThrowables(this::aggregateResourceGroupLocalUsages),
                        newPeriodInSeconds,
                        newPeriodInSeconds,
                        timeUnitScale);
                this.aggregateLocalUsagePeriodInSeconds = newPeriodInSeconds;
            }
        }
    }

    // How long a remote broker may stay silent before the usage it last reported is dropped. A running broker can
    // legitimately skip up to MaxUsageReportSuppressRounds reports, when its usage barely changes.
    private long getRemoteBrokerUsageExpiryMillis() {
        return TimeUnit.SECONDS.toMillis(getPublishPeriodInSeconds(resourceUsagePublishPeriodInSeconds))
                * (MaxUsageReportSuppressRounds + 1 + RemoteBrokerUsageExpiryExtraRounds);
    }

    // Periodically calculate the updated quota for all RGs in the background,
    // from the reports received from other brokers.
    // [Visibility for unit testing.]
    protected void calculateQuotaForAllResourceGroups() {
        if (!shouldRunPeriodicTasks()) {
            return;
        }
        // Calculate the quota for the next window for this RG, based on the observed usage.
        final Timer quotaCalcTimer = rgQuotaCalculationLatency.startTimer();
        BytesAndMessagesCount updatedQuota = new BytesAndMessagesCount();
        final long remoteBrokerUsageExpiryMillis = getRemoteBrokerUsageExpiryMillis();
        this.resourceGroupsMap.forEach((rgName, resourceGroup) -> {
            BytesAndMessagesCount globalUsageStats;
            BytesAndMessagesCount localUsageStats;
            BytesAndMessagesCount confCounts;
            for (ResourceGroupMonitoringClass monClass : ResourceGroupMonitoringClass.values()) {
                try {
                    resourceGroup.removeStaleRemoteBrokerUsage(monClass, remoteBrokerUsageExpiryMillis);
                    globalUsageStats = resourceGroup.getGlobalUsageStats(monClass);
                    localUsageStats = resourceGroup.getLocalUsageStatsFromBrokerReports(monClass);
                    confCounts = resourceGroup.getConfLimits(monClass);

                    long[] globUsageBytesArray = new long[] { globalUsageStats.bytes };
                    updatedQuota.bytes = this.quotaCalculator.computeLocalQuota(
                            confCounts.bytes,
                            localUsageStats.bytes,
                            globUsageBytesArray);

                    long[] globUsageMessagesArray = new long[] {globalUsageStats.messages };
                    updatedQuota.messages = this.quotaCalculator.computeLocalQuota(
                            confCounts.messages,
                            localUsageStats.messages,
                            globUsageMessagesArray);

                    BytesAndMessagesCount oldBMCount = resourceGroup.updateLocalQuota(monClass, updatedQuota);
                    // Guard against unconfigured quota settings, for which computeLocalQuota will return negative.
                    if (updatedQuota.messages >= 0) {
                        rgCalculatedQuotaMessages.labelValues(rgName, monClass.name()).inc(updatedQuota.messages);
                    }
                    if (updatedQuota.bytes >= 0) {
                        rgCalculatedQuotaBytes.labelValues(rgName, monClass.name()).inc(updatedQuota.bytes);
                    }
                    if (oldBMCount != null) {
                        long messagesIncrement = updatedQuota.messages - oldBMCount.messages;
                        long bytesIncrement = updatedQuota.bytes - oldBMCount.bytes;
                            log.debug()
                                    .attr("resourceGroup", rgName)
                                    .attr("monClass", monClass)
                                    .attr("updatedLocalBytes", updatedQuota.bytes)
                                    .attr("updatedLocalMessages", updatedQuota.messages)
                                    .attr("oldBytes", oldBMCount.bytes)
                                    .attr("oldMessages", oldBMCount.messages)
                                    .attr("bytesIncrement", bytesIncrement)
                                    .attr("messagesIncrement", messagesIncrement)
                                    .log("calculateQuota for RG");
                                            } else {
                            log.debug()
                                    .attr("resourceGroup", rgName)
                                    .attr("monClass", monClass)
                                    .log("calculateQuota: got back null from updateLocalQuota");
                                            }
                } catch (Throwable t) {
                    log.error()
                            .exceptionMessage(t)
                            .attr("class", monClass)
                            .attr("resourceGroup", rgName)
                            .log("Got exception while calculating new quota for monitoring-class of RG");
                }
            }
        });
        double diffTimeSeconds = quotaCalcTimer.observeDuration();
            log.debug()
                    .attr("took", diffTimeSeconds * 1000)
                    .log("calculateQuotaForAllResourceGroups took milliseconds");
                // Check any re-scheduling requirements for next time.
        // Use the same period as getResourceUsagePublishIntervalInSecs;
        // cancel and re-schedule this task if the period of execution has changed.
        synchronized (schedulersLock) {
            long newPeriodInSeconds = getPublishPeriodInSeconds(resourceUsagePublishPeriodInSeconds);
            if (schedulersRunning.get() && newPeriodInSeconds != this.resourceUsagePublishPeriodInSeconds) {
                if (this.calculateQuotaPeriodicTask == null) {
                    log.error()
                            .attr("from", this.resourceUsagePublishPeriodInSeconds)
                            .attr("to", newPeriodInSeconds)
                            .attr("timeUnitScale", timeUnitScale)
                            .log("calculateQuotaForAllResourceGroups: Unable to find running task to cancel when "
                                    + "publish period changed");
                } else {
                    boolean cancelStatus = this.calculateQuotaPeriodicTask.cancel(true);
                    log.info()
                            .attr("cancelStatus", cancelStatus)
                            .attr("from", this.resourceUsagePublishPeriodInSeconds)
                            .attr("to", newPeriodInSeconds)
                            .attr("timeUnitScale", timeUnitScale)
                            .log("calculateQuotaForAllResourceGroups: Got status in cancel of periodic when publish"
                                    + " period changed");
                }
                this.calculateQuotaPeriodicTask = pulsar.getExecutor().scheduleAtFixedRate(
                            catchingAndLoggingThrowables(this::calculateQuotaForAllResourceGroups),
                            newPeriodInSeconds,
                            newPeriodInSeconds,
                            timeUnitScale);
                this.resourceUsagePublishPeriodInSeconds = newPeriodInSeconds;
                maxIntervalForSuppressingReportsMSecs =
                        TimeUnit.SECONDS.toMillis(this.resourceUsagePublishPeriodInSeconds)
                                * MaxUsageReportSuppressRounds;
            }
        }
    }

    // Returns true if at least one tenant or namespace is registered to resource group.
    private boolean hasActiveResourceGroups() {
        return !tenantToRGsMap.isEmpty() || !namespaceToRGsMap.isEmpty();
    }

    /**
     * Whether the periodic ResourceGroupService tasks (aggregation & quota calculation) should run.
     * True only when:
     *  1. the scheduler flag is set,
     *  2. at least one Resource Group exists locally, and
     *  3. at least one tenant or namespace is registered to Resource Group.
     */
    private boolean shouldRunPeriodicTasks() {
        return schedulersRunning.get()
                && !resourceGroupsMap.isEmpty()
                && hasActiveResourceGroups();
    }

    private long getPublishPeriodInSeconds(long currentPeriod) {
        // Dynamic overrides stored before validation was added can still be non-positive.
        long period = pulsar.getConfiguration().getResourceUsageTransportPublishIntervalInSecs();
        return period > 0 ? period : currentPeriod;
    }

    // Start periodic aggregation/quota schedulers if we actually need them.
    private void maybeStartSchedulers() {
        if (!hasActiveResourceGroups()) {
            return;
        }
        if (schedulersRunning.compareAndSet(false, true)) {
            final long periodInSecs = getPublishPeriodInSeconds(resourceUsagePublishPeriodInSeconds);
            this.aggregateLocalUsagePeriodInSeconds = this.resourceUsagePublishPeriodInSeconds = periodInSecs;
            this.aggregateLocalUsagePeriodicTask = pulsar.getExecutor().scheduleAtFixedRate(
                    catchingAndLoggingThrowables(this::aggregateResourceGroupLocalUsages),
                    periodInSecs, periodInSecs, timeUnitScale);
            this.calculateQuotaPeriodicTask = pulsar.getExecutor().scheduleAtFixedRate(
                    catchingAndLoggingThrowables(this::calculateQuotaForAllResourceGroups),
                    periodInSecs, periodInSecs, timeUnitScale);
            maxIntervalForSuppressingReportsMSecs =
                    TimeUnit.SECONDS.toMillis(this.resourceUsagePublishPeriodInSeconds) * MaxUsageReportSuppressRounds;
            log.info()
                    .attr("period", periodInSecs)
                    .attr("timeUnitScale", timeUnitScale)
                    .log("Started ResourceGroupService periodic tasks with period");
        }
    }
    // Stop schedulers when no tenant or namespace registrations remain.
    private void maybeStopSchedulersIfIdle() {
        if (hasActiveResourceGroups()) {
            return;
        }
        if (schedulersRunning.compareAndSet(true, false)) {
            if (aggregateLocalUsagePeriodicTask != null) {
                aggregateLocalUsagePeriodicTask.cancel(true);
                aggregateLocalUsagePeriodicTask = null;
            }
            if (calculateQuotaPeriodicTask != null) {
                calculateQuotaPeriodicTask.cancel(true);
                calculateQuotaPeriodicTask = null;
            }
            log.info("Stopped ResourceGroupService periodic tasks because no registrations remain");
        }
    }

    private void initialize() {
        // Store the configured interval. Do not start periodic tasks unconditionally here.
        // Schedulers are started by maybeStartSchedulers() when the first tenant/namespace is registered.
        synchronized (schedulersLock) {
            final long periodInSecs = getPublishPeriodInSeconds(resourceUsagePublishPeriodInSeconds);
            this.aggregateLocalUsagePeriodInSeconds = this.resourceUsagePublishPeriodInSeconds = periodInSecs;
            // If any tenant/namespace registrations already exist, maybeStartSchedulers() starts the schedulers.
            maybeStartSchedulers();
        }
    }

    private void checkRGCreateParams(String rgName, org.apache.pulsar.common.policies.data.ResourceGroup rgConfig)
      throws PulsarAdminException {
        if (rgConfig == null) {
            throw new IllegalArgumentException("ResourceGroupCreate: Invalid null ResourceGroup config");
        }

        if (rgName.isEmpty()) {
            throw new IllegalArgumentException("ResourceGroupCreate: can't create resource group with an empty name");
        }

        ResourceGroup rg = getResourceGroupInternal(rgName);
        if (rg != null) {
            throw new PulsarAdminException("Resource group already exists:" + rgName);
        }
    }
    @Getter
    private final PulsarService pulsar;

    protected final ResourceQuotaCalculator quotaCalculator;
    private ResourceUsageTransportManager resourceUsageTransportManagerMgr;

    // rgConfigListener is used only through its side effects in the ctors, to set up RG/NS loading in config-listeners.
    private final ResourceGroupConfigListener rgConfigListener;

    // Keep a group in the map for the whole registration or unregistration, including transport changes.
    // Create and delete take the write lock. Reference changes share the read lock and take schedulersLock last.
    private final ReentrantReadWriteLock groupLifecycleLock = new ReentrantReadWriteLock();

    // Given a RG-name, get the resource-group
    private ConcurrentHashMap<String, ResourceGroup> resourceGroupsMap = new ConcurrentHashMap<>();

    // Given a tenant-name, record its associated resource-group
    private ConcurrentHashMap<String, ResourceGroup> tenantToRGsMap = new ConcurrentHashMap<>();

    // Given a qualified NS-name (i.e., in "tenant/namespace" format), record its associated resource-group
    private ConcurrentHashMap<NamespaceName, ResourceGroup> namespaceToRGsMap = new ConcurrentHashMap<>();

    // Maps to maintain the usage per topic, in produce/consume directions.
    private ConcurrentHashMap<String, BytesAndMessagesCount> topicProduceStats = new ConcurrentHashMap<>();
    private ConcurrentHashMap<String, BytesAndMessagesCount> topicConsumeStats = new ConcurrentHashMap<>();

    // The task that periodically re-calculates the quota budget for local usage.
    private ScheduledFuture<?> aggregateLocalUsagePeriodicTask;
    private long aggregateLocalUsagePeriodInSeconds;

    // The task that periodically re-calculates the quota budget for local usage.
    private ScheduledFuture<?> calculateQuotaPeriodicTask;
    private long resourceUsagePublishPeriodInSeconds =
            ServiceConfiguration.DEFAULT_RESOURCE_USAGE_PUBLISH_INTERVAL_SECS;

    // Allow a pluggable scale on time units; for testing periodic functionality.
    private TimeUnit timeUnitScale;

    private final java.util.concurrent.atomic.AtomicBoolean schedulersRunning =
            new java.util.concurrent.atomic.AtomicBoolean(false);

    // Guards registration changes and the start, stop, and rescheduling of the periodic tasks.
    private final Object schedulersLock = new Object();

    // The maximum number of successive rounds that we can suppress reporting local usage, because there was no
    // substantial change from the prior round. This is to ensure the reporting does not become too chatty.
    // Set this value to one more than the cadence of sending reports; e.g., if you want to send every 3rd report,
    // set the value to 4.
    // Setting this to 0 will make us report in every round.
    // Don't set to negative values; behavior will be "undefined".
    protected static final int MaxUsageReportSuppressRounds = 5;

    // Convenient shorthand, for MaxUsageReportSuppressRounds converted to a time interval in milliseconds.
    protected static long maxIntervalForSuppressingReportsMSecs;

    // The number of publish rounds, on top of the longest silence of a running broker (MaxUsageReportSuppressRounds + 1
    // rounds), after which the usage reported by a remote broker is considered stale: it allows for the delay between
    // a broker publishing its usage and another broker receiving it.
    protected static final int RemoteBrokerUsageExpiryExtraRounds = 2;

    // The percentage difference that is considered "within limits" to suppress usage reporting.
    // Setting this to 0 will also make us report in every round.
    // Don't set it to negative values; behavior will be "undefined".
    protected static final float UsageReportSuppressionTolerancePercentage = 5;

    // Labels for the various counters used here.
    private static final String[] resourceGroupLabel = {"ResourceGroup"};
    private static final String[] resourceGroupMonitoringclassLabels = {"ResourceGroup", "MonitoringClass"};

    // Nothing exports exemplars, so the metrics skip the sampling that 1.x metrics do by default.
    private static final Counter rgCalculatedQuotaBytes = Counter.builder()
            .name("pulsar_resource_group_calculated_bytes_quota")
            .help("Bytes quota calculated for resource group")
            .labelNames(resourceGroupMonitoringclassLabels)
            .withoutExemplars()
            .register();
    private static final Counter rgCalculatedQuotaMessages = Counter.builder()
            .name("pulsar_resource_group_calculated_messages_quota")
            .help("Messages quota calculated for resource group")
            .labelNames(resourceGroupMonitoringclassLabels)
            .withoutExemplars()
            .register();

    private static final Counter rgLocalUsageBytes = Counter.builder()
            .name("pulsar_resource_group_bytes_used")
            .help("Bytes locally used within this resource group during the last aggregation interval")
            .labelNames(resourceGroupMonitoringclassLabels)
            .withoutExemplars()
            .register();
    private static final Counter rgLocalUsageMessages = Counter.builder()
            .name("pulsar_resource_group_messages_used")
            .help("Messages locally used within this resource group during the last aggregation interval")
            .labelNames(resourceGroupMonitoringclassLabels)
            .withoutExemplars()
            .register();

    private static final Counter rgUpdates = Counter.builder()
            .name("pulsar_resource_group_updates")
            .help("Number of update operations on the given resource group")
            .labelNames(resourceGroupLabel)
            .withoutExemplars()
            .register();

    private static final Counter rgTenantRegisters = Counter.builder()
            .name("pulsar_resource_group_tenant_registers")
            .help("Number of registrations of tenants")
            .labelNames(resourceGroupLabel)
            .withoutExemplars()
            .register();
    private static final Counter rgTenantUnRegisters = Counter.builder()
            .name("pulsar_resource_group_tenant_unregisters")
            .help("Number of un-registrations of tenants")
            .labelNames(resourceGroupLabel)
            .withoutExemplars()
            .register();

    private static final Counter rgNamespaceRegisters = Counter.builder()
            .name("pulsar_resource_group_namespace_registers")
            .help("Number of registrations of namespaces")
            .labelNames(resourceGroupLabel)
            .withoutExemplars()
            .register();
    private static final Counter rgNamespaceUnRegisters = Counter.builder()
            .name("pulsar_resource_group_namespace_unregisters")
            .help("Number of un-registrations of namespaces")
            .labelNames(resourceGroupLabel)
            .withoutExemplars()
            .register();

    /** simpleclient's default sliding window for summary quantiles; the 1.x default is 5 minutes. */
    private static final long QUANTILE_WINDOW_SECONDS = TimeUnit.MINUTES.toSeconds(10);

    private static final Summary rgUsageAggregationLatency = Summary.builder()
            .quantile(0.5, 0.05)
            .quantile(0.9, 0.01)
            .maxAgeSeconds(QUANTILE_WINDOW_SECONDS)
            .name("pulsar_resource_group_aggregate_usage_secs")
            .help("Time required to aggregate usage of all resource groups, in seconds.")
            .withoutExemplars()
            .register();

    private static final Summary rgQuotaCalculationLatency = Summary.builder()
            .quantile(0.5, 0.05)
            .quantile(0.9, 0.01)
            .maxAgeSeconds(QUANTILE_WINDOW_SECONDS)
            .name("pulsar_resource_group_calculate_quota_secs")
            .help("Time required to calculate quota of all resource groups, in seconds.")
            .withoutExemplars()
            .register();

    @VisibleForTesting
    ConcurrentHashMap getTopicConsumeStats() {
        return this.topicConsumeStats;
    }

    @VisibleForTesting
    ConcurrentHashMap getTopicProduceStats() {
        return this.topicProduceStats;
    }

    @VisibleForTesting
    ScheduledFuture<?> getAggregateLocalUsagePeriodicTask() {
        return this.aggregateLocalUsagePeriodicTask;
    }

    @VisibleForTesting
    ScheduledFuture<?> getCalculateQuotaPeriodicTask() {
        return this.calculateQuotaPeriodicTask;
    }

    @VisibleForTesting
    boolean isSchedulersRunning() {
        return schedulersRunning.get();
    }
}
