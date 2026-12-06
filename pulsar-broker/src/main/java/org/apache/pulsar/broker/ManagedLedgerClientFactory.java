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
package org.apache.pulsar.broker;

import com.github.benmanes.caffeine.cache.AsyncCache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.google.common.annotations.VisibleForTesting;
import io.netty.channel.EventLoopGroup;
import io.opentelemetry.api.OpenTelemetry;
import java.io.IOException;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;
import lombok.CustomLog;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.client.EnsemblePlacementPolicy;
import org.apache.bookkeeper.conf.ClientConfiguration;
import org.apache.bookkeeper.mledger.ManagedLedgerFactory;
import org.apache.bookkeeper.mledger.ManagedLedgerFactoryConfig;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerFactoryImpl;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerFactoryImpl.BookkeeperFactoryForCustomEnsemblePlacementPolicy;
import org.apache.bookkeeper.stats.NullStatsProvider;
import org.apache.bookkeeper.stats.StatsLogger;
import org.apache.bookkeeper.stats.StatsProvider;
import org.apache.commons.configuration2.Configuration;
import org.apache.pulsar.broker.stats.prometheus.metrics.PrometheusMetricsProvider;
import org.apache.pulsar.broker.storage.BookkeeperManagedLedgerStorageClass;
import org.apache.pulsar.broker.storage.ManagedLedgerStorage;
import org.apache.pulsar.broker.storage.ManagedLedgerStorageClass;
import org.apache.pulsar.common.policies.data.EnsemblePlacementPolicyConfig;
import org.apache.pulsar.common.stats.CacheMetricsCollector;
import org.apache.pulsar.common.util.DirectMemoryUtils;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;

@CustomLog
public class ManagedLedgerClientFactory implements ManagedLedgerStorage {
    private static final String DEFAULT_STORAGE_CLASS_NAME = "bookkeeper";
    private static final String CLIENT_CACHE_NAME = "managed-ledger-bk-ensemble-client-cache";
    private BookkeeperManagedLedgerStorageClass defaultStorageClass;
    @VisibleForTesting
    protected ManagedLedgerFactory managedLedgerFactory;
    private BookKeeper defaultBkClient;
    private final AsyncCache<EnsemblePlacementPolicyConfig, BookKeeper>
            bkEnsemblePolicyToBkClientMap = Caffeine.newBuilder().recordStats().buildAsync();
    private StatsProvider statsProvider = new NullStatsProvider();

    public ManagedLedgerClientFactory() {
        CacheMetricsCollector.CAFFEINE.addCache(CLIENT_CACHE_NAME, bkEnsemblePolicyToBkClientMap);
    }

    @Override
    public void initialize(ServiceConfiguration conf, MetadataStoreExtended metadataStore,
                           BookKeeperClientFactory bookkeeperProvider,
                           EventLoopGroup eventLoopGroup,
                           OpenTelemetry openTelemetry) throws Exception {
        ManagedLedgerFactoryConfig managedLedgerFactoryConfig = new ManagedLedgerFactoryConfig();
        managedLedgerFactoryConfig.setMaxCacheSize(conf.getManagedLedgerCacheSizeMB() * 1024L * 1024L);
        managedLedgerFactoryConfig.setCacheEvictionWatermark(conf.getManagedLedgerCacheEvictionWatermark());
        managedLedgerFactoryConfig.setNumManagedLedgerSchedulerThreads(conf.getManagedLedgerNumSchedulerThreads());
        managedLedgerFactoryConfig.setCacheEvictionIntervalMs(conf.getManagedLedgerCacheEvictionIntervalMs());
        managedLedgerFactoryConfig.setCacheEvictionTimeThresholdMillis(
                conf.getManagedLedgerCacheEvictionTimeThresholdMillis());
        managedLedgerFactoryConfig.setCacheEvictionExtendTTLOfRecentlyAccessed(
                conf.isManagedLedgerCacheEvictionExtendTTLOfRecentlyAccessed());
        managedLedgerFactoryConfig.setCacheEvictionExtendTTLOfEntriesWithRemainingExpectedReadsMaxTimes(
                conf.getManagedLedgerCacheEvictionExtendTTLOfEntriesWithRemainingExpectedReadsMaxTimes());
        managedLedgerFactoryConfig.setCopyEntriesInCache(conf.isManagedLedgerCacheCopyEntries());
        Long managedLedgerMaxReadsInFlightSizeInMB = conf.getManagedLedgerMaxReadsInFlightSizeInMB();
        // A single dispatcher read can retain up to dispatcherMaxReadSizeBytes bytes. The in-flight reads
        // limit must be at least this size, otherwise the limiter can block the completion of a single read.
        long dispatcherMaxReadSizeBytes = conf.getDispatcherMaxReadSizeBytes();
        final long managedLedgerMaxReadsInFlightSizeBytes;
        if (managedLedgerMaxReadsInFlightSizeInMB == null) {
            // When unset, default to 15% of the available JVM direct memory, but never below the maximum
            // size of a single read (dispatcherMaxReadSizeBytes) so that the limiter can never block the
            // completion of one read.
            long fractionOfDirectMemory = (long) (0.15d * DirectMemoryUtils.jvmMaxDirectMemory());
            managedLedgerMaxReadsInFlightSizeBytes = Math.max(fractionOfDirectMemory, dispatcherMaxReadSizeBytes);
        } else {
            // An explicit 0 disables the feature; an explicit value > 0 is used as-is.
            managedLedgerMaxReadsInFlightSizeBytes = managedLedgerMaxReadsInFlightSizeInMB * 1024L * 1024L;
            // Warn when the feature is enabled but manually configured below the size of a single read, since
            // the limiter would then be unable to admit one read. Disabled (0) is ignored.
            if (managedLedgerMaxReadsInFlightSizeBytes > 0 && dispatcherMaxReadSizeBytes > 0
                    && managedLedgerMaxReadsInFlightSizeBytes < dispatcherMaxReadSizeBytes) {
                log.warn()
                        .attr("managedLedgerMaxReadsInFlightSizeInMB", managedLedgerMaxReadsInFlightSizeInMB)
                        .attr("dispatcherMaxReadSizeBytes", dispatcherMaxReadSizeBytes)
                        .attr("minManagedLedgerMaxReadsInFlightSizeInMB",
                                (dispatcherMaxReadSizeBytes + (1024L * 1024L) - 1) / (1024L * 1024L))
                        .log("Invalid configuration:"
                                + " managedLedgerMaxReadsInFlightSizeInMB in bytes should be greater than or"
                                + " equal to dispatcherMaxReadSizeBytes, otherwise the in-flight reads limiter"
                                + " can block the completion of a single read.");
            }
        }
        managedLedgerFactoryConfig.setManagedLedgerMaxReadsInFlightSize(managedLedgerMaxReadsInFlightSizeBytes);
        managedLedgerFactoryConfig.setManagedLedgerMaxReadsInFlightPermitsAcquireTimeoutMillis(
                conf.getManagedLedgerMaxReadsInFlightPermitsAcquireTimeoutMillis());
        managedLedgerFactoryConfig.setManagedLedgerMaxReadsInFlightPermitsAcquireQueueSize(
                conf.getManagedLedgerMaxReadsInFlightPermitsAcquireQueueSize());
        managedLedgerFactoryConfig.setManagedLedgerOffloadFlowPermitsPerSecond(
                conf.getManagedLedgerOffloadFlowPermitsPerSecond());
        managedLedgerFactoryConfig.setPrometheusStatsLatencyRolloverSeconds(
                conf.getManagedLedgerPrometheusStatsLatencyRolloverSeconds());
        managedLedgerFactoryConfig.setTraceTaskExecution(conf.isManagedLedgerTraceTaskExecution());
        managedLedgerFactoryConfig.setCursorPositionFlushSeconds(conf.getManagedLedgerCursorPositionFlushSeconds());
        managedLedgerFactoryConfig.setManagedLedgerInfoCompressionType(conf.getManagedLedgerInfoCompressionType());
        managedLedgerFactoryConfig.setManagedLedgerInfoCompressionThresholdInBytes(
                conf.getManagedLedgerInfoCompressionThresholdInBytes());
        managedLedgerFactoryConfig.setStatsPeriodSeconds(conf.getManagedLedgerStatsPeriodSeconds());
        managedLedgerFactoryConfig.setManagedCursorInfoCompressionType(conf.getManagedCursorInfoCompressionType());
        managedLedgerFactoryConfig.setManagedCursorInfoCompressionThresholdInBytes(
                conf.getManagedCursorInfoCompressionThresholdInBytes());

        Configuration configuration = new ClientConfiguration();
        if (conf.isBookkeeperClientExposeStatsToPrometheus()) {
            configuration.addProperty(PrometheusMetricsProvider.PROMETHEUS_STATS_LATENCY_ROLLOVER_SECONDS,
                    conf.getManagedLedgerPrometheusStatsLatencyRolloverSeconds());
            configuration.addProperty(PrometheusMetricsProvider.CLUSTER_NAME, conf.getClusterName());
            statsProvider = new PrometheusMetricsProvider();
        }

        CompletableFuture<BookKeeper> defaultClientBuild = null;
        try {
            statsProvider.start(configuration);
            StatsLogger statsLogger = statsProvider.getStatsLogger("pulsar_managedLedger_client");
            defaultClientBuild = bookkeeperProvider.create(
                    conf, metadataStore, eventLoopGroup, Optional.empty(), null, statsLogger);
            defaultBkClient = defaultClientBuild.get();

            BookkeeperFactoryForCustomEnsemblePlacementPolicy bkFactory = policyConfig -> {
                if (policyConfig == null || policyConfig.getPolicyClass() == null) {
                    return CompletableFuture.completedFuture(defaultBkClient);
                }

                var clients = bkEnsemblePolicyToBkClientMap.asMap();
                var failed = clients.get(policyConfig);
                if (failed != null && failed.isCompletedExceptionally()) {
                    // A borrower can observe the failure before Caffeine evicts the cached future.
                    clients.remove(policyConfig, failed);
                }

                @SuppressWarnings("unchecked")
                Optional<Class<? extends EnsemblePlacementPolicy>> policyClass =
                        (Optional) Optional.of(policyConfig.getPolicyClass());
                // A borrower cannot cancel the shared build and release its resolver subscription.
                return bkEnsemblePolicyToBkClientMap.get(policyConfig,
                        (config, executor) -> bookkeeperProvider.create(conf, metadataStore, eventLoopGroup,
                                policyClass, policyConfig.getProperties(), statsLogger)).copy();
            };

            managedLedgerFactory =
                    createManagedLedgerFactory(metadataStore, openTelemetry, bkFactory, managedLedgerFactoryConfig,
                            statsLogger);
        } catch (Exception e) {
            if (e instanceof InterruptedException && defaultBkClient == null && defaultClientBuild != null) {
                defaultClientBuild.thenAcceptAsync(ManagedLedgerClientFactory::closeClientQuietly);
            }
            try {
                close();
            } catch (IOException closeError) {
                e.addSuppressed(closeError);
            }
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            throw e;
        }

        defaultStorageClass = new BookkeeperManagedLedgerStorageClass() {
            @Override
            public String getName() {
                return DEFAULT_STORAGE_CLASS_NAME;
            }

            @Override
            public ManagedLedgerFactory getManagedLedgerFactory() {
                return managedLedgerFactory;
            }

            @Override
            public StatsProvider getStatsProvider() {
                return statsProvider;
            }

            @Override
            public BookKeeper getBookKeeperClient() {
                return defaultBkClient;
            }
        };
    }

    protected ManagedLedgerFactoryImpl createManagedLedgerFactory(MetadataStoreExtended metadataStore,
                                                                  OpenTelemetry openTelemetry,
                                                                  BookkeeperFactoryForCustomEnsemblePlacementPolicy
                                                                          bkFactory,
                                                                  ManagedLedgerFactoryConfig managedLedgerFactoryConfig,
                                                                  StatsLogger statsLogger) throws Exception {
        return new ManagedLedgerFactoryImpl(metadataStore, bkFactory, managedLedgerFactoryConfig, statsLogger,
                openTelemetry);
    }

    @Override
    public Collection<ManagedLedgerStorageClass> getStorageClasses() {
        return List.of(getDefaultStorageClass());
    }

    @Override
    public Optional<ManagedLedgerStorageClass> getManagedLedgerStorageClass(String name) {
        if (name == null || DEFAULT_STORAGE_CLASS_NAME.equals(name)) {
            return Optional.of(getDefaultStorageClass());
        } else {
            return Optional.empty();
        }
    }

    @Override
    public ManagedLedgerStorageClass getDefaultStorageClass() {
        return defaultStorageClass;
    }

    @VisibleForTesting
    public Map<EnsemblePlacementPolicyConfig, BookKeeper> getBkEnsemblePolicyToBookKeeperMap() {
        return bkEnsemblePolicyToBkClientMap.synchronous().asMap();
    }

    @Override
    public void close() throws IOException {
        try (AutoCloseable closePolicyClients = this::closePolicyClients;
             AutoCloseable closeDefaultClient = this::closeDefaultClient;
             AutoCloseable stopStats = statsProvider::stop) {
            if (managedLedgerFactory != null) {
                managedLedgerFactory.shutdown();
                log.info("Closed managed ledger factory");
            }
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            log.warn().exception(e).log("Failed to close ManagedLedgerClientFactory");
            throw new IOException(e);
        } finally {
            CacheMetricsCollector.removeCache(CLIENT_CACHE_NAME, bkEnsemblePolicyToBkClientMap);
        }
    }

    private void closeDefaultClient() throws BKException, InterruptedException {
        if (defaultBkClient != null) {
            closeClient(defaultBkClient);
        }
    }

    private void closePolicyClients() {
        var clients = bkEnsemblePolicyToBkClientMap.asMap();
        clients.forEach((policy, client) -> {
            if (clients.remove(policy, client)) {
                if (client.isDone()) {
                    client.thenAccept(ManagedLedgerClientFactory::closeClientQuietly);
                } else {
                    // Keep ownership of the result until a pending build can release its resolver subscription.
                    client.thenAcceptAsync(ManagedLedgerClientFactory::closeClientQuietly);
                }
            }
        });
    }

    private static void closeClientQuietly(BookKeeper client) {
        try {
            closeClient(client);
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            log.warn().exception(e).log("Failed to close a BookKeeper client");
        }
    }

    private static void closeClient(BookKeeper client) throws BKException, InterruptedException {
        try {
            client.close();
        } catch (RejectedExecutionException e) {
            // Closing BookKeeper can complete metadata callbacks after the Managed Ledger scheduler has stopped.
            log.warn().attr("client", e).log("Encountered exceptions on closing bookkeeper client");
        } finally {
            BookKeeperClientFactoryImpl.releaseClientResources(client);
        }
    }
}
