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
package org.apache.pulsar.functions.worker;

import static java.nio.file.StandardCopyOption.REPLACE_EXISTING;
import static org.apache.commons.lang3.StringUtils.isNotBlank;
import static org.apache.pulsar.metadata.impl.MetadataStoreFactoryImpl.removeIdentifierFromMetadataURL;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;
import java.nio.file.Files;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.function.Supplier;
import lombok.CustomLog;
import org.apache.commons.lang3.StringUtils;
import org.apache.distributedlog.AppendOnlyStreamWriter;
import org.apache.distributedlog.DistributedLogConfiguration;
import org.apache.distributedlog.api.DistributedLogManager;
import org.apache.distributedlog.api.namespace.Namespace;
import org.apache.distributedlog.exceptions.ZKException;
import org.apache.distributedlog.impl.metadata.BKDLConfig;
import org.apache.distributedlog.metadata.DLMetadata;
import org.apache.pulsar.broker.tls.TlsFactorySupport;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminBuilder;
import org.apache.pulsar.client.admin.internal.PulsarAdminBuilderImpl;
import org.apache.pulsar.client.api.ClientBuilder;
import org.apache.pulsar.client.api.CompressionType;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerAccessMode;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Reader;
import org.apache.pulsar.client.api.ReaderBuilder;
import org.apache.pulsar.client.api.SizeUnit;
import org.apache.pulsar.client.impl.ClientBuilderImpl;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.impl.tls.ClientTlsFactorySupport;
import org.apache.pulsar.client.internal.PropertiesUtils;
import org.apache.pulsar.common.conf.InternalConfigurationData;
import org.apache.pulsar.common.functions.WorkerInfo;
import org.apache.pulsar.common.policies.data.FunctionInstanceStatsDataImpl;
import org.apache.pulsar.common.policies.data.FunctionInstanceStatsImpl;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.functions.proto.MetricsData;
import org.apache.pulsar.functions.runtime.Runtime;
import org.apache.pulsar.functions.runtime.RuntimeSpawner;
import org.apache.pulsar.functions.utils.FunctionCommon;
import org.apache.pulsar.functions.worker.dlog.DLInputStream;
import org.apache.pulsar.functions.worker.dlog.DLOutputStream;
import org.apache.zookeeper.KeeperException.Code;

@CustomLog
public final class WorkerUtils {

    private WorkerUtils() {
    }

    public static void uploadFileToBookkeeper(String packagePath, File sourceFile, Namespace dlogNamespace)
            throws IOException {
        try (FileInputStream uploadedInputStream = new FileInputStream(sourceFile)) {
            uploadToBookKeeper(dlogNamespace, uploadedInputStream, packagePath);
        }
    }

    private static void checkBookKeeperStorage(Namespace dlogNamespace) throws IOException {
        if (dlogNamespace == null) {
            throw new IOException("This functions worker can't store packages in BookKeeper, because that needs"
                    + " ZooKeeper. Set functionsWorkerEnablePackageManagement=true, and for the brokers"
                    + " enablePackagesManagement=true and a packagesManagementStorageProvider that doesn't use"
                    + " BookKeeper. Packages that are stored in BookKeeper have to be uploaded again");
        }
    }

    public static void uploadToBookKeeper(Namespace dlogNamespace,
                                          InputStream uploadedInputStream,
                                          String destPkgPath)
            throws IOException {

        checkBookKeeperStorage(dlogNamespace);
        // if the dest directory does not exist, create it.
        if (dlogNamespace.logExists(destPkgPath)) {
            // if the destination file exists, write a log message
            log.info().attr("path", destPkgPath)
                .log("Target function file already exists. Overwriting it now");
            dlogNamespace.deleteLog(destPkgPath);
        }
        // copy the topology package to target working directory
        log.info().attr("path", destPkgPath).log("Uploading function package");

        try (DistributedLogManager dlm = dlogNamespace.openLog(destPkgPath)) {
            try (AppendOnlyStreamWriter writer = dlm.getAppendOnlyStreamWriter()) {

                try (OutputStream out = new DLOutputStream(dlm, writer)) {
                    int read = 0;
                    byte[] bytes = new byte[1024];
                    while ((read = uploadedInputStream.read(bytes)) != -1) {
                        out.write(bytes, 0, read);
                    }
                    out.flush();
                }
            }
        }
    }

    public static void downloadFromBookkeeper(Namespace namespace,
                                              File outputFile,
                                              String packagePath) throws IOException {
        try (FileOutputStream outputStream = new FileOutputStream(outputFile)) {
            downloadFromBookkeeper(namespace, outputStream, packagePath);
        }
    }

    public static void downloadFromBookkeeper(Namespace namespace,
                                              OutputStream outputStream,
                                              String packagePath) throws IOException {
        checkBookKeeperStorage(namespace);
        log.info().attr("packagePath", packagePath).log("Downloading from BK");
        try (DistributedLogManager dlm = namespace.openLog(packagePath);
             InputStream in = new DLInputStream(dlm)) {
            int read = 0;
            byte[] bytes = new byte[1024];
            while ((read = in.read(bytes)) != -1) {
                outputStream.write(bytes, 0, read);
            }
            outputStream.flush();
        }
    }

    public static void deleteFromBookkeeper(Namespace namespace, String packagePath) throws IOException {
        checkBookKeeperStorage(namespace);
        log.info().attr("packagePath", packagePath).log("Deleting from BK");
        namespace.deleteLog(packagePath);
    }

    public static DistributedLogConfiguration getDlogConf(WorkerConfig workerConfig) {
        int numReplicas = workerConfig.getNumFunctionPackageReplicas();

        DistributedLogConfiguration conf = new DistributedLogConfiguration()
                .setWriteLockEnabled(false)
                .setOutputBufferSize(256 * 1024)                  // 256k
                .setPeriodicFlushFrequencyMilliSeconds(0)         // disable periodical flush
                .setImmediateFlushEnabled(false)                  // disable immediate flush
                .setLogSegmentRollingIntervalMinutes(0)           // disable time-based rolling
                .setMaxLogSegmentBytes(Long.MAX_VALUE)            // disable size-based rolling
                .setExplicitTruncationByApplication(true)         // no auto-truncation
                .setRetentionPeriodHours(Integer.MAX_VALUE)       // long retention
                .setEnsembleSize(numReplicas)                     // replica settings
                .setWriteQuorumSize(numReplicas)
                .setAckQuorumSize(numReplicas)
                .setUseDaemonThread(true);
        conf.setProperty("bkc.allowShadedLedgerManagerFactoryClass", true);
        conf.setProperty("bkc.shadedLedgerManagerFactoryClassPrefix", "dlshade.");
        if (isNotBlank(workerConfig.getBookkeeperClientAuthenticationPlugin())) {
            conf.setProperty("bkc.clientAuthProviderFactoryClass",
                    workerConfig.getBookkeeperClientAuthenticationPlugin());
            if (isNotBlank(workerConfig.getBookkeeperClientAuthenticationParametersName())) {
                conf.setProperty("bkc." + workerConfig.getBookkeeperClientAuthenticationParametersName(),
                        workerConfig.getBookkeeperClientAuthenticationParameters());
            }
        }
        // Map arbitrary bookkeeper client configuration into DLog Config. Note that this only configures the
        // bookie client.
        PropertiesUtils.filterAndMapProperties(workerConfig.getProperties(), "bookkeeper_", "bkc.")
                .forEach((key, value) -> {
                    log.info().attr("key", key).attr("value", value)
                            .log("Applying DLog BookKeeper client configuration setting");
                    conf.setProperty(key, value);
                });
        return conf;
    }

    public static URI newDlogNamespaceURI(String zookeeperServers) {
        return URI.create(String.format("distributedlog://%s/pulsar/functions", zookeeperServers));
    }

    static URI getInitializedDlogNamespaceUri(InternalConfigurationData internalConf) {
        String serviceUri = internalConf.getBookkeeperMetadataServiceUri();
        if (serviceUri != null && serviceUri.startsWith("metadata-store:")) {
            // The metadata-store driver uses the ZooKeeper path as its chroot and appends /ledgers itself.
            String storeUrl = StringUtils.substringBefore(serviceUri.substring("metadata-store:".length()), "?");
            return newDlogNamespaceURI(removeIdentifierFromMetadataURL(storeUrl).replace(';', ','));
        }
        return resolveDlogNamespace(internalConf).uri();
    }

    private record DlogNamespace(String ledgersStoreServers, String ledgersRootPath, URI uri) {
    }

    @SuppressWarnings("deprecation")
    private static DlogNamespace resolveDlogNamespace(InternalConfigurationData internalConf) {
        final String ledgersRootPath;
        final String ledgersStoreServers;
        final String chrootPath;

        // for BC purposes
        if (internalConf.getBookkeeperMetadataServiceUri() == null) {
            ledgersRootPath = internalConf.getLedgersRootPath();
            ledgersStoreServers = removeIdentifierFromMetadataURL(internalConf.getMetadataStoreUrl());
            chrootPath = "";
        } else {
            URI metadataServiceUri = URI.create(internalConf.getBookkeeperMetadataServiceUri());
            ledgersStoreServers = metadataServiceUri.getAuthority().replace(";", ",");
            final String fullPath = metadataServiceUri.getPath();
            if (StringUtils.isBlank(fullPath)) {
                chrootPath = "";
                ledgersRootPath = "/";
            } else {
                if (!fullPath.startsWith("/")) {
                    throw new IllegalStateException(
                            "Found invalid path: " + fullPath + " for metadataServiceUri: " + metadataServiceUri);
                }
                ledgersRootPath = fullPath;
                final int lastSlash = fullPath.lastIndexOf("/");
                if (lastSlash == 0) {
                    // /ledgers
                    chrootPath = "";
                } else {
                    // my-chroot/ledgers
                    chrootPath = fullPath.substring(0, lastSlash);
                }
            }
        }

        return new DlogNamespace(ledgersStoreServers, ledgersRootPath,
                newDlogNamespaceURI(ledgersStoreServers + chrootPath));
    }

    public static URI initializeDlogNamespace(InternalConfigurationData internalConf) throws IOException {
        DlogNamespace namespace = resolveDlogNamespace(internalConf);
        BKDLConfig dlConfig = new BKDLConfig(namespace.ledgersStoreServers(), namespace.ledgersRootPath());
        DLMetadata dlMetadata = DLMetadata.create(dlConfig);
        URI dlogUri = namespace.uri();

        log.info().attr("ledgersStoreServers", namespace.ledgersStoreServers())
                .attr("ledgersRootPath", namespace.ledgersRootPath())
                .attr("uri", dlogUri)
                .log("Initialize DistributedLog Namespace");
        try {
            dlMetadata.create(dlogUri);
        } catch (ZKException e) {
            if (e.getKeeperExceptionCode() == Code.NODEEXISTS) {
                return dlogUri;
            }
            throw e;
        }
        return dlogUri;
    }

    public static PulsarAdmin getPulsarAdminClient(String pulsarWebServiceUrl, String authPlugin, String authParams,
                                                   String tlsTrustCertsFilePath, Boolean allowTlsInsecureConnection,
                                                   Boolean enableTlsHostnameVerification,
                                                   WorkerConfig workerConfig) {
        log.info().attr("serviceUrl", pulsarWebServiceUrl)
                .attr("authPlugin", authPlugin)
                .attr("authParams", authParams)
                .attr("tlsTrustCerts", tlsTrustCertsFilePath)
                .attr("allowTlsInsecure", allowTlsInsecureConnection)
                .attr("enableTlsHostnameVerification",
                        enableTlsHostnameVerification)
                .log("Create Pulsar Admin");
        try {
            PulsarAdminBuilder adminBuilder = PulsarAdmin.builder().serviceHttpUrl(pulsarWebServiceUrl);
            if (workerConfig != null) {
                // Apply all arbitrary configuration. This must be called before setting any fields annotated as
                // @Secret on the ClientConfigurationData object because of the way they are serialized.
                // See https://github.com/apache/pulsar/issues/8509 for more information.
                adminBuilder.loadConf(
                        PropertiesUtils.filterAndMapProperties(workerConfig.getProperties(), "brokerClient_"));
            }
            if (isNotBlank(authPlugin) && isNotBlank(authParams)) {
                adminBuilder.authentication(authPlugin, authParams);
            }
            if (isNotBlank(tlsTrustCertsFilePath)) {
                adminBuilder.tlsTrustCertsFilePath(tlsTrustCertsFilePath);
            }
            if (allowTlsInsecureConnection != null) {
                adminBuilder.allowTlsInsecureConnection(allowTlsInsecureConnection);
            }
            if (enableTlsHostnameVerification != null) {
                adminBuilder.enableTlsHostnameVerification(enableTlsHostnameVerification);
            }

            applyBrokerClientProviders(adminBuilder, workerConfig);
            applyBrokerClientTlsFactoryToAdmin(adminBuilder, workerConfig);
            return adminBuilder.build();
        } catch (PulsarClientException e) {
            log.error().exception(e).log("Error creating pulsar admin client");
            throw new RuntimeException(e);
        }
    }

    public static PulsarClient getPulsarClient(String pulsarServiceUrl, String authPlugin, String authParams,
                                               Boolean useTls, String tlsTrustCertsFilePath,
                                               Boolean allowTlsInsecureConnection,
                                               Boolean enableTlsHostnameVerificationEnable) {
        return getPulsarClient(pulsarServiceUrl, authPlugin, authParams, useTls, tlsTrustCertsFilePath,
                allowTlsInsecureConnection, enableTlsHostnameVerificationEnable, null);
    }

    @SuppressWarnings("deprecation")
    public static PulsarClient getPulsarClient(String pulsarServiceUrl, String authPlugin, String authParams,
                                               Boolean useTls, String tlsTrustCertsFilePath,
                                               Boolean allowTlsInsecureConnection,
                                               Boolean enableTlsHostnameVerificationEnable,
                                               WorkerConfig workerConfig) {

        try {
            ClientBuilder clientBuilder = PulsarClient.builder()
                    .memoryLimit(0, SizeUnit.BYTES)
                    .serviceUrl(pulsarServiceUrl);

            if (workerConfig != null) {
                // Apply all arbitrary configuration. This must be called before setting any fields annotated as
                // @Secret on the ClientConfigurationData object because of the way they are serialized.
                // See https://github.com/apache/pulsar/issues/8509 for more information.
                clientBuilder.loadConf(
                        PropertiesUtils.filterAndMapProperties(workerConfig.getProperties(), "brokerClient_"));
            }
            if (isNotBlank(authPlugin)
                    && isNotBlank(authParams)) {
                clientBuilder.authentication(authPlugin, authParams);
            }
            if (useTls != null) {
                clientBuilder.enableTls(useTls);
            }
            if (allowTlsInsecureConnection != null) {
                clientBuilder.allowTlsInsecureConnection(allowTlsInsecureConnection);
            }
            if (isNotBlank(tlsTrustCertsFilePath)) {
                clientBuilder.tlsTrustCertsFilePath(tlsTrustCertsFilePath);
            }
            if (enableTlsHostnameVerificationEnable != null) {
                clientBuilder.enableTlsHostnameVerification(enableTlsHostnameVerificationEnable);
            }
            applyBrokerClientProviders(clientBuilder, workerConfig);
            applyBrokerClientTlsFactory(clientBuilder, workerConfig);
            return clientBuilder.build();
        } catch (PulsarClientException e) {
            log.error().exception(e).log("Error creating pulsar client");
            throw new RuntimeException(e);
        }
    }

    /**
     * PIP-478: route the functions worker's own outbound (worker-to-broker) Pulsar client onto the new TLS
     * SPI (purpose {@code BROKER_CLIENT}) when opted in via {@code brokerClientTlsFactoryClassName}. Mirrors
     * the broker's {@code PulsarService.maybeApplyBrokerClientTlsFactory}: the broker-client {@code tls*}
     * material is already on the client configuration, so this only attaches a per-client
     * {@link org.apache.pulsar.tls.PulsarTlsFactory} (default file-based, or the named custom factory) that
     * the transport reads for {@code CLIENT_DEFAULT}. Leaves the client on the built-in TLS path when the gate
     * is off, when the client is not TLS, or when it is already on the new path.
     */
    /**
     * PIP-478: pin the worker's own outbound (worker-to-broker) client onto the configured engine and JSSE
     * providers. Applied independently of {@code brokerClientTlsFactoryClassName} — the providers describe how
     * TLS is built, not which factory builds it — mirroring what the broker
     * ({@code PulsarService}/{@code BrokerService}) and the proxy ({@code ProxyConnection}) already do for
     * their outbound legs. The listener-side {@code tlsProvider}/{@code jsseProvider} govern the worker's own
     * web server and must not leak onto this leg.
     */
    private static void applyBrokerClientProviders(ClientBuilder clientBuilder, WorkerConfig workerConfig) {
        if (workerConfig == null || !(clientBuilder instanceof ClientBuilderImpl builderImpl)) {
            return;
        }
        applyBrokerClientProviders(builderImpl.getClientConfigurationData(), workerConfig);
    }

    /** The {@code PulsarAdmin} counterpart of {@link #applyBrokerClientProviders(ClientBuilder, WorkerConfig)}. */
    private static void applyBrokerClientProviders(PulsarAdminBuilder adminBuilder, WorkerConfig workerConfig) {
        if (workerConfig == null || !(adminBuilder instanceof PulsarAdminBuilderImpl builderImpl)) {
            return;
        }
        applyBrokerClientProviders(builderImpl.getConf(), workerConfig);
    }

    private static void applyBrokerClientProviders(ClientConfigurationData conf, WorkerConfig workerConfig) {
        if (isNotBlank(workerConfig.getBrokerClientSslProvider())) {
            conf.setSslProvider(workerConfig.getBrokerClientSslProvider());
        }
        if (isNotBlank(workerConfig.getBrokerClientJsseProvider())) {
            conf.setJsseProvider(workerConfig.getBrokerClientJsseProvider());
        }
        if (isNotBlank(workerConfig.getBrokerClientJcaProvider())) {
            conf.setJcaProvider(workerConfig.getBrokerClientJcaProvider());
        }
    }

    private static void applyBrokerClientTlsFactory(ClientBuilder clientBuilder, WorkerConfig workerConfig) {
        if (workerConfig == null || !isNotBlank(workerConfig.getBrokerClientTlsFactoryClassName())
                || !(clientBuilder instanceof ClientBuilderImpl builderImpl)) {
            return;
        }
        ClientConfigurationData conf = builderImpl.getClientConfigurationData();
        if (conf.getTlsFactory() != null || conf.getTlsPolicyMap() != null || !conf.isUseTls()) {
            return;
        }
        conf.setTlsFactory(ClientTlsFactorySupport.brokerClientTlsFactory(
                conf, workerConfig.getBrokerClientTlsFactoryClassName()));
        conf.setTlsFactoryParams(
                TlsFactorySupport.parseFactoryConfig(workerConfig.getBrokerClientTlsFactoryConfig()));
    }

    /**
     * PIP-478: route the functions worker's own outbound (worker-to-broker) {@code PulsarAdmin} onto the new
     * TLS SPI (purpose {@code BROKER_CLIENT}) when opted in via {@code brokerClientTlsFactoryClassName}.
     * Mirrors the broker's {@code PulsarService.applyBrokerClientTlsFactoryToAdmin}: admin traffic is HTTP, so
     * TLS is selected by an {@code https} service URL rather than a {@code useTls} flag.
     */
    private static void applyBrokerClientTlsFactoryToAdmin(PulsarAdminBuilder adminBuilder,
                                                           WorkerConfig workerConfig) {
        if (workerConfig == null || !isNotBlank(workerConfig.getBrokerClientTlsFactoryClassName())
                || !(adminBuilder instanceof PulsarAdminBuilderImpl builderImpl)) {
            return;
        }
        ClientConfigurationData conf = builderImpl.getConf();
        if (conf.getTlsFactory() != null || conf.getTlsPolicyMap() != null) {
            return;
        }
        if (conf.getServiceUrl() == null || !conf.getServiceUrl().startsWith("https")) {
            return;
        }
        conf.setTlsFactory(ClientTlsFactorySupport.brokerClientTlsFactory(
                conf, workerConfig.getBrokerClientTlsFactoryClassName()));
        conf.setTlsFactoryParams(
                TlsFactorySupport.parseFactoryConfig(workerConfig.getBrokerClientTlsFactoryConfig()));
    }

    public static FunctionInstanceStatsImpl getFunctionInstanceStats(String fullyQualifiedInstanceName,
                                                                     FunctionRuntimeInfo functionRuntimeInfo,
                                                                     int instanceId) {
        RuntimeSpawner functionRuntimeSpawner = functionRuntimeInfo.getRuntimeSpawner();

        FunctionInstanceStatsImpl functionInstanceStats = new FunctionInstanceStatsImpl();
        if (functionRuntimeSpawner != null) {
            Runtime functionRuntime = functionRuntimeSpawner.getRuntime();
            if (functionRuntime != null) {
                try {

                    MetricsData metricsData = functionRuntime.getMetrics(instanceId).get();
                    functionInstanceStats.setInstanceId(instanceId);

                    FunctionInstanceStatsDataImpl functionInstanceStatsData = new FunctionInstanceStatsDataImpl();

                    functionInstanceStatsData.setReceivedTotal(metricsData.getReceivedTotal());
                    functionInstanceStatsData
                            .setProcessedSuccessfullyTotal(metricsData.getProcessedSuccessfullyTotal());
                    functionInstanceStatsData.setSystemExceptionsTotal(metricsData.getSystemExceptionsTotal());
                    functionInstanceStatsData.setUserExceptionsTotal(metricsData.getUserExceptionsTotal());
                    functionInstanceStatsData.setAvgProcessLatency(
                            metricsData.getAvgProcessLatency() == 0.0 ? null : metricsData.getAvgProcessLatency());
                    functionInstanceStatsData.setLastInvocation(
                            metricsData.getLastInvocation() == 0 ? null : metricsData.getLastInvocation());

                    functionInstanceStatsData.oneMin.setReceivedTotal(metricsData.getReceivedtotal1min());
                    functionInstanceStatsData.oneMin
                            .setProcessedSuccessfullyTotal(metricsData.getProcessedsuccessfullytotal1min());
                    functionInstanceStatsData.oneMin
                            .setSystemExceptionsTotal(metricsData.getSystemexceptionstotal1min());
                    functionInstanceStatsData.oneMin.setUserExceptionsTotal(metricsData.getUserexceptionstotal1min());
                    functionInstanceStatsData.oneMin.setAvgProcessLatency(
                            metricsData.getAvgprocesslatency1min() == 0.0 ? null :
                                    metricsData.getAvgprocesslatency1min());

                    // Filter out values that are NaN
                    Map<String, Double> statsDataMap = new java.util.HashMap<>();
                    metricsData.forEachUserMetrics((key, value) -> {
                        if (!value.isNaN()) {
                            statsDataMap.put(key, value);
                        }
                    });

                    functionInstanceStatsData.setUserMetrics(statsDataMap);

                    functionInstanceStats.setMetrics(functionInstanceStatsData);
                } catch (InterruptedException | ExecutionException e) {
                    log.warn().attr("instance", fullyQualifiedInstanceName)
                        .attr("instanceId", instanceId)
                        .exception(e)
                        .log("Failed to collect metrics for function instance");
                    if (functionRuntimeSpawner.getRuntimeFactory().externallyManaged()) {
                        functionInstanceStats.setMetrics(null);
                    }
                }
            }
        }
        return functionInstanceStats;
    }

    public static File dumpToTmpFile(final InputStream uploadedInputStream) {
        try {
            File tmpFile = FunctionCommon.createPkgTempFile();
            tmpFile.deleteOnExit();
            Files.copy(uploadedInputStream, tmpFile.toPath(), REPLACE_EXISTING);
            return tmpFile;
        } catch (IOException e) {
            throw new RuntimeException("Cannot create a temporary file", e);
        }
    }

    public static Reader<byte[]> createReader(ReaderBuilder<byte[]> readerBuilder,
                                              String readerName,
                                              String topic,
                                              MessageId startMessageId) throws PulsarClientException {
        return readerBuilder
                .subscriptionRolePrefix(readerName)
                .readerName(readerName)
                .topic(topic)
                .readCompacted(true)
                .startMessageId(startMessageId)
                .create();
    }

    public static Producer<byte[]> createExclusiveProducerWithRetry(PulsarClient client,
                                                                    String topic,
                                                                    String producerName,
                                                                    Supplier<Boolean> isLeader,
                                                                    int sleepInBetweenMs) throws NotLeaderAnymore {
        try {
            int tries = 0;
            do {
                try {
                    CompletableFuture<Producer<byte[]>> producerFuture = client.newProducer().topic(topic)
                            .accessMode(ProducerAccessMode.Exclusive)
                            .enableBatching(false)
                            .blockIfQueueFull(true)
                            .compressionType(CompressionType.LZ4)
                            .producerName(producerName)
                            .createAsync();
                    return FutureUtil.getAndCleanupOnInterrupt(producerFuture, Producer::closeAsync);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw e;
                } catch (Exception e) {
                    log.info().attr("topic", topic).exception(e)
                            .log("Encountered exception while creating exclusive producer");
                }
                tries++;
                if (tries % 6 == 0) {
                    log.debug().attr("topic", topic)
                            .attr("attempts", tries)
                            .log("Failed to acquire exclusive producer."
                                    + " Will retry if we are still the leader.");
                }
                Thread.sleep(sleepInBetweenMs);
            } while (isLeader.get());
        } catch (InterruptedException e) {
            throw new RuntimeException("Failed to create exclusive producer on topic " + topic, e);
        }

        throw new NotLeaderAnymore();
    }

    public static class NotLeaderAnymore extends Exception {
        private static final long serialVersionUID = 1L;
    }

    public static Supplier<Boolean> getIsStillLeaderSupplier(final MembershipManager membershipManager,
                                                             final String workerId) {
        return () -> {
            WorkerInfo workerInfo = membershipManager.getLeader();
            return workerInfo != null && workerInfo.getWorkerId().equals(workerId);
        };
    }
}
