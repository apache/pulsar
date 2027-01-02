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
package org.apache.pulsar.tests.integration.topologies;

import static com.google.common.base.Preconditions.checkArgument;
import static org.apache.pulsar.tests.integration.containers.PulsarContainer.BROKER_HTTPS_PORT;
import static org.apache.pulsar.tests.integration.containers.PulsarContainer.BROKER_HTTP_PORT;
import static org.apache.pulsar.tests.integration.containers.PulsarContainer.BROKER_PORT_TLS;
import static org.apache.pulsar.tests.integration.containers.PulsarContainer.CS_PORT;
import static org.apache.pulsar.tests.integration.containers.PulsarContainer.PULSAR_CONTAINERS_LEAVE_RUNNING;
import static org.apache.pulsar.tests.integration.containers.PulsarContainer.ZK_PORT;
import com.google.common.base.Throwables;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Consumer;
import java.util.function.Function;
import lombok.Cleanup;
import lombok.CustomLog;
import lombok.Getter;
import org.apache.commons.io.IOUtils;
import org.apache.pulsar.client.impl.auth.AuthenticationTls;
import org.apache.pulsar.tests.integration.containers.BKContainer;
import org.apache.pulsar.tests.integration.containers.BrokerContainer;
import org.apache.pulsar.tests.integration.containers.CSContainer;
import org.apache.pulsar.tests.integration.containers.ProxyContainer;
import org.apache.pulsar.tests.integration.containers.PulsarContainer;
import org.apache.pulsar.tests.integration.containers.PulsarInitMetadataContainer;
import org.apache.pulsar.tests.integration.containers.WorkerContainer;
import org.apache.pulsar.tests.integration.containers.ZKContainer;
import org.apache.pulsar.tests.integration.docker.ContainerExecResult;
import org.apache.pulsar.tests.integration.oxia.OxiaContainer;
import org.testcontainers.containers.BindMode;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;

/**
 * Pulsar Cluster in containers.
 */
@CustomLog
public class PulsarCluster {

    public static final String ADMIN_SCRIPT = "/pulsar/bin/pulsar-admin";
    public static final String CLIENT_SCRIPT = "/pulsar/bin/pulsar-client";
    public static final String PULSAR_COMMAND_SCRIPT = "/pulsar/bin/pulsar";
    public static final String CURL = "/usr/bin/curl";

    // Starts and stops containers, a thread for each: the threads mostly wait for Docker and for the services
    private static final ExecutorService CONTAINER_EXECUTOR = Executors.newCachedThreadPool(
            new ThreadFactoryBuilder().setNameFormat("pulsar-cluster-container-%d").setDaemon(true).build());

    /**
     * Pulsar Cluster Spec.
     *
     * @param spec pulsar cluster spec.
     * @return the built pulsar cluster
     */
    public static PulsarCluster forSpec(PulsarClusterSpec spec) {
        return forSpec(spec, Network.newNetwork());
    }

    public static PulsarCluster forSpec(PulsarClusterSpec spec, Network network) {
        checkArgument(network != null, "Network should not be null");
        CSContainer csContainer = null;
        if (!spec.enableOxia) {
            csContainer = new CSContainer(spec.clusterName, clusterImage(spec))
                    .withNetwork(network)
                    .withNetworkAliases(CSContainer.NAME);
        }
        return new PulsarCluster(spec, network, csContainer, false);
    }

    // The image for metadata initialization, ZooKeeper, the configuration store, bookies, brokers and proxy
    private static String clusterImage(PulsarClusterSpec spec) {
        return spec.clusterImage != null ? spec.clusterImage : PulsarContainer.DEFAULT_IMAGE_NAME;
    }

    public static PulsarCluster forSpec(PulsarClusterSpec spec, CSContainer csContainer) {
        return new PulsarCluster(spec, csContainer.getNetwork(), csContainer, true);
    }

    @Getter
    private final PulsarClusterSpec spec;

    public boolean closeNetworkOnExit = true;
    @Getter
    private final String clusterName;
    private final Network network;
    private final ZKContainer zkContainer;

    private final OxiaContainer oxiaContainer;
    private final CSContainer csContainer;
    private final boolean sharedCsContainer;
    private final Map<String, BKContainer> bookieContainers;
    private final Map<String, BrokerContainer> brokerContainers;
    private final Map<String, WorkerContainer> workerContainers;
    private final ProxyContainer proxyContainer;
    private Map<String, GenericContainer<?>> externalServices = Collections.emptyMap();
    private Map<String, Map<String, String>> externalServiceEnvs;
    private final Map<String, String> functionWorkerEnvs;
    private final List<Integer> functionWorkerAdditionalPorts;

    private final String metadataStoreUrl;
    private final String configurationMetadataStoreUrl;

    @SuppressWarnings("deprecation")
    private PulsarCluster(PulsarClusterSpec spec, Network network, CSContainer csContainer, boolean sharedCsContainer) {
        this.spec = spec;
        this.sharedCsContainer = sharedCsContainer;
        this.clusterName = spec.clusterName();
        if (network != null) {
            this.network = network;
        } else if (csContainer != null) {
            this.network = csContainer.getNetwork();
        } else {
            this.network = Network.newNetwork();
        }

        if (spec.enableOxia) {
            this.zkContainer = null;
            this.oxiaContainer = spec.oxiaImage != null ? new OxiaContainer(clusterName, spec.oxiaImage)
                    : new OxiaContainer(clusterName);
            this.oxiaContainer
                    .withNetwork(network)
                    .withNetworkAliases(appendClusterName(OxiaContainer.NAME));
            metadataStoreUrl = "oxia://" + oxiaContainer.getServiceAddress();
            configurationMetadataStoreUrl = metadataStoreUrl;
        } else {
            this.oxiaContainer = null;
            // A hostname of its own, as the bookies have, since the clusters that share a configuration store also
            // share a network, where a container's hostname resolves too
            this.zkContainer = new ZKContainer(clusterName, appendClusterName(ZKContainer.NAME), clusterImage(spec));
            this.zkContainer
                    .withNetwork(network)
                    .withNetworkAliases(appendClusterName(ZKContainer.NAME))
                    .withEnv("clusterName", clusterName)
                    .withEnv("zkServers", appendClusterName(ZKContainer.NAME))
                    .withEnv("configurationStore", CSContainer.NAME + ":" + CS_PORT)
                    .withEnv("forceSync", "no")
                    .withEnv("pulsarNode", appendClusterName("pulsar-broker-0"));
            metadataStoreUrl = appendClusterName(ZKContainer.NAME);
            configurationMetadataStoreUrl = CSContainer.NAME + ":" + CS_PORT;
            configureProfiling(zkContainer, spec.profileZookeeper);
        }

        this.csContainer = csContainer;

        this.bookieContainers = Maps.newTreeMap();
        this.brokerContainers = Maps.newTreeMap();
        this.workerContainers = Maps.newTreeMap();

        if (spec.numProxies() > 1) {
            throw new IllegalArgumentException("A cluster has at most one proxy, not " + spec.numProxies());
        }
        this.proxyContainer = spec.numProxies() > 0 ? createProxyContainer() : null;

        // create bookies
        bookieContainers.putAll(
                runNumContainers("bookie", spec.numBookies(), (name) -> {
                    // The bookie ID is the hostname (useHostNameAsBookieID). With a shared configuration store the
                    // clusters share a network, where a container's hostname resolves too, so each cluster's bookies
                    // need a hostname of their own: with the same ID, a broker would reach the other cluster's bookie,
                    // whose ledger IDs overlap with its own.
                    BKContainer bookieContainer = new BKContainer(clusterName, appendClusterName(name),
                            clusterImage(spec))
                            .withNetwork(network)
                            .withNetworkAliases(appendClusterName(name))
                            .withEnv("metadataServiceUri", "metadata-store:" + metadataStoreUrl)
                            .withEnv("useHostNameAsBookieID", "true")
                            // Disable fsyncs for tests since they're slow within the containers
                            .withEnv("journalSyncData", "false")
                            .withEnv("journalMaxGroupWaitMSec", "0")
                            .withEnv("clusterName", clusterName)
                            .withEnv("PULSAR_PREFIX_diskUsageWarnThreshold", "0.95")
                            .withEnv("diskUsageThreshold", "0.99")
                            .withEnv("PULSAR_PREFIX_diskUsageLwmThreshold", "0.97")
                            .withEnv("nettyMaxFrameSizeBytes", String.valueOf(spec.maxMessageSize))
                            .withEnv("ledgerDirectories", "data/bookkeeper/" + name + "/ledgers")
                            .withEnv("journalDirectory", "data/bookkeeper/" + name + "/journal");
                    if (spec.bookkeeperEnvs != null) {
                        bookieContainer.withEnv(spec.bookkeeperEnvs);
                    }
                    if (spec.bookieAdditionalPorts != null) {
                        spec.bookieAdditionalPorts.forEach(bookieContainer::addExposedPort);
                    }
                    configureProfiling(bookieContainer, spec.profileBookie);
                    return bookieContainer;
                })
        );

        // create brokers
        brokerContainers.putAll(
                runNumContainers("broker", spec.numBrokers(), (name) -> {
                            BrokerContainer brokerContainer =
                                    new BrokerContainer(clusterName, appendClusterName(name), spec.enableTls,
                                            clusterImage(spec))
                                            .withNetwork(network)
                                            .withNetworkAliases(appendClusterName(name))
                                            .withEnv("metadataStoreUrl", metadataStoreUrl)
                                            .withEnv("configurationMetadataStoreUrl", configurationMetadataStoreUrl)
                                            .withEnv("clusterName", clusterName)
                                            .withEnv("brokerServiceCompactionMonitorIntervalInSeconds", "1")
                                            .withEnv("loadBalancerOverrideBrokerNicSpeedGbps", "1")
                                            // used in s3 tests
                                            .withEnv("AWS_ACCESS_KEY_ID", "accesskey").withEnv("AWS_SECRET_KEY",
                                                    "secretkey")
                                            .withEnv("maxMessageSize", "" + spec.maxMessageSize);
                            if (spec.enableTls) {
                                // enable mTLS
                                brokerContainer
                                        .withEnv("webServicePortTls", String.valueOf(BROKER_HTTPS_PORT))
                                        .withEnv("brokerServicePortTls", String.valueOf(BROKER_PORT_TLS))
                                        .withEnv("authenticateOriginalAuthData", "true")
                                        .withEnv("tlsAllowInsecureConnection", "false")
                                        .withEnv("tlsRequireTrustedClientCertOnConnect", "true")
                                        .withEnv("tlsTrustCertsFilePath", "/pulsar/certificate-authority/certs/ca"
                                                + ".cert.pem")
                                        .withEnv("tlsCertificateFilePath",
                                                "/pulsar/certificate-authority/server-keys/broker.cert.pem")
                                        .withEnv("tlsKeyFilePath",
                                                "/pulsar/certificate-authority/server-keys/broker.key-pk8.pem");
                            }
                            if (spec.queryLastMessage) {
                                brokerContainer.withEnv("bookkeeperExplicitLacIntervalInMills", "10");
                                brokerContainer.withEnv("bookkeeperUseV2WireProtocol", "false");
                            }
                            if (spec.brokerEnvs != null) {
                                brokerContainer.withEnv(spec.brokerEnvs);
                            }
                            if (spec.brokerMountFiles != null) {
                                spec.brokerMountFiles.forEach(brokerContainer::withFileSystemBind);
                            }
                            if (spec.brokerAdditionalPorts() != null) {
                                spec.brokerAdditionalPorts().forEach(brokerContainer::addExposedPort);
                            }
                            configureProfiling(brokerContainer, spec.profileBroker);
                            return brokerContainer;
                        }
                ));

        if (spec.dataContainer != null) {
            if (!sharedCsContainer && csContainer != null) {
                csContainer.withVolumesFrom(spec.dataContainer, BindMode.READ_WRITE);
            }
            if (zkContainer != null) {
                zkContainer.withVolumesFrom(spec.dataContainer, BindMode.READ_WRITE);
            }
            if (proxyContainer != null) {
                proxyContainer.withVolumesFrom(spec.dataContainer, BindMode.READ_WRITE);
            }

            bookieContainers.values().forEach(c -> c.withVolumesFrom(spec.dataContainer, BindMode.READ_WRITE));
            brokerContainers.values().forEach(c -> c.withVolumesFrom(spec.dataContainer, BindMode.READ_WRITE));
            workerContainers.values().forEach(c -> c.withVolumesFrom(spec.dataContainer, BindMode.READ_WRITE));
        }

        spec.classPathVolumeMounts.forEach((key, value) -> {
            if (zkContainer != null) {
                zkContainer.withClasspathResourceMapping(key, value, BindMode.READ_WRITE);
            }
            if (!sharedCsContainer && csContainer != null) {
                csContainer.withClasspathResourceMapping(key, value, BindMode.READ_WRITE);
            }
            if (proxyContainer != null) {
                proxyContainer.withClasspathResourceMapping(key, value, BindMode.READ_WRITE);
            }

            bookieContainers.values().forEach(c -> c.withClasspathResourceMapping(key, value, BindMode.READ_WRITE));
            brokerContainers.values().forEach(c -> c.withClasspathResourceMapping(key, value, BindMode.READ_WRITE));
            workerContainers.values().forEach(c -> c.withClasspathResourceMapping(key, value, BindMode.READ_WRITE));
        });

        functionWorkerEnvs = spec.functionWorkerEnvs;
        functionWorkerAdditionalPorts = spec.functionWorkerAdditionalPorts;
    }

    /** The cluster's proxy, configured by the spec's proxy settings. */
    @SuppressWarnings("deprecation")
    private ProxyContainer createProxyContainer() {
        ProxyContainer proxyContainer =
                new ProxyContainer(clusterName, appendClusterName(ProxyContainer.NAME), spec.enableTls,
                        clusterImage(spec))
                .withNetwork(network)
                .withNetworkAliases(appendClusterName("pulsar-proxy"))
                .withEnv("metadataStoreUrl", metadataStoreUrl)
                .withEnv("configurationMetadataStoreUrl", configurationMetadataStoreUrl)
                .withEnv("clusterName", clusterName);
        configureProfiling(proxyContainer, spec.profileProxy);

        // enable mTLS
        if (spec.enableTls) {
            proxyContainer
                    .withEnv("webServicePortTls", String.valueOf(BROKER_HTTPS_PORT))
                    .withEnv("servicePortTls", String.valueOf(BROKER_PORT_TLS))
                    .withEnv("forwardAuthorizationCredentials", "true")
                    .withEnv("tlsRequireTrustedClientCertOnConnect", "true")
                    .withEnv("tlsAllowInsecureConnection", "false")
                    .withEnv("tlsCertificateFilePath", "/pulsar/certificate-authority/server-keys/proxy.cert.pem")
                    .withEnv("tlsKeyFilePath", "/pulsar/certificate-authority/server-keys/proxy.key-pk8.pem")
                    .withEnv("tlsTrustCertsFilePath", "/pulsar/certificate-authority/certs/ca.cert.pem")
                    .withEnv("brokerClientAuthenticationPlugin", AuthenticationTls.class.getName())
                    .withEnv("brokerClientAuthenticationParameters", String.format("tlsCertFile:%s,tlsKeyFile:%s",
                            "/pulsar/certificate-authority/client-keys/admin.cert.pem",
                            "/pulsar/certificate-authority/client-keys/admin.key-pk8.pem"))
                    .withEnv("tlsEnabledWithBroker", "true")
                    // The proxy discovers brokers through the metadata store and connects to each broker's
                    // advertised address, which in this docker topology is the broker container's network
                    // alias (e.g. "pulsar-broker-<cluster>"). That alias is not — and cannot statically be —
                    // in the shared test broker certificate's SubjectAltName. TLS hostname verification is on
                    // by default since Pulsar 5.0 (PIP-478), so verify the internal proxy->broker hop against
                    // the alias would fail with "No name matching ... found". This relaxes verification only
                    // for that internal, not-under-test hop; the client-under-test connections (client/admin
                    // -> proxy and -> broker over loopback) still verify against the localhost SAN.
                    .withEnv("tlsHostnameVerificationEnabled", "false")
                    .withEnv("brokerClientTrustCertsFilePath", "/pulsar/certificate-authority/certs/ca.cert.pem")
                    .withEnv("brokerClientCertificateFilePath",
                            "/pulsar/certificate-authority/server-keys/proxy.cert.pem")
                    .withEnv("brokerClientKeyFilePath", "/pulsar/certificate-authority/server-keys/proxy.key-pk8.pem");

        }
        if (spec.proxyEnvs != null) {
            spec.proxyEnvs.forEach(proxyContainer::withEnv);
        }
        if (spec.proxyMountFiles != null) {
            spec.proxyMountFiles.forEach(proxyContainer::withFileSystemBind);
        }
        if (spec.proxyAdditionalPorts != null) {
            spec.proxyAdditionalPorts.forEach(proxyContainer::addExposedPort);
        }
        return proxyContainer;
    }

    /** The proxy's binary service URL, which clients outside the cluster's network connect to. */
    public String getPlainTextServiceUrl() {
        return requireProxy().getPlainTextServiceUrl();
    }

    // The brokers advertise their names on the cluster's network, which a client outside it can't resolve, so the
    // proxy is the way in; a cluster without one says so rather than handing out a URL that fails later
    private ProxyContainer requireProxy() {
        if (proxyContainer == null) {
            throw new IllegalStateException("The cluster has no proxy: its spec sets numProxies to 0");
        }
        return proxyContainer;
    }

    public void forEachContainer(Consumer<GenericContainer<?>> consumer) {
        if (zkContainer != null) {
            consumer.accept(zkContainer);
        }
        if (csContainer != null) {
            consumer.accept(csContainer);
        }
        if (oxiaContainer != null) {
            consumer.accept(oxiaContainer);
        }
        if (proxyContainer != null) {
            consumer.accept(proxyContainer);
        }
        bookieContainers.values().forEach(consumer);
        brokerContainers.values().forEach(consumer);
        workerContainers.values().forEach(consumer);
        externalServices.values().forEach(consumer);
    }

    /**
     * The proxy's HTTP service URL, or a broker's when the cluster has no proxy. A broker serves the admin requests
     * that it handles itself; one that it redirects to another broker's advertised name fails outside the cluster's
     * network.
     */
    public String getHttpServiceUrl() {
        return proxyContainer != null ? proxyContainer.getHttpServiceUrl() : getAnyBroker().getHttpServiceUrl();
    }

    public String getAnyBrokersHttpsServiceUrl() {
        return getAnyBroker().getHttpsServiceUrl();
    }

    public String getAnyBrokersServiceUrlTls() {
        return getAnyBroker().getServiceUrlTls();
    }

    public String getAllBrokersHttpServiceUrl() {
        String multiUrl = "http://";
        Iterator<BrokerContainer> brokers = getBrokers().iterator();
        while (brokers.hasNext()) {
            BrokerContainer broker = brokers.next();
            multiUrl += broker.getHost() + ":" + broker.getMappedPort(BROKER_HTTP_PORT);
            if (brokers.hasNext()) {
                multiUrl += ",";
            }
        }
        return multiUrl;
    }

    public String getZKConnString() {
        return zkContainer.getHost() + ":" + zkContainer.getMappedPort(ZK_PORT);
    }

    public String getCSConnString() {
        return csContainer.getHost() + ":" + csContainer.getMappedPort(CS_PORT);
    }

    public Network getNetwork() {
        return network;
    }

    public Map<String, GenericContainer<?>> getExternalServices() {
        return externalServices;
    }

    public void start() throws Exception {
        start(true);
    }

    public void start(boolean doInit) throws Exception {
        // Each group of containers starts at once, since it only needs the groups before it: the metadata stores,
        // then the bookies, then the brokers and the proxy

        inParallel(metadataStoreContainers(), GenericContainer::start);
        log.info("Successfully started metadata store containers.");

        if (doInit) {
            // Run cluster metadata initialization
            @Cleanup
            PulsarInitMetadataContainer init = new PulsarInitMetadataContainer(
                    network,
                    clusterName,
                    metadataStoreUrl,
                    configurationMetadataStoreUrl,
                    appendClusterName("pulsar-broker-0"),
                    clusterImage(spec)
            );
            init.initialize();
        }

        // start bookies
        inParallel(bookieContainers.values(), BKContainer::start);
        log.info().attr("started", bookieContainers.size()).log("Successfully started bookie containers.");

        // start brokers and the proxy, which finds the brokers as they register. A broker container is started once
        // the broker is ready, which is after it has registered
        List<PulsarContainer<?>> brokersAndProxy = new ArrayList<>(brokerContainers.values());
        if (proxyContainer != null) {
            brokersAndProxy.add(proxyContainer);
        }
        inParallel(brokersAndProxy, PulsarContainer::start);
        log.info().attr("started", brokerContainers.size()).log("Successfully started broker containers.");
        if (proxyContainer != null) {
            log.info("Successfully started pulsar proxy.");
        }

        log.info().attr("cluster", clusterName).log("Pulsar cluster is up running");
        if (proxyContainer != null) {
            log.info().attr("url", getPlainTextServiceUrl()).log("\tBinary Service Url");
            log.info().attr("url", getHttpServiceUrl()).log("\tHttp Service Url");
        }

        // start external services
        this.externalServices = spec.externalServices;
        this.externalServiceEnvs = spec.externalServiceEnvs;
        if (null != externalServices) {
            inParallel(externalServices.entrySet(), service -> {
                GenericContainer<?> serviceContainer = service.getValue();
                serviceContainer.withNetwork(network);
                serviceContainer.withNetworkAliases(service.getKey());
                if (null != externalServiceEnvs && null != externalServiceEnvs.get(service.getKey())) {
                    Map<String, String> env =
                            externalServiceEnvs.getOrDefault(service.getKey(), Collections.emptyMap());
                    serviceContainer.withEnv(env);
                }
                PulsarContainer.configureLeaveContainerRunning(serviceContainer);
                serviceContainer.start();
                log.info().attr("service", service.getKey()).log("Successfully started external service .");
            });
        }
    }

    public void startService(String networkAlias,
                             GenericContainer<?> serviceContainer) {
        log.info().attr("service", networkAlias).log("Starting external service ...");
        serviceContainer.withNetwork(network);
        serviceContainer.withNetworkAliases(networkAlias);
        PulsarContainer.configureLeaveContainerRunning(serviceContainer);
        serviceContainer.start();
        log.info().attr("service", networkAlias).log("Successfully start external service");
    }

    public static void stopService(String networkAlias,
                                   GenericContainer<?> serviceContainer) {
        if (PULSAR_CONTAINERS_LEAVE_RUNNING) {
            logIgnoringStopDueToLeaveRunning();
            return;
        }
        log.info().attr("service", networkAlias).log("Stopping external service ...");
        serviceContainer.stop();
        log.info().attr("service", networkAlias).log("Successfully stop external service");
    }


    private static <T extends PulsarContainer> Map<String, T> runNumContainers(String serviceName,
                                                                               int numContainers,
                                                                               Function<String, T> containerCreator) {
        Map<String, T> containers = Maps.newTreeMap();
        for (int i = 0; i < numContainers; i++) {
            String name = "pulsar-" + serviceName + "-" + i;
            T container = containerCreator.apply(name);
            containers.put(name, container);
        }
        return containers;
    }

    public synchronized void stop() {
        if (PULSAR_CONTAINERS_LEAVE_RUNNING) {
            logIgnoringStopDueToLeaveRunning();
            return;
        }

        // Each group of containers stops at once, after the groups that use it
        inParallel(workerContainers.values(), GenericContainer::stop);

        if (externalServices != null) {
            inParallel(externalServices.values(), GenericContainer::stop);
        }

        // The brokers stop before the bookies, which they need to close their ledgers, and the proxy meanwhile, as it
        // needs neither
        Runnable stopBrokersAndBookies = () -> {
            inParallel(brokerContainers.values(), GenericContainer::stop);
            inParallel(bookieContainers.values(), GenericContainer::stop);
        };
        Runnable stopProxy = proxyContainer != null ? proxyContainer::stop : () -> { };
        inParallel(List.of(stopBrokersAndBookies, stopProxy), Runnable::run);

        inParallel(metadataStoreContainers(), GenericContainer::stop);

        if (closeNetworkOnExit) {
            try {
                network.close();
            } catch (Exception e) {
                log.info()
                        .attr("cluster", clusterName)
                        .exception(e)
                        .log("Failed to shutdown network for pulsar cluster");
            }
        }
    }

    // The local zookeeper and the configuration store, unless another cluster owns it, or else oxia
    private List<GenericContainer<?>> metadataStoreContainers() {
        return Arrays.asList(zkContainer, sharedCsContainer ? null : csContainer, oxiaContainer);
    }

    /**
     * Runs the action on all the items, such as containers to start, at once, each in a thread of its own, and returns
     * once every action is done. A failure is rethrown only then, so that whatever the caller does next, such as
     * stopping the cluster, doesn't overlap an action that's still running. A parallel stream did neither: it runs a
     * TreeMap's 2 values one after the other, and rethrows a failure as soon as it happens.
     */
    private static <T> void inParallel(Collection<T> items, Consumer<? super T> action) {
        CompletableFuture<?>[] futures = items.stream()
                .filter(Objects::nonNull)
                .map(item -> CompletableFuture.runAsync(() -> action.accept(item), CONTAINER_EXECUTOR))
                .toArray(CompletableFuture[]::new);
        try {
            CompletableFuture.allOf(futures).join();
        } catch (CompletionException e) {
            Throwables.throwIfUnchecked(e.getCause());
            throw e;
        }
    }

    public synchronized void setupFunctionWorkers(String suffix, FunctionRuntimeType runtimeType,
                                                  int numFunctionWorkers) {
        switch (runtimeType) {
            case THREAD:
                startFunctionWorkersWithThreadContainerFactory(suffix, numFunctionWorkers);
                break;
            case PROCESS:
                startFunctionWorkersWithProcessContainerFactory(suffix, numFunctionWorkers);
                break;
        }
    }

    private void startFunctionWorkersWithProcessContainerFactory(String suffix, int numFunctionWorkers) {
        workerContainers.putAll(runNumContainers(
            "functions-worker-process-" + suffix,
            numFunctionWorkers,
            (name) -> createWorkerContainer(name)
        ));
        this.startWorkers();
    }

    private WorkerContainer createWorkerContainer(String name) {
        String serviceUrl = "pulsar://pulsar-broker-0:" + PulsarContainer.BROKER_PORT;
        String httpServiceUrl = "http://pulsar-broker-0:" + PulsarContainer.BROKER_HTTP_PORT;
        WorkerContainer workerContainer = new WorkerContainer(clusterName, name)
                .withNetwork(network)
                .withNetworkAliases(name)
                // worker settings
                .withEnv("PF_workerId", name)
                .withEnv("PF_workerHostname", name)
                .withEnv("PF_workerPort", "" + BROKER_HTTP_PORT)
                .withEnv("PF_pulsarFunctionsCluster", clusterName)
                .withEnv("PF_pulsarServiceUrl", serviceUrl)
                .withEnv("PF_pulsarWebServiceUrl", httpServiceUrl)
                // script
                .withEnv("clusterName", clusterName)
                .withEnv("zookeeperServers", ZKContainer.NAME)
                // bookkeeper tools
                .withEnv("zkServers", ZKContainer.NAME)
                .withEnv(functionWorkerEnvs)
                .withExposedPorts(functionWorkerAdditionalPorts.toArray(new Integer[0]));
        configureProfiling(workerContainer, spec.profileFunctionWorker);
        return workerContainer;
    }

    /**
     * Applies the spec's profiling settings to a container. The output directory is set alongside
     * the enable flag rather than at each call site, so that the two cannot drift apart.
     *
     * @param container the container to configure
     * @param enabled whether this component is profiled
     */
    private void configureProfiling(PulsarContainer<?> container, boolean enabled) {
        container.setEnableAsyncProfiler(enabled);
        container.setProfileDirectory(spec.profileDirectory);
        container.setJonoffcpuAgentJar(spec.jonoffcpuAgentJar);
        container.setJonoffcpuOptions(spec.jonoffcpuOptions);
    }

    private void startFunctionWorkersWithThreadContainerFactory(String suffix, int numFunctionWorkers) {
        workerContainers.putAll(runNumContainers(
                "functions-worker-thread-" + suffix,
                numFunctionWorkers,
                (name) -> createWorkerContainer(name)
                        .withEnv("PF_functionRuntimeFactoryClassName",
                                "org.apache.pulsar.functions.runtime.thread.ThreadRuntimeFactory")
                        .withEnv("PF_functionRuntimeFactoryConfigs_threadGroupName", "pf-container-group")
        ));
        this.startWorkers();
    }

    public synchronized void startWorkers() {
        // Start workers that have been initialized, the first one alone: a worker creates the subscription of the
        // coordination topic unless it finds it, and exits if another worker creates it meanwhile
        List<WorkerContainer> workers = new ArrayList<>(workerContainers.values());
        if (!workers.isEmpty()) {
            workers.get(0).start();
            inParallel(workers.subList(1, workers.size()), WorkerContainer::start);
        }
        log.info().attr("started", workerContainers.size()).log("Successfully started worker containers.");
    }

    public synchronized void stopWorker(String workerName) {
        if (PULSAR_CONTAINERS_LEAVE_RUNNING) {
            logIgnoringStopDueToLeaveRunning();
            return;
        }
        // Stop the named worker.
        WorkerContainer worker = workerContainers.get(workerName);
        if (worker == null) {
            log.warn().attr("stop", workerName).log("Failed to find the worker to stop ( )");
            return;
        }
        worker.stop();
        workerContainers.remove(workerName);
        log.info().attr("worker", workerName).log("Worker stopped and removed from the map of worker containers");
    }

    public synchronized void stopWorkers() {
        if (PULSAR_CONTAINERS_LEAVE_RUNNING) {
            logIgnoringStopDueToLeaveRunning();
            return;
        }
        // Stop workers that have been initialized
        inParallel(workerContainers.values(), WorkerContainer::stop);
        workerContainers.clear();
    }

    public void startContainers(Map<String, GenericContainer<?>> containers) {
        containers.forEach((name, container) -> {
            PulsarContainer.configureLeaveContainerRunning(container);
            container
                    .withNetwork(network)
                    .withNetworkAliases(name)
                    .start();
            log.info().attr("container", name).log("Successfully start container .");
        });
    }

    public static void stopContainers(Map<String, GenericContainer<?>> containers) {
        if (PULSAR_CONTAINERS_LEAVE_RUNNING) {
            logIgnoringStopDueToLeaveRunning();
            return;
        }
        inParallel(containers.values(), GenericContainer::stop);
        log.info().attr("containers", containers).log("Successfully stop containers");
    }

    private static void logIgnoringStopDueToLeaveRunning() {
        log.warn("Ignoring stop due to PULSAR_CONTAINERS_LEAVE_RUNNING=true.");
    }

    public BrokerContainer getAnyBroker() {
        return getAnyContainer(brokerContainers, "pulsar-broker");
    }

    public synchronized WorkerContainer getAnyWorker() {
        return getAnyContainer(workerContainers, "pulsar-functions-worker");
    }

    public synchronized List<WorkerContainer> getAlWorkers() {
        return new ArrayList<WorkerContainer>(workerContainers.values());
    }

    public BrokerContainer getBroker(int index) {
        return getAnyContainer(brokerContainers, "pulsar-broker", index);
    }

    public synchronized WorkerContainer getWorker(int index) {
        return getAnyContainer(workerContainers, "pulsar-functions-worker", index);
    }

    public synchronized WorkerContainer getWorker(String workerName) {
        return workerContainers.get(workerName);
    }

    private <T> T getAnyContainer(Map<String, T> containers, String serviceName) {
        List<T> containerList = Lists.newArrayList();
        containerList.addAll(containers.values());
        Collections.shuffle(containerList);
        checkArgument(!containerList.isEmpty(), "No " + serviceName + " is alive");
        return containerList.get(0);
    }

    private <T> T getAnyContainer(Map<String, T> containers, String serviceName, int index) {
        checkArgument(!containers.isEmpty(), "No " + serviceName + " is alive");
        checkArgument((index >= 0 && index < containers.size()), "Index : " + index + " is out range");
        return containers.get(serviceName.toLowerCase() + "-" + index);
    }

    public Collection<BrokerContainer> getBrokers() {
        return brokerContainers.values();
    }

    /** The proxy, or null when the spec sets numProxies to 0. */
    public ProxyContainer getProxy() {
        return proxyContainer;
    }

    public Collection<BKContainer> getBookies() {
        return bookieContainers.values();
    }

    /** The cluster's ZooKeeper, or null when its spec enables Oxia. */
    public ZKContainer getZooKeeper() {
        return zkContainer;
    }

    /** The cluster's Oxia, or null unless its spec enables it. */
    public OxiaContainer getOxia() {
        return oxiaContainer;
    }

    public ContainerExecResult runAdminCommandOnAnyBroker(String... commands) throws Exception {
        return runCommandOnAnyBrokerWithScript(ADMIN_SCRIPT, commands);
    }

    public ContainerExecResult runPulsarBaseCommandOnAnyBroker(String... commands) throws Exception {
        return runCommandOnAnyBrokerWithScript(PULSAR_COMMAND_SCRIPT, commands);
    }

    private ContainerExecResult runCommandOnAnyBrokerWithScript(String scriptType, String... commands)
            throws Exception {
        BrokerContainer container = getAnyBroker();
        String[] cmds = new String[commands.length + 1];
        cmds[0] = scriptType;
        System.arraycopy(commands, 0, cmds, 1, commands.length);
        return container.execCmd(cmds);
    }

    public void stopAllBrokers() {
        brokerContainers.values().forEach(BrokerContainer::stop);
    }

    public void startAllBrokers() {
        brokerContainers.values().forEach(BrokerContainer::start);
    }

    public void stopAllBookies() {
        bookieContainers.values().forEach(BKContainer::stop);
    }

    public void startAllBookies() {
        bookieContainers.values().forEach(BKContainer::start);
    }

    public void stopZooKeeper() {
        zkContainer.stop();
    }

    public void startZooKeeper() {
        zkContainer.start();
    }

    public ContainerExecResult createNamespace(String nsName) throws Exception {
        return runAdminCommandOnAnyBroker(
                "namespaces", "create", "public/" + nsName,
                "--clusters", clusterName);
    }

    public ContainerExecResult createPartitionedTopic(String topicName, int partitions) throws Exception {
        return runAdminCommandOnAnyBroker(
                "topics", "create-partitioned-topic", topicName,
                "-p", String.valueOf(partitions));
    }

    public ContainerExecResult enableDeduplication(String nsName, boolean enabled) throws Exception {
        return runAdminCommandOnAnyBroker(
                "namespaces", "set-deduplication", "public/" + nsName,
                enabled ? "--enable" : "--disable");
    }

    public String getFunctionLogs(String name) {
        StringBuilder logs = new StringBuilder();
        for (WorkerContainer container : getAlWorkers()) {
            try {
                String logFile = "/pulsar/logs/functions/public/default/" + name + "/" + name + "-0.log";
                logs.append(container.<String>copyFileFromContainer(logFile, (inputStream) -> {
                    return IOUtils.toString(inputStream, "utf-8");
                }));
            } catch (Exception e) {
                log.error()
                        .attr("container", container.getContainerName())
                        .exception(e)
                        .log("Failed to get function logs from container");
            }
        }
        return logs.toString();
    }

    public void dumpFunctionLogs(String name) {
        for (WorkerContainer container : getAlWorkers()) {
            log.info()
                    .attr("function", name)
                    .attr("container", container.getContainerName())
                    .log("Trying to get function logs from container");
            try {
                String logFile = "/pulsar/logs/functions/public/default/" + name + "/" + name + "-0.log";
                String logs = container.<String>copyFileFromContainer(logFile, (inputStream) -> {
                    return IOUtils.toString(inputStream, "utf-8");
                });
                log.info().attr("function", name).attr("logs", logs).log("Function logs");
            } catch (com.github.dockerjava.api.exception.NotFoundException notFound) {
                log.info()
                        .attr("download", name)
                        .attr("from", container.getContainerName())
                        .attr("exception", notFound.toString())
                        .log("Cannot download logs from not found exception");
            } catch (Throwable err) {
                log.info()
                        .attr("download", name)
                        .attr("from", container.getContainerName())
                        .exception(err)
                        .log("Cannot download logs from");
            }
        }
    }

    private String appendClusterName(String name) {
        return sharedCsContainer ? clusterName + "-" + name : name;
    }

    public BKContainer getAnyBookie() {
        return getAnyContainer(bookieContainers, "bookie");
    }
}
