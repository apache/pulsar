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

/*
 * This file is derived from LocalBookkeeperEnsemble from Apache BookKeeper
 * http://bookkeeper.apache.org
 */

package org.apache.pulsar.zookeeper;

import static com.google.common.base.Preconditions.checkArgument;
import static org.apache.bookkeeper.stream.protocol.ProtocolConstants.DEFAULT_STREAM_CONF;
import static org.apache.commons.io.FileUtils.cleanDirectory;
import static org.apache.commons.lang3.StringUtils.isNotBlank;
import com.google.common.annotations.VisibleForTesting;
import java.io.BufferedReader;
import java.io.File;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.lang.reflect.Method;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;
import lombok.CustomLog;
import org.apache.bookkeeper.bookie.BookieException;
import org.apache.bookkeeper.bookie.storage.ldb.DbLedgerStorage;
import org.apache.bookkeeper.clients.StorageClientBuilder;
import org.apache.bookkeeper.clients.admin.StorageAdminClient;
import org.apache.bookkeeper.clients.config.StorageClientSettings;
import org.apache.bookkeeper.clients.exceptions.NamespaceExistsException;
import org.apache.bookkeeper.clients.exceptions.NamespaceNotFoundException;
import org.apache.bookkeeper.common.allocator.PoolingPolicy;
import org.apache.bookkeeper.common.component.LifecycleComponent;
import org.apache.bookkeeper.common.component.LifecycleComponentStack;
import org.apache.bookkeeper.common.concurrent.FutureUtils;
import org.apache.bookkeeper.common.util.Backoff;
import org.apache.bookkeeper.common.util.Backoff.Jitter.Type;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.proto.BookieServer;
import org.apache.bookkeeper.server.conf.BookieConfiguration;
import org.apache.bookkeeper.server.service.BookieService;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.apache.bookkeeper.stats.StatsProvider;
import org.apache.bookkeeper.stream.proto.NamespaceConfiguration;
import org.apache.bookkeeper.stream.proto.NamespaceProperties;
import org.apache.bookkeeper.stream.server.StreamStorageLifecycleComponent;
import org.apache.bookkeeper.stream.storage.api.cluster.ClusterInitializer;
import org.apache.bookkeeper.stream.storage.impl.cluster.ZkClusterInitializer;
import org.apache.commons.configuration2.CompositeConfiguration;
import org.apache.commons.io.FileUtils;
import org.apache.pulsar.metadata.bookkeeper.BookieStatsProviders;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.KeeperException.NoNodeException;
import org.apache.zookeeper.WatchedEvent;
import org.apache.zookeeper.Watcher;
import org.apache.zookeeper.Watcher.Event.KeeperState;
import org.apache.zookeeper.ZooDefs.Ids;
import org.apache.zookeeper.ZooKeeper;
import org.apache.zookeeper.server.DatadirCleanupManager;
import org.apache.zookeeper.server.NIOServerCnxnFactory;
import org.apache.zookeeper.server.ServerCnxn;
import org.apache.zookeeper.server.ZooKeeperServer;

@CustomLog
public class LocalBookkeeperEnsemble {
    public static final int CONNECTION_TIMEOUT = 30000;
    private static final int MAX_DELETE_ATTEMPTS = 5;
    private static final long DELETE_RETRY_DELAY_MS = 100;

    int numberOfBookies;
    private final boolean clearOldData;

    public LocalBookkeeperEnsemble(int numberOfBookies, int zkPort) {
        this(numberOfBookies, zkPort, 4181, null, null, true, null);
    }

    public LocalBookkeeperEnsemble(int numberOfBookies, int zkPort, String zkDataDirName,
            String bkDataDirName, boolean clearOldData) {
        this(numberOfBookies, zkPort, 4181, zkDataDirName, bkDataDirName, clearOldData, null);
    }

    public LocalBookkeeperEnsemble(int numberOfBookies, int zkPort, String zkDataDirName,
            String bkDataDirName, boolean clearOldData, String advertisedAddress) {
        this(numberOfBookies, zkPort, 4181, zkDataDirName, bkDataDirName, clearOldData, advertisedAddress);
    }

    public LocalBookkeeperEnsemble(int numberOfBookies,
            int zkPort,
            int streamStoragePort,
            String zkDataDirName,
            String bkDataDirName,
            boolean clearOldData,
            String advertisedAddress) {
        this.numberOfBookies = numberOfBookies;
        this.streamStoragePort = streamStoragePort;
        this.zkDataDirName = zkDataDirName;
        this.bkDataDirName = bkDataDirName;
        this.clearOldData = clearOldData;
        this.zkPort = zkPort;
        this.advertisedAddress = null == advertisedAddress ? "127.0.0.1" : advertisedAddress;
        log.info()
                .attr("numberOfBookies", this.numberOfBookies)
                .attr("advertisedAddress", this.advertisedAddress)
                .log("Running bookie(s)");
    }

    private String hostPort;
    private final String advertisedAddress;
    private int zkPort;
    private int bookieBasePort;

    public void setBookieBasePort(int bookieBasePort) {
        checkArgument(bookieBasePort >= 0 && bookieBasePort <= 65535, "Invalid bookie base port: %s", bookieBasePort);
        this.bookieBasePort = bookieBasePort;
    }

    NIOServerCnxnFactory serverFactory;
    ZooKeeperServer zks;
    DatadirCleanupManager zkDataCleanupManager;
    ZooKeeper zkc;

    static int zkSessionTimeOut = 5000;
    String zkDataDirName;

    // BookKeeper variables
    String bkDataDirName;
    LifecycleComponentStack[] bookieComponents;
    StatsProvider[] bookieStatsProviders;
    ServerConfiguration[] bsConfs;

    // Stream/Table Storage
    StreamStorageLifecycleComponent streamStorage;
    int streamStoragePort;

    // directories created by this instance
    // it is safe to drop them on stop
    List<File> temporaryDirectories = new ArrayList<>();

    private File createTempDirectory(String seed) throws IOException {
        File res = Files.createTempDirectory(seed).toFile();
        temporaryDirectories.add(res);
        return res;
    }

    private void runZookeeper(int maxCC) throws IOException {
        // create a ZooKeeper server(dataDir, dataLogDir, port)
        log.info("Starting ZK server");
        // ServerStats.registerAsConcrete();
        // ClientBase.setupTestEnv();

        File zkDataDir = isNotBlank(zkDataDirName) ? Files.createDirectories(Paths.get(zkDataDirName)).toFile()
                : createTempDirectory("zktest");

        if (this.clearOldData) {
            log.info().attr("path", zkDataDir.getAbsolutePath()).log("Wiping Zookeeper data directory");
            cleanDirectory(zkDataDir);
        }

        try {
            // Allow all commands on ZK control port
            System.setProperty("zookeeper.4lw.commands.whitelist", "*");
            zks = new ZooKeeperServer(zkDataDir, zkDataDir, ZooKeeperServer.DEFAULT_TICK_TIME);

            serverFactory = new NIOServerCnxnFactory();
            serverFactory.configure(new InetSocketAddress(zkPort), maxCC);
            serverFactory.startup(zks);

            zkDataCleanupManager = new DatadirCleanupManager(zkDataDir, zkDataDir, 3, 1 /* hour */);
            zkDataCleanupManager.start();
        } catch (Exception e) {
            log.error().exception(e).log("Exception while instantiating ZooKeeper");

            if (serverFactory != null) {
                serverFactory.shutdown();
            }
            throw new IOException(e);
        }

        this.zkPort = serverFactory.getLocalPort();
        this.hostPort = "127.0.0.1:" + zkPort;

        boolean b = waitForServerUp(hostPort, CONNECTION_TIMEOUT);

        log.info().attr("up", b).log("ZooKeeper server up");
        log.debug()
                .attr("port", zkPort)
                .attr("directory", zkDataDir.getAbsolutePath())
                .log("Local ZK started (port: , data_directory: )");
    }

    public void disconnectZookeeper(ZooKeeper zooKeeper) {
        ServerCnxn serverCnxn = getZookeeperServerConnection(zooKeeper);
        try {
            log.info().attr("connection", serverCnxn).log("disconnect ZK server side connection");
            Class<?> disconnectReasonClass = Class.forName("org.apache.zookeeper.server.ServerCnxn$DisconnectReason");
            Method method = serverCnxn.getClass().getMethod("close", disconnectReasonClass);
            method.invoke(serverCnxn, Stream.of(disconnectReasonClass.getEnumConstants()).filter(s ->
                    s.toString().equals("CONNECTION_CLOSE_FORCED")).findFirst().get());
        } catch (Exception ex) {
            throw new RuntimeException(ex);
        }
    }

    public ServerCnxn getZookeeperServerConnection(ZooKeeper zooKeeper) {
        return StreamSupport.stream(serverFactory.getConnections().spliterator(), false)
            .filter((cnxn) -> cnxn.getSessionId() == zooKeeper.getSessionId())
            .findFirst()
            .orElse(null);
    }

    private void initializeZookeper() throws IOException {
        log.info("Instantiate ZK Client");
        // initialize the zk client with values
        try {
            ZKConnectionWatcher zkConnectionWatcher = new ZKConnectionWatcher();
            zkc = new ZooKeeper(hostPort, zkSessionTimeOut, zkConnectionWatcher);
            zkConnectionWatcher.waitForConnection();
            if (zkc.exists("/ledgers", false) == null) {
                zkc.create("/ledgers", new byte[0], Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);
            }
            if (zkc.exists("/ledgers/available", false) == null) {
                zkc.create("/ledgers/available", new byte[0], Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);
            }
            if (zkc.exists("/ledgers/available/readonly", false) == null) {
                zkc.create("/ledgers/available/readonly", new byte[0], Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);
            }
            if (zkc.exists("/bookies", false) == null) {
                zkc.create("/bookies", "{}".getBytes(), Ids.OPEN_ACL_UNSAFE,
                        CreateMode.PERSISTENT);
            }

            // No need to create an entry for each requested bookie anymore as the
            // BookieServers will register themselves with ZooKeeper on startup.
        } catch (KeeperException e) {
            log.error().exception(e).log("Exception while creating znodes");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.error().exception(e).log("Interrupted while creating znodes");
        }
    }

    private void runBookies(ServerConfiguration baseConf) throws Exception {
        log.info("Starting Bookie(s)");
        // Create Bookie Servers (B1, B2, B3)

        bookieComponents = new LifecycleComponentStack[numberOfBookies];
        bookieStatsProviders = new StatsProvider[numberOfBookies];
        bsConfs = new ServerConfiguration[numberOfBookies];

        for (int i = 0; i < numberOfBookies; i++) {

            File bkDataDir = isNotBlank(bkDataDirName)
                    ? Files.createDirectories(Paths.get(bkDataDirName + i)).toFile()
                    : createTempDirectory("bk" + i + "test");

            if (this.clearOldData) {
                log.info().attr("path", bkDataDir.getAbsolutePath()).log("Wiping Bookie data directory");
                cleanDirectory(bkDataDir);
            }

            // The bookie identity is independent of the listening port.
            int bookiePort = bookieBasePort == 0 ? 0 : bookieBasePort + i;
            checkArgument(bookiePort <= 65535, "Bookie port out of range: %s", bookiePort);
            String bookieId = "bk" + i + "test";
            // Ensure registration Z-nodes are cleared when standalone service is restarted ungracefully
            deleteBookieRegistrationZnode(
                    String.format("/ledgers/available/%s:%d", baseConf.getAdvertisedAddress(), bookiePort));
            deleteBookieRegistrationZnode(String.format("/ledgers/available/%s", bookieId));

            bsConfs[i] = new ServerConfiguration(baseConf);
            // override settings
            bsConfs[i].setBookiePort(bookiePort);
            bsConfs[i].setBookieId(bookieId);
            String zkServers = "127.0.0.1:" + zkPort;
            String metadataServiceUriStr = "zk://" + zkServers + "/ledgers";

            // zookeeper servers
            bsConfs[i].setProperty("metadataServiceUri", metadataServiceUriStr);
            bsConfs[i].setJournalDirName(bkDataDir.getPath());
            bsConfs[i].setLedgerDirNames(new String[] { bkDataDir.getPath() });
            bsConfs[i].setAllocatorPoolingPolicy(PoolingPolicy.UnpooledHeap);
            bsConfs[i].setAllowEphemeralPorts(true);

            startBK(i);
        }
    }

    private void deleteBookieRegistrationZnode(String registrationZnode) throws InterruptedException, KeeperException {
        if (zkc.exists(registrationZnode, null) != null) {
            try {
                zkc.delete(registrationZnode, -1);
            } catch (NoNodeException nne) {
                // Ignore if z-node was just expired
            }
        }
    }

    public void runStreamStorage(CompositeConfiguration conf) throws Exception {
        String zkServers = "127.0.0.1:" + zkPort;
        String metadataServiceUriStr = "zk://" + zkServers + "/ledgers";
        URI metadataServiceUri = URI.create(metadataServiceUriStr);

        // zookeeper servers
        conf.setProperty("metadataServiceUri", metadataServiceUriStr);
        // dlog settings
        conf.setProperty("dlog.bkcEnsembleSize", 1);
        conf.setProperty("dlog.bkcWriteQuorumSize", 1);
        conf.setProperty("dlog.bkcAckQuorumSize", 1);
        // stream storage port
        conf.setProperty("storageserver.grpc.port", streamStoragePort);

        // Temporary ensembles must not share a RocksDB range store.
        String rangeStoreDir = isNotBlank(bkDataDirName)
                ? bkDataDirName + "/ranges/data" : createTempDirectory("bk-ranges").getPath();
        conf.setProperty("storage.range.store.dirs", rangeStoreDir);

        // initialize the stream storage metadata
        ClusterInitializer initializer = new ZkClusterInitializer(zkServers);
        initializer.initializeCluster(metadataServiceUri, 2);

        // load the stream storage component
        ServerConfiguration serverConf = new ServerConfiguration();
        serverConf.loadConf(conf);
        BookieConfiguration bkConf = new BookieConfiguration(serverConf);

        this.streamStorage = new StreamStorageLifecycleComponent(bkConf, NullStatsLogger.INSTANCE);
        this.streamStorage.start();
        log.info().attr("port", streamStoragePort).attr("rangeStoreDir", rangeStoreDir)
                .log("Looking up the default Stream Storage namespace");
        initializeDefaultNamespace();
    }

    private void initializeDefaultNamespace() throws Exception {
        try (StorageAdminClient admin = StorageClientBuilder.newBuilder()
             .withSettings(StorageClientSettings.newBuilder()
                 .serviceUri("bk://localhost:" + streamStoragePort)
                 .backoffPolicy(Backoff.Jitter.of(
                     Type.EXPONENTIAL,
                     1000,
                     10000,
                     30
                 ))
                 .build())
            .buildAdmin()) {

            try {
                NamespaceProperties ns = FutureUtils.result(admin.getNamespace("default"));
                log.info().attr("service", ns).log("'default' namespace for table service");
            } catch (NamespaceNotFoundException nnfe) {
                log.info("Creating default namespace");
                try {
                    NamespaceConfiguration nsConf = new NamespaceConfiguration();
                    nsConf.setDefaultStreamConf().copyFrom(DEFAULT_STREAM_CONF);
                    NamespaceProperties ns =
                        FutureUtils.result(admin.createNamespace("default", nsConf));
                    log.info().attr("n", ns).log("Successfully created 'default' namespace :\n");
                } catch (NamespaceExistsException nee) {
                    // namespace already exists
                    log.warn("Namespace 'default' already existed.");
                }
            }
        }
    }

    @SuppressWarnings("deprecation")
    public void start(boolean enableStreamStorage) throws  Exception {
        log.debug("Local ZK/BK starting ...");
        ServerConfiguration conf = new ServerConfiguration();
        // Use minimal configuration requiring less memory for unit tests
        conf.setLedgerStorageClass(DbLedgerStorage.class.getName());
        conf.setProperty("dbStorage_writeCacheMaxSizeMb", 2);
        conf.setProperty("dbStorage_readAheadCacheMaxSizeMb", 1);
        conf.setProperty("dbStorage_rocksDB_writeBufferSizeMB", 1);
        conf.setProperty("dbStorage_rocksDB_blockCacheSize", 1024 * 1024);
        conf.setFlushInterval(60000);
        conf.setJournalSyncData(false);
        conf.setProperty("journalMaxGroupWaitMSec", 0L);
        conf.setAllowLoopback(true);
        conf.setGcWaitTime(60000);
        conf.setNumAddWorkerThreads(0);
        conf.setNumReadWorkerThreads(0);
        conf.setNumHighPriorityWorkerThreads(0);
        conf.setNumJournalCallbackThreads(0);
        conf.setServerNumIOThreads(1);
        conf.setNumLongPollWorkerThreads(1);
        conf.setAllocatorPoolingPolicy(PoolingPolicy.UnpooledHeap);

        runZookeeper(1000);
        initializeZookeper();
        runBookies(conf);

        if (enableStreamStorage) {
            runStreamStorage(new CompositeConfiguration());
        }
    }

    public void start() throws Exception {
        start(false);
    }

    public void startStandalone() throws Exception {
        startStandalone(new ServerConfiguration(), false);
    }

    public void startStandalone(ServerConfiguration conf, boolean enableStreamStorage) throws Exception {
        log.debug("Local ZK/BK starting ...");
        conf.setAdvertisedAddress(advertisedAddress);
        // This is an embedded, localhost-only ensemble (advertised address is a loopback address), so
        // loopback binding must be permitted. BookKeeper forbids binding to a loopback address unless
        // allowLoopback is set. Mirror the start(boolean) path, which sets this for the same reason.
        conf.setAllowLoopback(true);

        runZookeeper(1000);
        initializeZookeper();
        runBookies(conf);
        if (enableStreamStorage) {
            runStreamStorage(new CompositeConfiguration());
        }
    }

    public void stopBK(int i) {
        // Both slots are null for a bookie whose start failed; startBK(i) already tore that attempt down.
        try {
            if (bookieComponents[i] != null) {
                bookieComponents[i].close();
            }
        } finally {
            if (bookieStatsProviders[i] != null) {
                bookieStatsProviders[i].stop();
            }
        }
    }

    public void stopBK() {
        log.debug("Local ZK/BK stopping ...");
        for (int i = 0; i < bookieComponents.length; i++) {
            stopBK(i);
        }
    }

    /**
     * Starts bookie {@code i} around a stats provider of its own. With Pulsar's provider that is a private
     * Prometheus registry, so a bookie running in the broker's JVM (standalone) stays out of the registry the
     * broker's /metrics reads. {@code EmbeddedServer} neither starts nor stops an injected provider, so the
     * provider is started here and stopped in {@link #stopBK(int)}.
     */
    public void startBK(int i) throws Exception {
        File bkDataDir = new File(bsConfs[i].getLedgerDirNames()[0]);
        // A failed (re)start must not leave the slot pointing at a bookie that stop() would close again.
        bookieComponents[i] = null;
        bookieStatsProviders[i] = null;

        RunningBookie bookie;
        try {
            bookie = startBookie(bsConfs[i]);
        } catch (BookieException.InvalidCookieException ice) {
            log.warn().attr("bookie", i).exception(ice).log("Invalid cookie found for bookie");

            // InvalidCookieException can happen if the machine IP has changed
            // Since we are running here a local bookie that is always accessed
            // from localhost, we can ignore the error
            for (String path : zkc.getChildren("/ledgers/cookies", false)) {
                log.info().attr("node", "/ledgers/cookies/" + path).log("deleting zk node");
                zkc.delete("/ledgers/cookies/" + path, -1);
            }

            // Also clean the on-disk directory and cookie,
            // cookie validation fails on non-empty dirs
            // even if the cookie file is deleted
            log.info().attr("directory", bkDataDir).log("Recursively deleting data directory");
            FileUtils.deleteDirectory(bkDataDir);

            bookie = startBookie(bsConfs[i]);
        }
        bookieComponents[i] = bookie.server();
        bookieStatsProviders[i] = bookie.statsProvider();

        log.info()
                .attr("bk", i)
                .attr("port", bsConfs[i].getBookiePort())
                .attr("directory", bkDataDir.getAbsolutePath())
                .log("Local BK started");
    }

    private record RunningBookie(LifecycleComponentStack server, StatsProvider statsProvider) {
    }

    /**
     * Builds and starts a bookie around a provider of its own. The provider is fresh for every attempt: the
     * first build already bound gauges (ledger directory usage, writable directory counts) to the components it
     * created, and the stats logger keeps the first registration, so the cookie retry must not reuse it. On
     * failure the built bookie is closed and the provider stopped before the exception is rethrown. That
     * includes a provider whose own start failed part way, which may already have bound its endpoint.
     */
    private static RunningBookie startBookie(ServerConfiguration conf) throws Exception {
        StatsProvider statsProvider = BookieStatsProviders.create(conf);
        LifecycleComponentStack server = null;
        try {
            statsProvider.start(conf);
            server = BookieStatsProviders.buildBookieServer(conf, statsProvider);
            server.start();
            return new RunningBookie(server, statsProvider);
        } catch (Exception e) {
            try {
                if (server != null) {
                    server.close();
                }
            } catch (Exception closeException) {
                e.addSuppressed(closeException);
            } finally {
                statsProvider.stop();
            }
            throw e;
        }
    }

    public void startBK() throws Exception {
        for (int i = 0; i < numberOfBookies; i++) {
            startBK(i);
        }
    }

    public void stop() throws Exception {
        if (null != streamStorage) {
            log.debug("Local bk stream storage stopping ...");
            try {
                streamStorage.close();
            } catch (Exception e) {
                log.warn().exception(e).log("failed to shutdown stream storage");
            }
        }

        log.debug("Local ZK/BK stopping ...");
        if (bookieComponents != null) {
            for (int i = 0; i < bookieComponents.length; i++) {
                try {
                    stopBK(i);
                } catch (Exception e) {
                    log.warn().exception(e).log("failed to shutdown bookie");
                }
            }
        }

        if (zkc != null) {
            try {
                zkc.close();
            } catch (Exception e) {
                log.warn().exception(e).log("failed to close zk client");
            }
        }
        if (zks != null) {
            try {
                zks.shutdown();
            } catch (Exception e) {
                log.warn().exception(e).log("failed to shutdown zk server");
            }
        }
        if (serverFactory != null) {
            try {
                serverFactory.shutdown();
            } catch (Exception e) {
                log.warn().exception(e).log("failed to shutdown zk server factory");
            }
        }

        if (zkDataCleanupManager != null) {
            zkDataCleanupManager.shutdown();
        }
        log.debug("Local ZK/BK stopped");
        for (File managedDir : temporaryDirectories) {
            log.info().attr("directory", managedDir).log("deleting test directory");
            deleteTemporaryDirectory(managedDir);
        }
        temporaryDirectories.clear();
    }

    /**
     * Closing the stream storage does not wait for its range stores, and each store deletes its own files when it
     * closes. A delete that overlaps with that can fail, so it is retried before the directory is given up.
     */
    private void deleteTemporaryDirectory(File directory) {
        for (int attempt = 1; ; attempt++) {
            try {
                deleteDirectory(directory);
                return;
            } catch (Exception e) {
                if (attempt == MAX_DELETE_ATTEMPTS || !sleepBeforeNextDelete()) {
                    log.warn().attr("directory", directory).exception(e).log("failed to delete test directory");
                    return;
                }
            }
        }
    }

    private static boolean sleepBeforeNextDelete() {
        try {
            Thread.sleep(DELETE_RETRY_DELAY_MS);
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    @VisibleForTesting
    void deleteDirectory(File directory) throws IOException {
        FileUtils.deleteDirectory(directory);
    }

    /* Watching SyncConnected event from ZooKeeper */
    public static class ZKConnectionWatcher implements Watcher {
        private final CountDownLatch clientConnectLatch = new CountDownLatch(1);

        @Override
        public void process(WatchedEvent event) {
            if (event.getState() == KeeperState.SyncConnected) {
                clientConnectLatch.countDown();
            }
        }

        // Waiting for the SyncConnected event from the ZooKeeper server
        public void waitForConnection() throws IOException {
            try {
                if (!clientConnectLatch.await(zkSessionTimeOut, TimeUnit.MILLISECONDS)) {
                    throw new IOException("Couldn't connect to zookeeper server");
                }
            } catch (InterruptedException e) {
                throw new IOException("Interrupted when connecting to zookeeper server", e);
            }
        }
    }

    public static boolean waitForServerUp(String hp, long timeout) {
        long start = System.currentTimeMillis();
        String[] split = hp.split(":");
        String host = split[0];
        int port = Integer.parseInt(split[1]);
        while (true) {
            try {
                Socket sock = new Socket(host, port);
                BufferedReader reader = null;
                try {
                    OutputStream outstream = sock.getOutputStream();
                    outstream.write("stat".getBytes());
                    outstream.flush();

                    reader = new BufferedReader(new InputStreamReader(sock.getInputStream()));
                    String line = reader.readLine();
                    if (line != null && line.startsWith("Zookeeper version:")) {
                        log.info("Server UP");
                        return true;
                    }
                } finally {
                    sock.close();
                    if (reader != null) {
                        reader.close();
                    }
                }
            } catch (IOException e) {
                // ignore as this is expected
                log.info().attr("hostPort", hp).exceptionMessage(e).log("server not up");
            }

            if (System.currentTimeMillis() > start + timeout) {
                break;
            }
            try {
                Thread.sleep(250);
            } catch (InterruptedException e) {
                // ignore
            }
        }
        return false;
    }

    public ZooKeeper getZkClient() {
        return zkc;
    }

    public ZooKeeperServer getZkServer() {
        return zks;
    }

    /**
     * just for testing, avoid direct access to the bookie to start/stop etc.
     * @return bookies
     */
    public BookieServer[] getBookies() {
        BookieServer[] bookies = new BookieServer[bookieComponents.length];
        int i = 0;
        for (LifecycleComponentStack stack: bookieComponents) {
            for (int numComp = 0; numComp < stack.getNumComponents(); numComp++) {
                LifecycleComponent subcomp = stack.getComponent(numComp);
                if (subcomp instanceof BookieService) {
                    BookieService svc = (BookieService) subcomp;
                    bookies[i] = svc.getServer();
                    break;
                }
            }
            i++;
        }
        return bookies;
    }

    public int getZookeeperPort() {
        return zkPort;
    }
}
