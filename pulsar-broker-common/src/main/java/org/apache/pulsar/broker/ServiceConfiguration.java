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

import com.google.common.collect.Lists;
import com.google.common.collect.Range;
import com.google.common.collect.Sets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.Setter;
import lombok.ToString;
import org.apache.bookkeeper.client.api.DigestType;
import org.apache.bookkeeper.util.BookKeeperConstants;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.broker.authorization.PulsarAuthorizationProvider;
import org.apache.pulsar.broker.tls.TlsFactorySupport;
import org.apache.pulsar.common.configuration.Category;
import org.apache.pulsar.common.configuration.FieldContext;
import org.apache.pulsar.common.configuration.PulsarConfiguration;
import org.apache.pulsar.common.nar.NarClassLoader;
import org.apache.pulsar.common.policies.data.BacklogQuota;
import org.apache.pulsar.common.policies.data.InactiveTopicDeleteMode;
import org.apache.pulsar.common.policies.data.OffloadedReadPriority;
import org.apache.pulsar.common.policies.data.SchemaCompatibilityStrategy;
import org.apache.pulsar.common.policies.data.TopicType;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.sasl.SaslConstants;
import org.apache.pulsar.common.tls.TlsClientAuthMode;
import org.apache.pulsar.common.topics.TopicsPattern;
import org.apache.pulsar.common.util.DirectMemoryUtils;
import org.apache.pulsar.metadata.api.MetadataStoreFactory;
import org.apache.pulsar.metadata.impl.ZKMetadataStore;

/**
 * Pulsar service configuration object.
 */
@Getter
@Setter
@ToString
public class ServiceConfiguration implements PulsarConfiguration {

    /**
     * Default name of the internal advertised listener used for broker-to-broker communication
     * within a Pulsar cluster.
     */
    public static final String DEFAULT_INTERNAL_LISTENER_NAME = "internal";
    public static final int DEFAULT_NUMBER_OF_NAMESPACE_BUNDLES = 32;
    public static final int DEFAULT_NUMBER_OF_SYSTEM_NAMESPACE_BUNDLES = 64;
    public static final int DEFAULT_RESOURCE_USAGE_PUBLISH_INTERVAL_SECS = 60;

    public static final int DEFAULT_DRAIN_POLL_INITIAL_SECONDS = 2;
    public static final int DEFAULT_DRAIN_POLL_MAX_SECONDS = 900;

    @Category
    private static final String CATEGORY_SERVER = "Server";
    @Category
    private static final String CATEGORY_PROTOCOLS = "Protocols";
    @Category
    private static final String CATEGORY_STORAGE_BK = "Storage (BookKeeper)";
    @Category
    private static final String CATEGORY_STORAGE_ML = "Storage (Managed Ledger)";
    @Category
    private static final String CATEGORY_STORAGE_OFFLOADING = "Storage (Ledger Offloading)";
    @Category
    private static final String CATEGORY_POLICIES = "Policies";
    @Category
    private static final String CATEGORY_WEBSOCKET = "WebSocket";
    @Category
    private static final String CATEGORY_SCHEMA = "Schema";
    @Category
    private static final String CATEGORY_METRICS = "Metrics";
    @Category
    private static final String CATEGORY_REPLICATION = "Replication";
    @Category
    private static final String CATEGORY_LOAD_BALANCER = "Load Balancer";
    @Category
    private static final String CATEGORY_FUNCTIONS = "Functions";
    @Category
    private static final String CATEGORY_TLS = "TLS";
    @Category
    private static final String CATEGORY_KEYSTORE_TLS = "KeyStoreTLS";
    @Category
    private static final String CATEGORY_AUTHENTICATION = "Authentication";
    @Category
    private static final String CATEGORY_AUTHORIZATION = "Authorization";
    @Category
    private static final String CATEGORY_TOKEN_AUTH = "Token Authentication Provider";
    @Category
    private static final String CATEGORY_SASL_AUTH = "SASL Authentication Provider";
    @Category
    private static final String CATEGORY_HTTP = "HTTP";
    @Category
    private static final String CATEGORY_TRANSACTION = "Transaction";
    @Category
    private static final String CATEGORY_PACKAGES_MANAGEMENT = "Packages Management";
    @Category
    private static final String CATEGORY_PLUGIN = "Broker Plugin";

    private static final double MIN_ML_CACHE_EVICTION_FREQUENCY = 0.001;
    private static final double MAX_ML_CACHE_EVICTION_FREQUENCY = 1000.0;
    private static final long MAX_ML_CACHE_EVICTION_INTERVAL_MS = 1000000L;

    /***** --- pulsar configuration. --- ****/
    @FieldContext(
        category = CATEGORY_SERVER,
        required = false,
        deprecated = true,
        doc = "The Zookeeper quorum connection string (as a comma-separated list). Deprecated in favour of "
                + "metadataStoreUrl"
    )
    @Getter(AccessLevel.NONE)
    @Deprecated
    private String zookeeperServers;

    @FieldContext(
            category = CATEGORY_SERVER,
            required = false,
            doc = "The metadata store URL. \n"
                    + " Examples: \n"
                    + "  * zk:my-zk-1:2181,my-zk-2:2181,my-zk-3:2181\n"
                    + "  * my-zk-1:2181,my-zk-2:2181,my-zk-3:2181 (will default to ZooKeeper when the schema is not "
                    + "specified)\n"
                    + "  * zk:my-zk-1:2181,my-zk-2:2181,my-zk-3:2181/my-chroot-path (to add a ZK chroot path)\n"
    )
    private String metadataStoreUrl;

    @FieldContext(
        category = CATEGORY_SERVER,
        required = false,
        deprecated = true,
        doc = "Global Zookeeper quorum connection string (as a comma-separated list)."
            + " Deprecated in favor of using `configurationStoreServers`"
    )
    @Getter(AccessLevel.NONE)
    @Deprecated
    private String globalZookeeperServers;

    @FieldContext(
        category = CATEGORY_SERVER,
        required = false,
        deprecated = true,
        doc = "Configuration store connection string (as a comma-separated list). Deprecated in favor of "
                + "`configurationMetadataStoreUrl`"
    )
    @Getter(AccessLevel.NONE)
    @Deprecated
    private String configurationStoreServers;

    @FieldContext(
            category = CATEGORY_SERVER,
            required = false,
            doc = "The metadata store URL for the configuration data. If empty, we fall back to use metadataStoreUrl"
    )
    private String configurationMetadataStoreUrl;

    @FieldContext(
        category = CATEGORY_SERVER,
        doc = "Port for the Pulsar binary protocol of the internal listener."
            + " The same port number is used both for the local socket binding (with `bindAddress`)"
            + " and for the advertised URL (with `advertisedAddress`), so no entry in"
            + " `advertisedListeners` or `bindAddresses` is required for the internal listener."
            + " Default is 6650."
    )

    private Optional<Integer> brokerServicePort = Optional.of(6650);
    @FieldContext(
        category = CATEGORY_SERVER,
        doc = "Port for the Pulsar binary protocol TLS endpoint of the internal listener."
            + " Used both for the local socket binding and the advertised URL."
            + " By default TLS is disabled."
    )
    private Optional<Integer> brokerServicePortTls = Optional.empty();
    @FieldContext(
        category = CATEGORY_SERVER,
        doc = "Port for the HTTP admin/REST endpoint of the internal listener."
            + " Used both for the local socket binding and the advertised URL."
    )
    private Optional<Integer> webServicePort = Optional.of(8080);
    @FieldContext(
        category = CATEGORY_SERVER,
        doc = "Port for the HTTPS admin/REST endpoint of the internal listener."
            + " Used both for the local socket binding and the advertised URL."
            + " By default TLS is disabled."
    )
    private Optional<Integer> webServicePortTls = Optional.empty();

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "Specify the TLS provider for the web service: SunJSSE, Conscrypt and etc.\n"
                    + "This names a JSSE (SSLContext) security provider for the Jetty-based web service, which has\n"
                    + "no native TLS engine, so Netty engine values (JDK, OPENSSL, OPENSSL_REFCNT) are not valid\n"
                    + "provider names here. Leave unset (the default) to use Conscrypt when it is available on\n"
                    + "this platform, else the JVM's default provider; a configured name is pinned and startup\n"
                    + "fails if it cannot be resolved. Conscrypt ships native libraries for x86_64 and, since\n"
                    + "2.6.1, aarch64 — but not for every platform, which is why the default falls back instead of\n"
                    + "failing where it cannot load; pinning it explicitly there does fail."
    )
    private String webServiceTlsProvider = "";

    @FieldContext(
            category = CATEGORY_TLS,
            doc = "Specify the tls protocols the proxy's web service will use to negotiate during TLS Handshake.\n\n"
                    + "Example:- [TLSv1.3, TLSv1.2]"
    )
    private Set<String> webServiceTlsProtocols = new TreeSet<>();

    @FieldContext(
            category = CATEGORY_TLS,
            doc = "Specify the tls cipher the proxy's web service will use to negotiate during TLS Handshake.\n\n"
                    + "Example:- [TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256]"
    )
    private Set<String> webServiceTlsCiphers = new TreeSet<>();

    @FieldContext(
            category = CATEGORY_TLS,
            doc = "TLS key exchange groups (a comma-separated list, in preference order) that"
                    + " the broker's web service offers and accepts"
                    + " (falls back to tlsNamedGroups when empty)"
                    + " during the TLS handshake. Empty (the default) keeps the TLS engine defaults, which prefer"
                    + " the post-quantum hybrid X25519MLKEM768 on the OpenSSL engine, Conscrypt and recent JDKs."
                    + " Listing only post-quantum groups (for example X25519MLKEM768) requires post-quantum key"
                    + " exchange and rejects peers that do not support it: these groups exist only in TLS 1.3, so only"
                    + " TLS 1.3 is then enabled, and it is a configuration error to also enable an older version"
                    + " with the matching TLS protocols setting. Groups the TLS engine does not support are skipped"
                    + " with a warning.\n\n"
                    + "Example:- [X25519MLKEM768, x25519, secp256r1]"
    )
    private List<String> webServiceTlsNamedGroups = new ArrayList<>();

    @FieldContext(
        category = CATEGORY_SERVER,
        doc = "Local network interface IP for the internal listener's port bindings."
            + " Use a specific local IP to bind to a single interface, or `0.0.0.0` to bind on all"
            + " interfaces. Default is `0.0.0.0`."
    )
    private String bindAddress = "0.0.0.0";

    @FieldContext(
        category = CATEGORY_SERVER,
        doc = "Hostname or IP advertised to clients for the internal listener."
            + " Combined with the *Port properties it forms the internal listener's advertised URLs"
            + " (e.g. `pulsar://<advertisedAddress>:<brokerServicePort>`)."
            + " If not set, defaults to `InetAddress.getLocalHost().getCanonicalHostName()`."
    )
    private String advertisedAddress;

    @FieldContext(category = CATEGORY_SERVER,
            doc = "Declares additional advertised listeners — typically external listeners that"
                    + " complement the internal one.\n"
                    + " Format: comma-separated `<listener_name>:<scheme>://<host>:<port>` entries."
                    + " Supported schemes: `pulsar`, `pulsar+ssl`, `http`, `https`."
                    + " A listener name may be repeated to declare multiple schemes for the same listener.\n"
                    + " The internal listener is auto-configured from `advertisedAddress` plus the *Port"
                    + " properties (`brokerServicePort` / `brokerServicePortTls` / `webServicePort` /"
                    + " `webServicePortTls`) so it does not need an entry here. URLs declared here under"
                    + " `internalListenerName` do override that auto-configured listener, but this is"
                    + " not recommended because it can route cluster-internal traffic through an external"
                    + " endpoint (for example, an external load balancer).\n"
                    + " Legacy fallback: when `internalListenerName` is left blank, the first listener"
                    + " parsed from this property is used as the internal listener (so in that case its"
                    + " entry here is required).")
    private String advertisedListeners;

    @FieldContext(category = CATEGORY_SERVER,
            doc = "Name of the listener used for cluster-internal broker-to-broker communication"
                    + " (lookup redirects, admin forwarding to owner or leader broker). Defaults to"
                    + " `internal`.\n"
                    + " When set (the default), the internal listener is auto-configured from"
                    + " `advertisedAddress` plus the *Port properties. The internal listener must"
                    + " advertise addresses reachable from other brokers in the same cluster; avoid"
                    + " overriding its URLs in `advertisedListeners` to point at an external load"
                    + " balancer because that would route cluster-internal traffic outside the cluster."
                    + " For external clients, declare a separate non-internal listener in"
                    + " `advertisedListeners` instead. The default name `internal` also keeps the"
                    + " port-derived internal listener distinct from any user-declared listener names.\n"
                    + " Setting this to an empty string restores the legacy fallback: the first listener"
                    + " parsed from `advertisedListeners` is used as the internal listener.")
    private String internalListenerName = DEFAULT_INTERNAL_LISTENER_NAME;

    @FieldContext(category = CATEGORY_SERVER,
            doc = "Per-listener socket bindings.\n"
                    + " The internal listener's bindings are derived automatically from `bindAddress`"
                    + " plus the port properties (`brokerServicePort` / `brokerServicePortTls` /"
                    + " `webServicePort` / `webServicePortTls`) and do not need to be repeated here.\n"
                    + " PIP-95 smart listener selection routes a connection to the listener whose port"
                    + " it arrived on. For the Pulsar binary protocol (`pulsar` / `pulsar+ssl`) this is"
                    + " optional — clients can also pass an explicit `listenerName`. For the HTTP/HTTPS"
                    + " Admin API (`http` / `https`) it is the only routing mechanism, so every"
                    + " HTTP/HTTPS advertised listener reachable from outside the cluster needs a"
                    + " dedicated entry here on a unique port. This lets a layer-4 TCP load balancer"
                    + " serve the Admin API directly per listener, without an HTTP reverse proxy.\n"
                    + " Format: comma-separated `<listener_name>:<scheme>://<ip>:<port>` entries."
                    + " Supported schemes: `pulsar`, `pulsar+ssl`, `http`, `https`."
                    + " The `<ip>` part selects which local network interface the port binds to:"
                    + " use a specific local IP, or `0.0.0.0` to bind on all interfaces."
                    + " A local hostname is also accepted but not recommended.\n"
                    + " Each `ip:port` may be bound by exactly one (listener, scheme) pair. An entry"
                    + " that exactly matches the auto-derived internal-listener binding is tolerated;"
                    + " assigning the same `ip:port` to a different listener or scheme fails validation.\n"
                    + " Port `0` (OS-assigned ephemeral port) is supported only for the internal listener.")
    private String bindAddresses;

    @FieldContext(category = CATEGORY_SERVER,
            doc = "Enable or disable the proxy protocol."
                    + " If true, the real IP addresses of consumers and producers can be obtained"
                    + " when getting topic statistics data.")
    private boolean haProxyProtocolEnabled;

    @FieldContext(category = CATEGORY_SERVER,
            doc = "Enable or disable the use of HA proxy protocol for resolving the client IP for http/https "
                    + "requests. Default is false.")
    private boolean webServiceHaProxyProtocolEnabled = false;

    @FieldContext(category = CATEGORY_SERVER, doc =
            "Trust X-Forwarded-For header for resolving the client IP for http/https requests.\n"
                    + "Default is false.")
    private boolean webServiceTrustXForwardedFor = false;

    @FieldContext(category = CATEGORY_SERVER, doc =
            "Add detailed client/remote and server/local addresses and ports to http/https request logging.\n"
                    + "Defaults to true when either webServiceHaProxyProtocolEnabled or webServiceTrustXForwardedFor "
                    + "is enabled.")
    private Boolean webServiceLogDetailedAddresses;

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "Number of threads to use for Netty Acceptor."
                    + " Default is set to `1`"
    )
    private int numAcceptorThreads = 1;

    @FieldContext(
        category = CATEGORY_SERVER,
        doc = "Number of threads to use for Netty IO."
            + " Default is set to half the available processors, but no fewer than 8 unless that exceeds twice the"
            + " available processors: `Math.min(2 * n, Math.max(8, n / 2))` for n available processors."
            + " Increase it when the busiest pulsar-io thread stays busy and consumers' backlogs grow"
    )
    private int numIOThreads = defaultNumIOThreads(Runtime.getRuntime().availableProcessors());

    /**
     * The default number of Netty IO threads for the given number of available processors: half of them, but no fewer
     * than 8 unless that exceeds twice the processors. Fewer, busier event loops batch more work per wakeup and
     * system call, and the threads that hand work over to them, such as a managed ledger's, wake them less often.
     */
    static int defaultNumIOThreads(int availableProcessors) {
        return Math.min(2 * availableProcessors, Math.max(8, availableProcessors / 2));
    }

    @FieldContext(
        category = CATEGORY_SERVER,
        doc = "Number of threads to use for orderedExecutor."
            + " The ordered executor is used to operate with zookeeper, such as init zookeeper client,"
            + " get namespace policies from zookeeper etc. It also used to split bundle. Default is 8"
    )
    private int numOrderedExecutorThreads = 8;

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "Number of threads to use for HTTP requests processing"
                + " Default is set to `2 * Runtime.getRuntime().availableProcessors()`"
        )
    // Use at least 8 threads to avoid having Jetty go into threads starving and
    // having the possibility of getting into a deadlock where a Jetty thread is
    // waiting for another HTTP call to complete in same thread.
    private int numHttpServerThreads = Math.max(8, 2 * Runtime.getRuntime().availableProcessors());

    @FieldContext(
        category = CATEGORY_SERVER,
        doc = "Number of threads to use for pulsar broker service."
            + " The executor in thread pool will do basic broker operation like load/unload bundle,"
            + " update managedLedgerConfig, update topic/subscription/replicator message dispatch rate,"
            + " do leader election etc. Default is set to 20 "
    )
    private int numExecutorThreadPoolSize = Runtime.getRuntime().availableProcessors();

    @FieldContext(
        category = CATEGORY_SERVER,
        deprecated = true,
        doc = "Deprecated. This setting has no effect and is retained for compatibility."
    )
    @Deprecated
    private int numCacheExecutorThreadPoolSize = 10;

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "Option to enable busy-wait settings. Default is false. "
                    + "WARNING: This option will enable spin-waiting on executors and IO threads in order "
                    + "to reduce latency during context switches. The spinning will consume 100% CPU even "
                    + "when the broker is not doing any work. It is recommended to reduce the number of IO threads "
                    + "and BK client threads to only have few CPU cores busy."
    )
    private boolean enableBusyWait = false;

    @FieldContext(category = CATEGORY_SERVER, doc = "Max concurrent web requests")
    private int maxConcurrentHttpRequests = 1024;

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "Capacity for thread pool queue in the HTTP server"
                    + " Default is set to 8192."
    )
    private int httpServerThreadPoolQueueSize = 8192;

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "Capacity for accept queue in the HTTP server"
                    + " Default is set to 8192."
    )
    private int httpServerAcceptQueueSize = 8192;

    @FieldContext(
            category = CATEGORY_HTTP,
            doc = "Idle timeout for HTTP server connections in milliseconds."
    )
    private int httpServerIdleTimeout = 30 * 1000;

    @FieldContext(category = CATEGORY_SERVER, doc = "Maximum number of inbound http connections. "
            + "(0 to disable limiting)")
    private int maxHttpServerConnections = 2048;

    @FieldContext(category = CATEGORY_SERVER, doc =
            "Gzip compression is enabled by default. Specific paths can be excluded from compression.\n"
                    + "There are 2 syntaxes supported, Servlet url-pattern based, and Regex based.\n"
                    + "If the spec starts with '^' the spec is assumed to be a regex based path spec and will match "
                    + "with normal Java regex rules.\n"
                    + "If the spec starts with '/' then spec is assumed to be a Servlet url-pattern rules path spec "
                    + "for either an exact match or prefix based match.\n"
                    + "If the spec starts with '*.' then spec is assumed to be a Servlet url-pattern rules path spec "
                    + "for a suffix based match.\n"
                    + "All other syntaxes are unsupported.\n"
                    + "Disable all compression with ^.* or ^.*$")
    private List<String> httpServerGzipCompressionExcludedPaths = new ArrayList<>();

    @FieldContext(category = CATEGORY_SERVER, doc = "Whether to enable the delayed delivery for messages.")
    private boolean delayedDeliveryEnabled = true;

    @FieldContext(category = CATEGORY_SERVER, doc = """
            Class name of the delayed delivery tracker factory.
            The org.apache.pulsar.broker.delayed.BucketDelayedDeliveryTrackerFactory uses buckets
            only for durable subscriptions. Non-durable subscriptions keep the entire delayed message
            index in memory, so a large backlog can increase broker heap usage.
            """)
    private String delayedDeliveryTrackerFactoryClassName = "org.apache.pulsar.broker.delayed"
            + ".InMemoryDelayedDeliveryTrackerFactory";

    @FieldContext(category = CATEGORY_SERVER, doc = "Control the tick time for when retrying on delayed delivery, "
            + "affecting the accuracy of the delivery time compared to the scheduled time. Default is 1 second. "
            + "Note that this time is used to configure the HashedWheelTimer's tick time.")
    private long delayedDeliveryTickTimeMillis = 1000;

    @FieldContext(category = CATEGORY_SERVER, doc = "Whether the deliverAt time is strictly followed. "
            + "When false (default), messages may be sent to consumers before the deliverAt time by as much "
            + "as the tickTimeMillis. This can reduce the overhead on the broker of maintaining the delayed index "
            + "for a potentially very short time period. When true, messages will not be sent to consumer until the "
            + "deliverAt time has passed, and they may be as late as the deliverAt time plus the tickTimeMillis for "
            + "the topic plus the delayedDeliveryTickTimeMillis.")
    private boolean isDelayedDeliveryDeliverAtTimeStrict = false;

    @FieldContext(category = CATEGORY_SERVER, doc = """
            The delayed message index bucket min index count. When the index count of the current bucket is more than \
            this value and all message indexes of current ledger have already been added to the tracker \
            we will seal the bucket.""")
    private long delayedDeliveryMinIndexCountPerBucket = 50000;

    @FieldContext(category = CATEGORY_SERVER, doc = """
            The delayed message index time step(in seconds) in per bucket snapshot segment, \
            after reaching the max time step limitation, the snapshot segment will be cut off.""")
    private int delayedDeliveryMaxTimeStepPerBucketSnapshotSegmentSeconds = 300;

    @FieldContext(category = CATEGORY_SERVER, doc = """
            The max number of delayed message index in per bucket snapshot segment, -1 means no limitation, \
            after reaching the max number limitation, the snapshot segment will be cut off.""")
    private int delayedDeliveryMaxIndexesPerBucketSnapshotSegment = 5000;

    @FieldContext(category = CATEGORY_SERVER, doc = """
            The max number of delayed message index bucket, \
            after reaching the max buckets limitation, the adjacent buckets will be merged.\
            (disable with value -1)""")
    private int delayedDeliveryMaxNumBuckets = -1;

    @FieldContext(category = CATEGORY_SERVER, doc = "Allow the in-memory delayed delivery tracker "
            + "to pause cursor reads "
            + "after detecting ordered delivery times in a lookahead window. Default is false. "
            + "Enable only when applications guarantee non-decreasing delivery times for all messages on the broker, "
            + "including future publications. An immediate message must not follow a message scheduled in the future. "
            + "The broker cannot verify the delivery times of unread messages. "
            + "When disabled, the broker scans and tracks the delayed backlog, which can increase memory and read I/O. "
            + "Enabling this option restores the legacy fixed-delay read-pause behavior. Requires a broker restart.")
    private boolean delayedDeliveryAssumeOrderedDeliveryTimes = false;

    @FieldContext(category = CATEGORY_SERVER, doc = "Size of the lookahead window to use "
            + "when detecting if all the messages in the topic have a fixed delay for "
            + "InMemoryDelayedDeliveryTracker (the default DelayedDeliverTracker). "
            + "Default is 50,000. Setting the lookahead window to 0 will disable the "
            + "logic to handle fixed delays in messages in a different way. "
            + "A positive value only enables read pauses when delayedDeliveryAssumeOrderedDeliveryTimes is true.")
    private long delayedDeliveryFixedDelayDetectionLookahead = 50_000;

    @FieldContext(category = CATEGORY_SERVER, doc = """
            The max allowed delay for delayed delivery (in milliseconds). If the broker receives a message which \
            exceeds this max delay, then it will return an error to the producer. \
            The default value is 0 which means there is no limit on the max delivery delay.""")
    private long delayedDeliveryMaxDelayInMillis = 0;

    @FieldContext(category = CATEGORY_SERVER, doc = "Whether to enable the acknowledge of batch local index")
    private boolean acknowledgmentAtBatchIndexLevelEnabled = true;

    @FieldContext(
        category = CATEGORY_WEBSOCKET,
        doc = "Enable the WebSocket API service in broker"
    )
    private boolean webSocketServiceEnabled = false;

    @FieldContext(
        category = CATEGORY_WEBSOCKET,
        doc = "Flag indicates whether to run broker in standalone mode"
    )
    private boolean isRunningStandalone = false;

    @FieldContext(
        category = CATEGORY_SERVER,
        required = true,
        doc = "Name of the cluster to which this broker belongs to"
    )
    private String clusterName;

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "Defines how the broker will anonymize the role and originalAuthRole before logging. "
                    + "Possible values are: NONE (no anonymization), REDACTED (replaces with '[REDACTED]'), "
                    + "hash:SHA256 (hashes using SHA-256), and hash:MD5 (hashes using MD5). Default is NONE."
    )
    private String authenticationRoleLoggingAnonymizer = "NONE";

    @FieldContext(
        category = CATEGORY_SERVER,
        dynamic = true,
        doc = "The maximum number of tenants that each pulsar cluster can create."
                + "This configuration is not precise control, in a concurrent scenario, the threshold will be exceeded."
    )
    private int maxTenants = 0;

    @FieldContext(
        category = CATEGORY_SERVER,
        dynamic = true,
        doc = "Enable cluster's failure-domain which can distribute brokers into logical region"
    )
    private boolean failureDomainsEnabled = false;

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "Metadata store session timeout in milliseconds."
    )
    private long metadataStoreSessionTimeoutMillis = 30_000;

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "Metadata store operation timeout in seconds."
    )
    private int metadataStoreOperationTimeoutSeconds = 30;

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "Metadata store cache expiry time in seconds."
    )
    private int metadataStoreCacheExpirySeconds = 300;

    private static final String DEFAULT_EXTENDED_RESOURCES_CLASS_NAME =
            "org.apache.pulsar.broker.DefaultPulsarResourcesExtended";

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "The class name of the PulsarResourcesExtended implementation. "
                    + "This class must implement org.apache.pulsar.broker.PulsarResourcesExtended."
    )
    private String pulsarResourcesExtendedClassName = DEFAULT_EXTENDED_RESOURCES_CLASS_NAME;

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "Is metadata store read-only operations."
    )
    private boolean metadataStoreAllowReadOnlyOperations;

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "The number of threads used for serializing and deserializing data to and from the metadata store"
    )
    private int metadataStoreSerDesThreads = 1;

    @Deprecated
    @FieldContext(
        category = CATEGORY_SERVER,
        deprecated = true,
        doc = "ZooKeeper session timeout in milliseconds. "
                + "@deprecated - Use metadataStoreSessionTimeoutMillis instead."
    )
    private long zooKeeperSessionTimeoutMillis = -1;

    @Deprecated
    @FieldContext(
            category = CATEGORY_SERVER,
            deprecated = true,
            doc = "ZooKeeper operation timeout in seconds. "
                    + "@deprecated - Use metadataStoreOperationTimeoutSeconds instead."
        )
    private int zooKeeperOperationTimeoutSeconds = -1;

    @Deprecated
    @FieldContext(
            category = CATEGORY_SERVER,
            deprecated = true,
            doc = "ZooKeeper cache expiry time in seconds. "
                    + "@deprecated - Use metadataStoreCacheExpirySeconds instead."
        )
    private int zooKeeperCacheExpirySeconds = -1;

    @Deprecated
    @FieldContext(
            category = CATEGORY_SERVER,
            deprecated = true,
            doc = "Is zookeeper allow read-only operations."
    )
    private boolean zooKeeperAllowReadOnlyOperations;

    @FieldContext(
        category = CATEGORY_SERVER,
        dynamic = true,
        doc = "Time to wait for broker graceful shutdown. After this time elapses, the process will be killed"
    )
    private long brokerShutdownTimeoutMs = 60000;

    @FieldContext(
        category = CATEGORY_SERVER,
        dynamic = true,
        doc = "Flag to skip broker shutdown when broker handles Out of memory error."
                + " The flag does not stop the JVM exit of -Dpulsar.allocator.exit_on_oom=true, which bin/pulsar"
                + " sets. To keep the broker running after such an error, also add"
                + " -Dpulsar.allocator.exit_on_oom=false to PULSAR_EXTRA_OPTS."
    )
    private boolean skipBrokerShutdownOnOOM = false;

    @FieldContext(
            category = CATEGORY_SERVER,
            dynamic = true,
            doc = "Amount of seconds to timeout when loading a topic. In situations with many geo-replicated clusters, "
                    + "this may need raised."
    )
    private long topicLoadTimeoutSeconds = 60;

    @FieldContext(
            category = CATEGORY_SERVER,
            dynamic = true,
            doc = "Amount of seconds to timeout initializing the topic policies cache of a namespace (reading the "
                    + "namespace's __change_events system topic to the end). Topic loading waits for this "
                    + "initialization, so if the system-topic reader gets stuck (for example after __change_events is "
                    + "unloaded and the reconnected reader stops making progress), this bounds the wait: the broker "
                    + "fails the initialization, closes the stuck reader and clears the cached state so that loading "
                    + "the namespace's topics can be retried with a fresh reader instead of hanging until the broker "
                    + "is restarted. The same timeout bounds how long a topic policy update, or a topic deletion "
                    + "that deletes the topic's policies, waits for the reader to read its event back: when it "
                    + "expires, the operation fails and the broker replaces the stalled reader. The event that the "
                    + "operation wrote is not rolled back; it takes effect once the replacement reader has read it. "
                    + "Set to 0 or a negative value to disable the timeout (not recommended)."
    )
    private long topicPoliciesCacheInitTimeoutSeconds = 60;

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "Whether we should enable metadata operations batching"
    )
    private boolean metadataStoreBatchingEnabled = true;

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "Maximum delay to impose on batching grouping"
    )
    private int metadataStoreBatchingMaxDelayMillis = 5;

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "Maximum number of operations to include in a singular batch. With ZooKeeper 3.9.7 or later, a read"
                    + " batch larger than the multiRead.maxOps setting of the ZooKeeper server, which is 1000 by"
                    + " default, is rejected, and the broker splits and retries it. To avoid these extra requests,"
                    + " raise that setting first when raising this value."
    )
    private int metadataStoreBatchingMaxOperations = 1_000;

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "Maximum size of a batch"
    )
    private int metadataStoreBatchingMaxSizeKb = 128;

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "Configuration file path for local metadata store."
    )
    private String metadataStoreConfigPath = null;

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "Configuration file path for configuration metadata store."
    )
    private String configurationStoreConfigPath = null;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_SERVER,
            doc = "Event topic to sync metadata between separate pulsar "
                    + "clusters on different cloud platforms."
    )
    private String metadataSyncEventTopic = null;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_SERVER,
            doc = "Event topic to sync configuration-metadata between separate pulsar "
                    + "clusters on different cloud platforms."
    )
    private String configurationMetadataSyncEventTopic = null;

    @FieldContext(
            dynamic = true,
            doc = "Factory class-name to create topic with custom workflow"
        )
    private String topicFactoryClassName;

    @FieldContext(
        category = CATEGORY_POLICIES,
        doc = "Enable backlog quota check. Enforces actions on topic when the quota is reached"
    )
    private boolean backlogQuotaCheckEnabled = true;

    @FieldContext(
        dynamic = true,
        category = CATEGORY_POLICIES,
        doc = "Max capacity of the topic name cache. -1 means unlimited cache; 0 means broker will clear all cache"
                + " per maxSecondsToClearTopicNameCache, it does not mean broker will not cache TopicName."
    )
    private int topicNameCacheMaxCapacity = 100_000;

    @FieldContext(
        category = CATEGORY_POLICIES,
        doc = "A Specifies the minimum number of seconds that the topic name stays in memory, to avoid clear cache"
                + " frequently when there are too many topics are in use."
    )
    private int maxSecondsToClearTopicNameCache = 3600 * 2;

    @FieldContext(
            category = CATEGORY_POLICIES,
            doc = "Whether to enable precise time based backlog quota check. "
                  + "Enabling precise time based backlog quota check will cause broker to read first entry in backlog "
                  + "of the slowest cursor on a ledger which will mostly result in reading entry from BookKeeper's "
                  + "disk which can have negative impact on overall performance. "
                  + "Disabling precise time based backlog quota check will just use the timestamp indicating when a "
                  + "ledger was closed, which is of coarser granularity."
    )
    private boolean preciseTimeBasedBacklogQuotaCheck = false;

    @FieldContext(
        category = CATEGORY_POLICIES,
        minValue = 1,
        doc = "How often to check for topics that have reached the quota."
            + " It only takes effects when `backlogQuotaCheckEnabled` is true"
    )
    private int backlogQuotaCheckIntervalInSeconds = 60;

    @Deprecated
    @FieldContext(
        category = CATEGORY_POLICIES,
        doc = "@deprecated - Use backlogQuotaDefaultLimitBytes instead."
    )
    private double backlogQuotaDefaultLimitGB = -1;

    @FieldContext(
        category = CATEGORY_POLICIES,
        doc = "Default per-topic backlog quota limit by size, less than 0 means no limitation. default is -1."
                + " Increase it if you want to allow larger msg backlog"
    )
    private long backlogQuotaDefaultLimitBytes = -1;

    @FieldContext(
            category = CATEGORY_POLICIES,
            doc = "Default per-topic backlog quota limit by time in second, less than 0 means no limitation. "
                    + "default is -1. Increase it if you want to allow larger msg backlog"
    )
    private int backlogQuotaDefaultLimitSecond = -1;

    @FieldContext(
        category = CATEGORY_POLICIES,
        doc = "Default backlog quota retention policy. Default is producer_request_hold\n\n"
            + "'producer_request_hold' Policy which holds producer's send request until the"
            + "resource becomes available (or holding times out)\n"
            + "'producer_exception' Policy which throws javax.jms.ResourceAllocationException to the producer\n"
            + "'consumer_backlog_eviction' Policy which evicts the oldest message from the slowest consumer's backlog"
    )
    private BacklogQuota.RetentionPolicy backlogQuotaDefaultRetentionPolicy = BacklogQuota.RetentionPolicy
            .producer_request_hold;

    @FieldContext(
            category = CATEGORY_POLICIES,
            doc = "Default ttl for namespaces if ttl is not already configured at namespace policies. "
                    + "(disable default-ttl with value 0)"
        )
    private int ttlDurationDefaultInSeconds = 0;

    @FieldContext(
        category = CATEGORY_POLICIES,
        doc = "Additional system subscriptions that will be ignored by ttl check. "
                + "The cursor names are comma separated. Default is empty."
    )
    private Set<String> additionalSystemCursorNames = new TreeSet<>();

    @FieldContext(
        category = CATEGORY_POLICIES,
        dynamic = true,
        doc = "Enable the deletion of inactive topics.\n"
        + "If only enable this option, will not clean the metadata of partitioned topic."
    )
    private boolean brokerDeleteInactiveTopicsEnabled = true;
    @FieldContext(
            category = CATEGORY_POLICIES,
            dynamic = true,
            doc = "Metadata of inactive partitioned topic will not be automatically cleaned up by default.\n"
            + "Note 1: If `allowAutoTopicCreation` and this option are enabled at the same time,\n"
            + "it may appear that a partitioned topic has just been deleted but is automatically created as a "
            + "non-partitioned topic.\n"
            + "Note 2: Activating bidirectional geo-replication under global ZooKeeper configuration may lead to schema"
            + " remnants and abnormal topic-level policies.\n"
            + "Note 3: Activating bidirectional geo-replication under global configuration ZooKeeper may lead"
            + " to a consumption issue."
    )
    private boolean brokerDeleteInactivePartitionedTopicMetadataEnabled = false;
    @FieldContext(
        category = CATEGORY_POLICIES,
        minValue = 1,
        dynamic = true,
        doc = "How often to check for inactive topics"
    )
    private int brokerDeleteInactiveTopicsFrequencySeconds = 60;

    @FieldContext(
        category = CATEGORY_POLICIES,
        dynamic = true,
        doc = "Set the inactive topic delete mode. Default is delete_when_no_subscriptions\n"
        + "'delete_when_no_subscriptions' mode only delete the topic which has no subscriptions and no active "
        + "producers\n"
        + "'delete_when_subscriptions_caught_up' mode only delete the topic that all subscriptions has no "
        + "backlogs(caught up) and no active producers/consumers"
    )
    private InactiveTopicDeleteMode brokerDeleteInactiveTopicsMode = InactiveTopicDeleteMode.
            delete_when_no_subscriptions;

    @FieldContext(
        category = CATEGORY_POLICIES,
        dynamic = true,
        doc = "Max duration of topic inactivity in seconds, default is not present\n"
        + "If not present, 'brokerDeleteInactiveTopicsFrequencySeconds' will be used\n"
        + "Topics that are inactive for longer than this value will be deleted"
    )
    private Integer brokerDeleteInactiveTopicsMaxInactiveDurationSeconds = null;

    @FieldContext(
        category = CATEGORY_POLICIES,
        dynamic = true,
        doc = "Enable closing (unloading from broker memory) of inactive topics without deleting their data.\n"
        + "When a topic is deemed inactive (no producers and no subscriptions), the broker will close the topic\n"
        + "instance, releasing in-memory resources such as the managed ledger cache, subscription state, and\n"
        + "per-topic metrics. The topic data in BookKeeper is preserved; clients will transparently reload the\n"
        + "topic on the next produce/consume.\n"
        + "This option is mutually exclusive with 'brokerDeleteInactiveTopicsEnabled': only one of the two may\n"
        + "be enabled at a time. It also requires 'brokerDeleteInactiveTopicsMode' to be\n"
        + "'delete_when_no_subscriptions'; with 'delete_when_subscriptions_caught_up' a topic is inactive as\n"
        + "soon as its subscriptions are caught up even while consumers are connected, so closing it would only\n"
        + "disconnect those consumers and immediately reload the topic. The broker fails to start on either\n"
        + "unsupported combination.\n"
        + "While enabled, this broker-level setting takes precedence over any namespace- or topic-level\n"
        + "'inactive_topic_policies.deleteWhileInactive': inactive topics are closed, never deleted.\n"
        + "The inactivity detection reuses 'brokerDeleteInactiveTopicsMode',\n"
        + "'brokerDeleteInactiveTopicsFrequencySeconds', and\n"
        + "'brokerDeleteInactiveTopicsMaxInactiveDurationSeconds'."
    )
    private boolean brokerCloseInactiveTopicsEnabled = false;

    @FieldContext(
        category = CATEGORY_POLICIES,
        dynamic = true,
        doc = "Time in seconds that a persistent geo-replication replicator may stay idle before the broker"
                + " disconnects its replication producer. A replicator is eligible only when it has no backlog and"
                + " has not read entries for replication processing for longer than this threshold. Disconnecting"
                + " only releases the idle producer; the replicator and its cursor remain available, and the"
                + " producer is recreated automatically when new messages need to be replicated. Set this value to"
                + " 0 or a negative value to disable idle-replicator disconnection. The check runs with the"
                + " inactive-topic monitor, whose interval is brokerDeleteInactiveTopicsFrequencySeconds, and only"
                + " when brokerDeleteInactiveTopicsEnabled is true. The default is 86400 seconds (24 hours)."
    )
    private int brokerReplicationInactiveThresholdSeconds = 24 * 3600;

    @FieldContext(
            category = CATEGORY_POLICIES,
            dynamic = true,
            doc = "Allow forced deletion of tenants. Default is false."
    )
    private boolean forceDeleteTenantAllowed = false;

    @FieldContext(
            category = CATEGORY_POLICIES,
            dynamic = true,
            doc = "Allow forced deletion of namespaces. Default is false."
    )
    private boolean forceDeleteNamespaceAllowed = false;

    @FieldContext(
        category = CATEGORY_POLICIES,
        doc = "Max pending publish requests per connection to avoid keeping large number of pending "
                + "requests in memory. Default: 1000"
    )
    private int maxPendingPublishRequestsPerConnection = 1000;

    @FieldContext(
        category = CATEGORY_POLICIES,
        minValue = 1,
        doc = "How frequently to proactively check and purge expired messages"
    )
    private int messageExpiryCheckIntervalInMinutes = 5;
    @FieldContext(
        category = CATEGORY_POLICIES,
        doc = "How long to delay rewinding cursor and dispatching messages when active consumer is changed"
    )
    private int activeConsumerFailoverDelayTimeMillis = 1000;
    @FieldContext(
            category = CATEGORY_POLICIES,
            doc = "Enable consistent hashing for selecting the active consumer in partitioned "
                    + "topics with Failover subscription type. "
                    + "Supporting Java clients generate an internal instance id to keep same-name partitioned "
                    + "Failover consumers ordered in both modulo and consistent-hashing modes. "
                    + "Other clients should use distinct consumer names. "
                    + "For non-partitioned topics, consistent hashing is used by default."
    )
    private boolean activeConsumerFailoverConsistentHashing = false;
    @FieldContext(
            category = CATEGORY_POLICIES,
            doc = "Maximum time to spend while scanning a subscription to calculate the accurate backlog"
    )
    private long subscriptionBacklogScanMaxTimeMs = 1000 * 60 * 2L;
    @FieldContext(
            category = CATEGORY_POLICIES,
            doc = "Maximum number of entries to process while scanning a subscription to calculate the accurate backlog"
    )
    private long subscriptionBacklogScanMaxEntries = 10_000;
    @FieldContext(
        category = CATEGORY_POLICIES,
        doc = "How long to delete inactive subscriptions from last consuming."
            + " When it is 0, inactive subscriptions are not deleted automatically"
    )
    private int subscriptionExpirationTimeMinutes = 0;
    @FieldContext(
            category = CATEGORY_POLICIES,
            dynamic = true,
            doc = "Enable subscription message redelivery tracker to send redelivery "
                    + "count to consumer (default is enabled)"
        )
    private volatile boolean subscriptionRedeliveryTrackerEnabled = true;
    @FieldContext(
        category = CATEGORY_POLICIES,
        doc = "How frequently to proactively check and purge expired subscription"
    )
    private int subscriptionExpiryCheckIntervalInMinutes = 5;

    @FieldContext(
            category = CATEGORY_POLICIES,
            dynamic = true,
            doc = "Enable subscription types (default is all type enabled)"
    )
    private Set<String> subscriptionTypesEnabled =
            Sets.newHashSet("Exclusive", "Shared", "Failover", "Key_Shared");

    @Deprecated
    @FieldContext(
        category = CATEGORY_POLICIES,
        dynamic = true,
        doc = "Enable Key_Shared subscription (default is enabled).\n"
            + "@deprecated - use subscriptionTypesEnabled instead."
    )
    private boolean subscriptionKeySharedEnable = true;

    @FieldContext(category = CATEGORY_POLICIES,
            doc = "On KeyShared subscriptions, with default AUTO_SPLIT mode, use splitting ranges or "
                    + "consistent hashing to reassign keys to new consumers (default is consistent hashing)")
    private boolean subscriptionKeySharedUseConsistentHashing = true;

    @FieldContext(
        category = CATEGORY_POLICIES,
        doc = "On KeyShared subscriptions, number of points in the consistent-hashing ring. "
                + "The higher the number, the more equal the assignment of keys to consumers")
    private int subscriptionKeySharedConsistentHashingReplicaPoints = 100;

    @FieldContext(
        category = CATEGORY_POLICIES,
        doc = "Set the default behavior for message deduplication in the broker.\n\n"
            + "This can be overridden per-namespace. If enabled, broker will reject"
            + " messages that were already stored in the topic"
    )
    private boolean brokerDeduplicationEnabled = false;

    @FieldContext(
        category = CATEGORY_POLICIES,
        doc = "Maximum number of producer information that it's going to be persisted for deduplication purposes"
    )
    private int brokerDeduplicationMaxNumberOfProducers = 10000;

    @FieldContext(
        category = CATEGORY_POLICIES,
        doc = "How often is the thread pool scheduled to check whether a snapshot needs to be taken."
                + "(disable with value 0)"
    )
    private int brokerDeduplicationSnapshotFrequencyInSeconds = 120;
    @FieldContext(
        category = CATEGORY_POLICIES,
        doc = "If this time interval is exceeded, a snapshot will be taken."
            + "It will run simultaneously with `brokerDeduplicationEntriesInterval`"
    )
    private Integer brokerDeduplicationSnapshotIntervalSeconds = 120;

    @FieldContext(
        category = CATEGORY_POLICIES,
        doc = "Number of entries after which a dedup info snapshot is taken.\n\n"
            + "A bigger interval will lead to less snapshots being taken though it would"
            + " increase the topic recovery time, when the entries published after the"
            + " snapshot need to be replayed"
    )
    private int brokerDeduplicationEntriesInterval = 1000;

    @FieldContext(
        category = CATEGORY_POLICIES,
        minValue = 1,
        doc = "Time of inactivity after which the broker will discard the deduplication information"
            + " relative to a disconnected producer. Default is 6 hours.")
    private int brokerDeduplicationProducerInactivityTimeoutMinutes = 360;

    @FieldContext(
        category = CATEGORY_POLICIES,
        dynamic = true,
        doc = "When a namespace is created without specifying the number of bundles, this"
            + " value will be used as the default.\n\n"
            + "Bundles are the unit of assignment of topics to brokers, so a namespace needs more bundles"
            + " than there are brokers for its topics to spread across the cluster. Bundles can be split"
            + " but never merged. Only bundles that have been looked up cost anything (an ownership entry,"
            + " an entry in the load report and one unload step at broker shutdown); the unused bundles"
            + " of a small namespace are free. Default is 32 since 5.0.0 (was 4).")
    private int defaultNumberOfNamespaceBundles = DEFAULT_NUMBER_OF_NAMESPACE_BUNDLES;

    @FieldContext(
        category = CATEGORY_POLICIES,
        doc = "Number of bundles for the pulsar/system namespace when the broker creates it (the extensible"
            + " load manager creates it on start-up if it is missing) or when pulsar standalone creates it."
            + " The system namespace holds a small, fixed set of topics (the transaction coordinator"
            + " partitions, the load balancer's internal topics and the resource usage topic), so it does"
            + " not follow defaultNumberOfNamespaceBundles. A transaction coordinator is owned by whichever"
            + " broker owns the bundle of its transaction_coordinator_assign partition, so the bundles decide"
            + " how far the coordinators can spread: with the default 16 coordinators, 64 is the smallest"
            + " number of bundles at which every coordinator hashes into its own bundle (16 bundles put them"
            + " into 8), and bundles that never own a topic cost nothing. The initialize-cluster-metadata and"
            + " initialize-transaction-coordinator-metadata tools create the namespace with their"
            + " --system-namespace-bundle-number option, which has the same default.")
    private int defaultNumberOfSystemNamespaceBundles = DEFAULT_NUMBER_OF_SYSTEM_NAMESPACE_BUNDLES;

    @FieldContext(
        category = CATEGORY_POLICIES,
        dynamic = true,
        doc = "The maximum number of namespaces that each tenant can create."
            + "This configuration is not precise control, in a concurrent scenario, the threshold will be exceeded")
    private int maxNamespacesPerTenant = 0;

    @FieldContext(
        category = CATEGORY_POLICIES,
        dynamic = true,
        doc = "Max number of topics allowed to be created in the namespace. "
                + "When the topics reach the max topics of the namespace, the broker should reject "
                + "the new topic request(include topic auto-created by the producer or consumer) until "
                + "the number of connected consumers decrease. "
                + " Using a value of 0, is disabling maxTopicsPerNamespace-limit check."
    )
    private int maxTopicsPerNamespace = 0;

    @FieldContext(
        category = CATEGORY_POLICIES,
        doc = "The maximum number of connections in the broker. If it exceeds, new connections are rejected."
    )
    private int brokerMaxConnections = 0;

    @FieldContext(
        category = CATEGORY_POLICIES,
        doc = "It relates to configuration \"WriteBufferHighWaterMark\" of Netty Channel Config. If the number of bytes"
            + " queued in the write buffer exceeds this value, channel writable state will start to return \"false\"."
    )
    private int pulsarChannelWriteBufferHighWaterMark = 64 * 1024;

    @FieldContext(
        category = CATEGORY_POLICIES,
        doc = "It relates to configuration \"WriteBufferLowWaterMark\" of Netty Channel Config. If the number of bytes"
                + " queued in the write buffer is smaller than this value, channel writable state will start to return"
                + " \"true\"."
    )
    private int pulsarChannelWriteBufferLowWaterMark = 32 * 1024;

    @FieldContext(
        category = CATEGORY_POLICIES,
        doc = "If enabled, the broker will pause reading from the channel to deal with new request once the writer"
            + " buffer is full, until it is changed to writable."
    )
    private boolean pulsarChannelPauseReceivingRequestsIfUnwritable = false;

    @FieldContext(
            category = CATEGORY_POLICIES,
            doc = "After the connection is recovered from a pause receiving state, the channel will be rate-limited"
                + " for a time window to avoid overwhelming due to the backlog of requests. This parameter defines"
                + " how long the rate limiting should last, in millis. Once the bytes that are waiting to be sent out"
                + " reach the \"pulsarChannelWriteBufferHighWaterMark\"， the timer will be reset. Setting a negative"
                + " value will disable the rate limiting."
    )
    private int pulsarChannelPauseReceivingCooldownMs = 5000;

    @FieldContext(
        category = CATEGORY_POLICIES,
        doc = "After the connection is recovered from a pause receiving state, the channel will be rate-limited for a"
            + " period of time to avoid overwhelming due to the backlog of requests. This parameter defines how"
            + " many requests should be allowed in the rate limiting period."

    )
    private int pulsarChannelPauseReceivingCooldownRateLimitPermits = 5;

    @FieldContext(
        category = CATEGORY_POLICIES,
        doc = "After the connection is recovered from a pause receiving state, the channel will be rate-limited for a"
            + " period of time defined by pulsarChannelPauseReceivingCooldownMs to avoid overwhelming due to the"
            + " backlog of requests. This parameter defines the period of the rate limiter in milliseconds. If the rate"
            + " limit period is set to 1000, then the unit is requests per 1000 milliseconds. When it's 10, the unit"
            + " is requests per every 10ms."

    )
    private int pulsarChannelPauseReceivingCooldownRateLimitPeriodMs = 10;

    @FieldContext(
        category = CATEGORY_POLICIES,
        doc = "The maximum number of connections per IP. If it exceeds, new connections are rejected."
    )
    private int brokerMaxConnectionsPerIp = 0;

    @FieldContext(
        category = CATEGORY_POLICIES,
        dynamic = true,
        doc = "Allow schema to be auto updated at broker level. User can override this by 'is_allow_auto_update_schema'"
            + " of namespace policy. This is enabled by default."
    )
    private boolean isAllowAutoUpdateSchemaEnabled = true;

    @FieldContext(
        category = CATEGORY_SERVER,
        dynamic = true,
        doc = "Enable check for minimum allowed client library version"
    )
    private boolean clientLibraryVersionCheckEnabled = false;
    @FieldContext(
        category = CATEGORY_SERVER,
        doc = "Path for the file used to determine the rotation status for the broker"
            + " when responding to service discovery health checks")
    private String statusFilePath;

    @FieldContext(
        category = CATEGORY_POLICIES,
        doc = "Max number of unacknowledged messages allowed to receive messages by a consumer on"
            + " a shared subscription.\n\n Broker will stop sending messages to consumer once,"
            + " this limit reaches until consumer starts acknowledging messages back and unack count"
            + " reaches to `maxUnackedMessagesPerConsumer/2`. Using a value of 0, it is disabling "
            + " unackedMessage-limit check and consumer can receive messages without any restriction")
    private int maxUnackedMessagesPerConsumer = 50000;
    @FieldContext(
        category = CATEGORY_POLICIES,
        doc = "Max number of unacknowledged messages allowed per shared subscription. \n\n"
            + " Broker will stop dispatching messages to all consumers of the subscription once this "
            + " limit reaches until consumer starts acknowledging messages back and unack count reaches"
            + " to `limit/2`. Using a value of 0, is disabling unackedMessage-limit check and dispatcher"
            + " can dispatch messages without any restriction")
    private int maxUnackedMessagesPerSubscription = 4 * 50000;
    @FieldContext(
        category = CATEGORY_POLICIES,
        doc = "Max number of unacknowledged messages allowed per broker. \n\n"
            + " Once this limit reaches, broker will stop dispatching messages to all shared subscription "
            + " which has higher number of unack messages until subscriptions start acknowledging messages "
            + " back and unack count reaches to `limit/2`. Using a value of 0, is disabling unackedMessage-limit"
            + " check and broker doesn't block dispatchers")
    private int maxUnackedMessagesPerBroker = 0;

    @FieldContext(
            category = CATEGORY_POLICIES,
            doc = "For Key_Shared subscriptions, if messages cannot be dispatched to consumers due to a slow consumer"
                    + " or a blocked key hash (because of ordering constraints), the broker will continue reading more"
                    + " messages from the backlog and attempt to dispatch them to consumers until the number of replay"
                    + " messages reaches the calculated threshold.\n"
                    + "Formula: threshold = min(keySharedLookAheadMsgInReplayThresholdPerConsumer *"
                    + " connected consumer count, keySharedLookAheadMsgInReplayThresholdPerSubscription)"
                    + ".\n"
                    + "Setting this value to 0 will disable the limit calculated per consumer.",
            dynamic = true
    )
    private int keySharedLookAheadMsgInReplayThresholdPerConsumer = 4000;

    @FieldContext(
            category = CATEGORY_POLICIES,
            doc = "For Key_Shared subscriptions, if messages cannot be dispatched to consumers due to a slow consumer"
                    + " or a blocked key hash (because of ordering constraints), the broker will continue reading more"
                    + " messages from the backlog and attempt to dispatch them to consumers until the number of replay"
                    + " messages reaches the calculated threshold.\n"
                    + "Formula: threshold = min(keySharedLookAheadMsgInReplayThresholdPerConsumer *"
                    + " connected consumer count, keySharedLookAheadMsgInReplayThresholdPerSubscription)"
                    + ".\n"
                    + "Keep this value relatively low to increase the cache hit ratio for Key_Shared replay"
                    + " queue reads; it should also be less than 2 * managedLedgerMaxUnackedRangesToPersist.\n"
                    + "However, with workloads that have low key cardinality (few distinct keys), a low value"
                    + " can leave some consumers idle, since the dispatcher pauses once this threshold is"
                    + " reached and stops reading new messages for the other consumers; increasing the value"
                    + " allows more messages to be in flight in such cases. Since the effective threshold is the"
                    + " minimum of the per-consumer and per-subscription limits,"
                    + " keySharedLookAheadMsgInReplayThresholdPerConsumer should also be increased, or set to 0"
                    + " (disabled), in that case.\n"
                    + "Setting this value to 0 will disable the limit calculated per subscription. Disabling"
                    + " it might result in the number of unacked ranges to persist exceeding"
                    + " managedLedgerMaxUnackedRangesToPersist, therefore disabling is not recommended.\n",
            dynamic = true
    )
    private int keySharedLookAheadMsgInReplayThresholdPerSubscription = 40000;

    @FieldContext(
            category = CATEGORY_POLICIES,
            doc = "For Key_Shared subscriptions, when a blocked key hash gets unblocked,"
                    + " a redelivery will be attempted after a delay. This setting controls the delay."
                    + " The reason to have the delay is to batch multiple unblocking events instead of triggering"
                    + " redelivery for each unblocking event.",
            dynamic = true
    )
    private long keySharedUnblockingIntervalMs = 10L;

    @FieldContext(
        category = CATEGORY_POLICIES,
        doc = "Once broker reaches maxUnackedMessagesPerBroker limit, it blocks subscriptions which has higher "
            + " unacked messages than this percentage limit and subscription will not receive any new messages "
            + " until that subscription acks back `limit/2` messages")
    private double maxUnackedMessagesPerSubscriptionOnBrokerBlocked = 0.16;
    @FieldContext(
            category = CATEGORY_POLICIES,
            doc = "Maximum size of Consumer metadata")
    private int maxConsumerMetadataSize = 1024;
    @FieldContext(
            category = CATEGORY_POLICIES,
            dynamic = true,
            doc = "Broker periodically checks if subscription is stuck and unblock if flag is enabled. "
                    + "(Default is disabled)"
        )
    private boolean unblockStuckSubscriptionEnabled = false;
    @Deprecated
    @FieldContext(
            category = CATEGORY_POLICIES,
            dynamic = true,
            deprecated = true,
            doc = "Deprecated. Topic publish rate limiting no longer uses a periodic check. "
                    + "This setting has no effect and is retained for compatibility."
        )
    private int topicPublisherThrottlingTickTimeMillis = 10;

    @Deprecated
    @FieldContext(
        category = CATEGORY_SERVER,
        dynamic = true,
        deprecated = true,
        doc = "Deprecated. Broker publish rate limiting no longer uses a periodic check. "
            + "This setting has no effect and is retained for compatibility."
    )
    private int brokerPublisherThrottlingTickTimeMillis = 50;
    @FieldContext(
        category = CATEGORY_SERVER,
        dynamic = true,
        doc = "Max Rate(in 1 seconds) of Message allowed to publish for a broker "
            + "when broker publish rate limiting enabled. (Disable message rate limit with value 0)"
    )
    private int brokerPublisherThrottlingMaxMessageRate = 0;
    @FieldContext(
        category = CATEGORY_SERVER,
        dynamic = true,
        doc = "Max Rate(in 1 seconds) of Byte allowed to publish for a broker "
            + "when broker publish rate limiting enabled. (Disable byte rate limit with value 0)"
    )
    private long brokerPublisherThrottlingMaxByteRate = 0;

    @FieldContext(category = CATEGORY_SERVER, doc =
            "The class name of the factory that creates DispatchRateLimiter implementations. Current options are "
                    + "org.apache.pulsar.broker.service.persistent.DispatchRateLimiterFactoryAsyncTokenBucket "
                    + "(default, PIP-322 implementation) "
                    + "org.apache.pulsar.broker.service.persistent.DispatchRateLimiterFactoryClassic (legacy "
                    + "implementation)")
    private String dispatchRateLimiterFactoryClassName =
            "org.apache.pulsar.broker.service.persistent.DispatchRateLimiterFactoryAsyncTokenBucket";

    @FieldContext(
            category = CATEGORY_SERVER,
            dynamic = true,
            doc = "Default messages per second dispatch throttling-limit for whole broker. "
                    + "Using a value of 0, is disabling default message-byte dispatch-throttling"
    )
    private int dispatchThrottlingRateInMsg = 0;
    @FieldContext(
            category = CATEGORY_SERVER,
            dynamic = true,
            doc = "Default bytes per second dispatch throttling-limit for whole broker. "
                    + "Using a value of 0, is disabling default message-byte dispatch-throttling"
    )
    private long dispatchThrottlingRateInByte = 0;
    @FieldContext(
        category = CATEGORY_SERVER,
        dynamic = true,
        doc = "Max Rate(in 1 seconds) of Message allowed to publish for a topic "
            + "when topic publish rate limiting enabled. (Disable byte rate limit with value 0)"
    )
    private int maxPublishRatePerTopicInMessages = 0;
    @FieldContext(
        category = CATEGORY_SERVER,
        dynamic = true,
        doc = "Max Rate(in 1 seconds) of Byte allowed to publish for a topic "
            + "when topic publish rate limiting enabled. (Disable byte rate limit with value 0)"
    )
    private long maxPublishRatePerTopicInBytes = 0;

    @FieldContext(
        category = CATEGORY_POLICIES,
        dynamic = true,
        doc = "Too many subscribe requests from a consumer can cause broker rewinding consumer cursors "
            + " and loading data from bookies, hence causing high network bandwidth usage When the positive"
            + " value is set, broker will throttle the subscribe requests for one consumer. Otherwise, the"
            + " throttling will be disabled. The default value of this setting is 0 - throttling is disabled.")
    private int subscribeThrottlingRatePerConsumer = 0;
    @FieldContext(
        minValue = 1,
        dynamic = true,
        category = CATEGORY_POLICIES,
        doc = "Rate period for {subscribeThrottlingRatePerConsumer}. Default is 30s."
    )
    private int subscribeRatePeriodPerConsumerInSecond = 30;

    @FieldContext(
        dynamic = true,
        category = CATEGORY_POLICIES,
        doc = "Default number of message dispatching throttling-limit for every topic. \n\n"
            + "Using a value of 0, is disabling default message dispatch-throttling")
    private int dispatchThrottlingRatePerTopicInMsg = 0;
    @FieldContext(
        dynamic = true,
        category = CATEGORY_POLICIES,
        doc = "Default number of message-bytes dispatching throttling-limit for every topic. \n\n"
            + "Using a value of 0, is disabling default message-byte dispatch-throttling")
    private long dispatchThrottlingRatePerTopicInByte = 0;
    @FieldContext(
            dynamic = true,
            category = CATEGORY_POLICIES,
            doc = "Apply dispatch rate limiting on batch message instead individual "
                    + "messages with in batch message. (Default is disabled)")
        private volatile boolean dispatchThrottlingOnBatchMessageEnabled = false;

    @FieldContext(
        dynamic = true,
        category = CATEGORY_POLICIES,
        doc = "Default number of message dispatching throttling-limit for a subscription. \n\n"
            + "Using a value of 0, is disabling default message dispatch-throttling.")
    private int dispatchThrottlingRatePerSubscriptionInMsg = 0;
    @FieldContext(
        dynamic = true,
        category = CATEGORY_POLICIES,
        doc = "Default number of message-bytes dispatching throttling-limit for a subscription. \n\n"
            + "Using a value of 0, is disabling default message-byte dispatch-throttling.")
    private long dispatchThrottlingRatePerSubscriptionInByte = 0;

    @FieldContext(
        dynamic = true,
        category = CATEGORY_POLICIES,
        doc = "Default number of message dispatching throttling-limit for every replicator in replication. \n\n"
            + "Using a value of 0, is disabling replication message dispatch-throttling")
    private int dispatchThrottlingRatePerReplicatorInMsg = 0;
    @FieldContext(
        dynamic = true,
        category = CATEGORY_POLICIES,
        doc = "Default number of message-bytes dispatching throttling-limit for every replicator in replication. \n\n"
            + "Using a value of 0, is disabling replication message-byte dispatch-throttling")
    private long dispatchThrottlingRatePerReplicatorInByte = 0;
    @FieldContext(
            dynamic = true,
            category = CATEGORY_POLICIES,
            doc = "Dispatch rate-limiting relative to publish rate. (Enabling flag will make broker to dynamically "
                    + "update dispatch-rate relatively to publish-rate: "
                    + "throttle-dispatch-rate = (publish-rate + configured dispatch-rate) ")
    private boolean dispatchThrottlingRateRelativeToPublishRate = false;
    @FieldContext(
        dynamic = true,
        category = CATEGORY_POLICIES,
        doc = "Default dispatch-throttling is disabled for consumers which already caught-up with"
            + " published messages and don't have backlog. This enables dispatch-throttling for "
            + " non-backlog consumers as well.")
    private boolean dispatchThrottlingOnNonBacklogConsumerEnabled = true;

    @FieldContext(
            category = CATEGORY_POLICIES,
            doc = "Default policy for publishing usage reports to system topic is disabled."
            + "This enables publishing of usage reports"
    )
    private String resourceUsageTransportClassName = "";

    @FieldContext(
            dynamic = true,
            minValue = 1,
            category = CATEGORY_POLICIES,
            doc = "Interval (in seconds) for ResourceGroupService periodic tasks while resource groups are actively "
                    + "attached to tenants or namespaces. Periodic tasks start automatically when the first attachment "
                    + "is registered and stop automatically when no attachments remain. "
                    + "If a ResourceUsageTransportManager is configured (see resourceUsageTransportClassName), "
                    + "this interval also controls how frequently, usage reports are published for cross-broker "
                    + "coordination. Dynamic changes take effect at runtime and reschedule any running tasks."
    )
    private int resourceUsageTransportPublishIntervalInSecs = DEFAULT_RESOURCE_USAGE_PUBLISH_INTERVAL_SECS;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_POLICIES,
            doc = "Enables evaluating subscription pattern on broker side. "
                    + "Note: This config no longer controls watching topic list. "
                    + "Please use `enableBrokerTopicListWatcher` to control that behavior."
    )
    private volatile boolean enableBrokerSideSubscriptionPatternEvaluation = true;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_POLICIES,
            doc = "Enables watching topic add/remove events on broker side for "
                    + "subscription pattern evaluation."
    )
    private volatile boolean enableBrokerTopicListWatcher = true;

    @FieldContext(
            dynamic = false,
            category = CATEGORY_POLICIES,
            doc = "Enables the scalable-topics V5 API on this broker. When disabled, "
                    + "the broker advertises supports_scalable_topics=false in CommandConnected "
                    + "feature flags, rejects scalable-topic commands and topic/segment lookups and loads, "
                    + "and does not start scalable-topic services or expose the scalable-topic admin API. "
                    + "Disable before migrating from 4.x to preserve the option to roll back without using "
                    + "scalable topics. Existing scalable-topic data is retained but inaccessible while disabled. "
                    + "Changing this setting requires a broker restart."
    )
    private boolean scalableTopicsEnabled = true;

    @FieldContext(
            dynamic = false,
            category = CATEGORY_POLICIES,
            doc = "Grace period (seconds) the controller leader waits for a disconnected scalable-topic "
                    + "consumer to reconnect with the same consumer name before evicting its session and "
                    + "reassigning its segments to remaining consumers."
    )
    private int scalableTopicConsumerSessionGracePeriodSeconds = 60;

    @FieldContext(
            category = CATEGORY_POLICIES,
            doc = "Initial and maximum intervals in seconds for polling sealed segments for a stream subscription. "
                    + "Specify two comma-separated positive 32-bit integers, initial <= maximum, for example 1,30. "
                    + "Shorter intervals can assign children sooner after their ancestors drain, "
                    + "but increase backlog queries from the controller to the segment owners. "
                    + "Jitter applies to both intervals. Requires a broker restart."
    )
    private Optional<String> scalableTopicDrainPollIntervalSeconds =
            Optional.of(DEFAULT_DRAIN_POLL_INITIAL_SECONDS + "," + DEFAULT_DRAIN_POLL_MAX_SECONDS);

    /**** --- Scalable topic auto split/merge (PIP-483). --- ****/

    @FieldContext(
            dynamic = true,
            category = CATEGORY_POLICIES,
            doc = "Cluster-wide default for scalable-topic auto split/merge. When true, the controller "
                    + "leader automatically splits hot segments and merges cold ones, within the caps "
                    + "below. Can be overridden per-namespace and per-topic."
    )
    private boolean scalableTopicAutoScaleEnabled = true;

    @FieldContext(
            dynamic = false,
            category = CATEGORY_POLICIES,
            doc = "Cadence (seconds) of the controller's periodic traffic-driven auto split/merge "
                    + "evaluation. Consumer-count changes are handled event-driven and are not affected "
                    + "by this interval. Read when a controller wins leadership; not dynamic."
    )
    private int scalableTopicAutoScaleIntervalSeconds = 60;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_POLICIES,
            doc = "Hard ceiling on the number of active segments a scalable topic can be auto-scaled to. "
                    + "Splits stop firing once this is reached."
    )
    private int scalableTopicMaxSegments = 64;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_POLICIES,
            doc = "Hard floor on the number of active segments. Merges stop firing once this is reached."
    )
    private int scalableTopicMinSegments = 1;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_POLICIES,
            doc = "Total entry-bucket budget per scalable topic. Entry-buckets are the unit of key-shared "
                    + "consumption parallelism within a segment, so this budget is how many consumers can "
                    + "share a single segment's keys. It is distributed across the topic's segments (each "
                    + "gets floor(budget / segmentCount), at least 1): a single-segment topic starts with "
                    + "the whole budget, and as the topic splits into more segments each segment settles "
                    + "toward 1 bucket (full batching)."
    )
    private int scalableTopicEntryBucketBudget = 4;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_POLICIES,
            doc = "Hard ceiling on a single segment's entry-bucket count (PIP-486). Bounds both the "
                    + "manual rebucket operation and the controller's auto rebucket-up; a segment's "
                    + "bucket count caps how many consumers can share it."
    )
    private int scalableTopicEntryBucketMaxPerSegment = 1024;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_POLICIES,
            doc = "Max number of merges allowed in a segment's lineage. Once a segment reaches this depth "
                    + "it stops being a merge candidate (load-driven splits are still allowed), bounding "
                    + "split/merge flip-flopping."
    )
    private int scalableTopicMaxDagDepth = 10;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_POLICIES,
            doc = "Minimum time (seconds) between automatic splits on a topic. Deliberately short — it "
                    + "only coalesces a burst of near-simultaneous triggers (e.g. a consumer group "
                    + "connecting at once)."
    )
    private int scalableTopicSplitCooldownSeconds = 60;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_POLICIES,
            doc = "PIP-486 segments-vs-buckets lever: on consumer-driven scale-up, split only if the "
                    + "busiest segment's inbound msg/s is at or above this floor; below it the "
                    + "controller grows the segment's entry-buckets instead (a low-throughput topic "
                    + "should not materialize physical segments just for consumer count). Checkpoint "
                    + "consumer groups drive splits only: they read whole segments, so more buckets "
                    + "would not serve them."
    )
    private double scalableTopicSplitVsRebucketMinMsgRateInThreshold = 1_000;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_POLICIES,
            doc = "Minimum time (seconds) between automatic entry-bucket rollovers (rebuckets) on a "
                    + "topic. Coalesces consumer-join bursts, like the split cooldown."
    )
    private int scalableTopicRebucketCooldownSeconds = 60;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_POLICIES,
            doc = "Minimum time (seconds) between automatic merges on a topic."
    )
    private int scalableTopicMergeCooldownSeconds = 300;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_POLICIES,
            doc = "How long (seconds) a segment must continuously stay below every merge threshold before "
                    + "it becomes merge-eligible."
    )
    private int scalableTopicMergeWindowSeconds = 300;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_POLICIES,
            doc = "Inbound messages/second above which a segment is split."
    )
    private double scalableTopicSplitMsgRateInThreshold = 10_000;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_POLICIES,
            doc = "Inbound bytes/second above which a segment is split."
    )
    private long scalableTopicSplitBytesRateInThreshold = 50_000_000L;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_POLICIES,
            doc = "Outbound (dispatched) messages/second above which a segment is split."
    )
    private double scalableTopicSplitMsgRateOutThreshold = 50_000;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_POLICIES,
            doc = "Outbound bytes/second above which a segment is split."
    )
    private long scalableTopicSplitBytesRateOutThreshold = 250_000_000L;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_POLICIES,
            doc = "Inbound messages/second below which a segment counts as cold for merging."
    )
    private double scalableTopicMergeMsgRateInThreshold = 1_000;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_POLICIES,
            doc = "Inbound bytes/second below which a segment counts as cold for merging."
    )
    private long scalableTopicMergeBytesRateInThreshold = 5_000_000L;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_POLICIES,
            doc = "Outbound messages/second below which a segment counts as cold for merging."
    )
    private double scalableTopicMergeMsgRateOutThreshold = 5_000;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_POLICIES,
            doc = "Outbound bytes/second below which a segment counts as cold for merging."
    )
    private long scalableTopicMergeBytesRateOutThreshold = 25_000_000L;

    @FieldContext(
            dynamic = false,
            category = CATEGORY_POLICIES,
            doc = "Interval (seconds) at which the segment-owning broker samples its segment topics to "
                    + "report load for auto split/merge. Read at broker start; not dynamic."
    )
    private int scalableTopicLoadReportIntervalSeconds = 10;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_POLICIES,
            doc = "Minimum relative change in any segment rate (e.g. 0.25 = 25%) since the last write that "
                    + "triggers a new load record. Keeps metadata write volume bounded; a steady-state "
                    + "segment writes once and goes quiet.\n"
                    + "Note: the band is anchored at the last written value, not at the split/merge "
                    + "thresholds. A rate that settles within the band of the last record is never "
                    + "re-reported, so a segment can sustain up to this factor beyond a split/merge "
                    + "threshold without triggering — the cost of bounded write volume. Lower the "
                    + "threshold for tighter tracking at the price of more metadata writes."
    )
    private double scalableTopicLoadReportRateChangeThreshold = 0.25;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_POLICIES,
            doc = "Max length of subscription pattern"
    )
    private volatile int subscriptionPatternMaxLength = 50;

    // <-- dispatcher read settings -->
    @FieldContext(
        dynamic = true,
        category = CATEGORY_SERVER,
        doc = "Max number of entries to read from bookkeeper. By default it is 500 entries."
    )
    private int dispatcherMaxReadBatchSize = 500;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_SERVER,
            doc = "Dispatch messages and execute broker side filters in a per-subscription thread"
    )
    private boolean dispatcherDispatchMessagesInSubscriptionThread = false;

    @FieldContext(
            category = CATEGORY_SERVER,
            minValue = 0,
            doc = "The maximum duration, in milliseconds, for which replay reads (redeliveries and due delayed"
                    + " messages) retain priority over normal reads. When this duration elapses while entries are"
                    + " waiting to be read, the dispatcher yields one scheduling round to a normal read and restarts"
                    + " the timer. Replays stay queued and get priority again afterwards, so a redelivery storm"
                    + " cannot starve fresh entries. 0 (default) disables the bound and preserves strict replay"
                    + " priority. Set a positive value, for example 100, where a redelivery storm can starve fresh"
                    + " entries.")
    private int dispatcherMaxReplayPriorityDurationInMillis = 0;

    @FieldContext(
        dynamic = false,
        category = CATEGORY_SERVER,
        doc = "Whether the broker should count filtered entries in dispatch rate limit calculations. When disabled, "
            + "only messages sent to a consumer count towards a dispatch rate limit at the broker, topic, and "
            + "subscription level. When enabled, messages filtered out due to entry filter logic are counted towards "
            + "each relevant rate limit."
    )
    private boolean dispatchThrottlingForFilteredEntriesEnabled = false;

    // <-- dispatcher read settings -->
    @FieldContext(
        dynamic = true,
        category = CATEGORY_SERVER,
        doc = "Max size in bytes of entries to read from bookkeeper. By default it is 5MB."
    )
    private volatile int dispatcherMaxReadSizeBytes = 5 * 1024 * 1024;

    @FieldContext(
        dynamic = true,
        category = CATEGORY_SERVER,
        doc = "Min number of entries to read from bookkeeper. By default it is 1 entries."
            + "When there is an error occurred on reading entries from bookkeeper, the broker"
            + " will backoff the batch size to this minimum number."
    )
    private int dispatcherMinReadBatchSize = 1;

    @FieldContext(
        dynamic = true,
        category = CATEGORY_SERVER,
        doc = "The read failure backoff initial time in milliseconds. By default it is 15s."
    )
    private volatile int dispatcherReadFailureBackoffInitialTimeInMs = 15000;

    @FieldContext(
        dynamic = true,
        category = CATEGORY_SERVER,
        doc = "The read failure backoff max time in milliseconds. By default it is 60s."
    )
    private volatile int dispatcherReadFailureBackoffMaxTimeInMs = 60000;

    @FieldContext(
        dynamic = true,
        category = CATEGORY_SERVER,
        doc = "The read failure backoff mandatory stop time in milliseconds. By default it is 0s."
    )
    private volatile int dispatcherReadFailureBackoffMandatoryStopTimeInMs = 0;

    @FieldContext(
            category = CATEGORY_POLICIES,
            doc = "On Shared and KeyShared subscriptions, if all available messages in the subscription are filtered "
                    + "out and not dispatched to any consumer, message dispatching will be rescheduled with a backoff "
                    + "delay. This parameter sets the initial backoff delay in milliseconds.")
    private int dispatcherRetryBackoffInitialTimeInMs = 1;

    @FieldContext(
            category = CATEGORY_POLICIES,
            doc = "On Shared and KeyShared subscriptions, if all available messages in the subscription are filtered "
                    + "out and not dispatched to any consumer, message dispatching will be rescheduled with a backoff "
                    + "delay. This parameter sets the maximum backoff delay in milliseconds.")
    private int dispatcherRetryBackoffMaxTimeInMs = 10;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_SERVER,
            doc = "Time in milliseconds to delay the new delivery of a message when an EntryFilter returns RESCHEDULE."
    )
    private int dispatcherEntryFilterRescheduledMessageDelay = 1000;

    @FieldContext(
        dynamic = true,
        category = CATEGORY_SERVER,
        doc = "Max number of entries to dispatch for a shared subscription. By default it is 20 entries."
    )
    private int dispatcherMaxRoundRobinBatchSize = 20;

    @FieldContext(
         dynamic = true,
         category = CATEGORY_SERVER,
         doc = "Precise dispatcher flow control according to history message number of each entry"
    )
    private volatile boolean preciseDispatcherFlowControl = false;

    @FieldContext(
         dynamic = true,
         category = CATEGORY_SERVER,
         doc = " Class name of pluggable entry filter that decides whether the entry needs to be filtered."
                 + "You can use this class to decide which entries can be sent to consumers."
                 + "Multiple names need to be separated by commas."
    )
    private List<String> entryFilterNames = new ArrayList<>();

    @FieldContext(
         dynamic = true,
         category = CATEGORY_SERVER,
         doc = " The directory for all the entry filter implementations."
    )
    private String entryFiltersDirectory = "";

    @FieldContext(
            category = CATEGORY_SERVER,
            dynamic = true,
            doc = "Whether allow topic level entry filters policies overrides broker configuration."
    )
    private volatile boolean allowOverrideEntryFilters = false;

    @FieldContext(
        dynamic = true,
        category = CATEGORY_SERVER,
        doc = "Max number of concurrent lookup request broker allows to throttle heavy incoming lookup traffic")
    private int maxConcurrentLookupRequest = 50000;

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "Maximum heap memory for inflight topic list operations (MB).\n"
                    + "Default: 100 MB (supports ~1M topic names assuming 100 bytes each)")
    private int maxTopicListInFlightHeapMemSizeMB = 100;

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "Maximum direct memory for inflight topic list responses (MB).\n"
                    + "Default: 100 MB (network buffers for serialized responses)")
    private int maxTopicListInFlightDirectMemSizeMB = 100;

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "Timeout for acquiring heap memory permits (milliseconds).\n"
                    + "Default: 25000 (25 seconds)")
    private int maxTopicListInFlightHeapMemSizePermitsAcquireTimeoutMillis = 25000;

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "Maximum queue size for heap memory permit requests.\n"
                    + "Default: 10000 (prevent unbounded queueing)")
    private int maxTopicListInFlightHeapMemSizePermitsAcquireQueueSize = 10000;

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "Timeout for acquiring direct memory permits (milliseconds).\n"
                    + "Default: 25000 (25 seconds)")
    private int maxTopicListInFlightDirectMemSizePermitsAcquireTimeoutMillis = 25000;

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "Maximum queue size for direct memory permit requests.\n"
                    + "Default: 10000 (prevent unbounded queueing)")
    private int maxTopicListInFlightDirectMemSizePermitsAcquireQueueSize = 10000;

    @FieldContext(
        dynamic = true,
        category = CATEGORY_SERVER,
        doc = "Max number of concurrent topic loading request broker allows to control number of zk-operations"
    )
    private int maxConcurrentTopicLoadRequest = 5000;
    @FieldContext(
        category = CATEGORY_SERVER,
        doc = "Max concurrent non-persistent message can be processed per connection")
    private int maxConcurrentNonPersistentMessagePerConnection = 1000;

    @Deprecated
    @FieldContext(
        category = CATEGORY_SERVER,
        deprecated = true,
        doc = "Number of worker threads to serve non-persistent topic.\n"
                + "@deprecated - use topicOrderedExecutorThreadNum instead.")
    private int numWorkerThreadsForNonPersistentTopic = -1;
    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "Number of worker threads to serve topic ordered executor")
    private int topicOrderedExecutorThreadNum = Runtime.getRuntime().availableProcessors();

    @FieldContext(
        category = CATEGORY_SERVER,
        doc = "Enable broker to load persistent topics"
    )
    private boolean enablePersistentTopics = true;

    @FieldContext(
        category = CATEGORY_SERVER,
        doc = "Enable shadow topic creation, loading and replication. Requires a broker restart."
    )
    private boolean enableShadowTopics = false;

    @FieldContext(
        category = CATEGORY_SERVER,
        doc = "Enable broker to load non-persistent topics"
    )
    private boolean enableNonPersistentTopics = true;

    @FieldContext(
        category = CATEGORY_SERVER,
        doc = "Enable to run bookie along with broker"
    )
    private boolean enableRunBookieTogether = false;

    @FieldContext(
        category = CATEGORY_SERVER,
        doc = "Enable to run bookie autorecovery along with broker"
    )
    private boolean enableRunBookieAutoRecoveryTogether = false;

    @FieldContext(
        category = CATEGORY_SERVER,
        doc = "Max number of producers allowed to connect to topic. \n\nOnce this limit reaches,"
            + " Broker will reject new producers until the number of connected producers decrease."
            + " Using a value of 0, is disabling maxProducersPerTopic-limit check.")
    private int maxProducersPerTopic = 0;

    @FieldContext(
        category = CATEGORY_SERVER,
        doc = "Max number of producers with the same IP address allowed to connect to topic."
            + " \n\nOnce this limit reaches, Broker will reject new producers until the number of"
            + " connected producers with the same IP address decrease."
            + " Using a value of 0, is disabling maxSameAddressProducersPerTopic-limit check.")
    private int maxSameAddressProducersPerTopic = 0;

    @FieldContext(
        category = CATEGORY_SERVER,
        doc = "Enforce producer to publish encrypted messages.(default disable).")
    private boolean encryptionRequireOnProducer = false;

    @FieldContext(
        category = CATEGORY_SERVER,
        doc = "Max number of consumers allowed to connect to topic. \n\nOnce this limit reaches,"
            + " Broker will reject new consumers until the number of connected consumers decrease."
            + " Using a value of 0, is disabling maxConsumersPerTopic-limit check.")
    private int maxConsumersPerTopic = 0;

    @FieldContext(
        category = CATEGORY_SERVER,
        doc = "Max number of consumers with the same IP address allowed to connect to topic."
            + " \n\nOnce this limit reaches, Broker will reject new consumers until the number of"
            + " connected consumers with the same IP address decrease."
            + " Using a value of 0, is disabling maxSameAddressConsumersPerTopic-limit check.")
    private int maxSameAddressConsumersPerTopic = 0;

    @FieldContext(
        category = CATEGORY_SERVER,
        doc = "Max number of subscriptions allowed to subscribe to topic. \n\nOnce this limit reaches, "
                + " broker will reject new subscription until the number of subscribed subscriptions decrease.\n"
                + " Using a value of 0, is disabling maxSubscriptionsPerTopic limit check."
    )
    private int maxSubscriptionsPerTopic = 0;

    @FieldContext(
        category = CATEGORY_SERVER,
        doc = "Max number of consumers allowed to connect to subscription. \n\nOnce this limit reaches,"
            + " Broker will reject new consumers until the number of connected consumers decrease."
            + " Using a value of 0, is disabling maxConsumersPerSubscription-limit check.")
    private int maxConsumersPerSubscription = 0;

    @FieldContext(
        category = CATEGORY_SERVER,
        doc = "Max size of messages.",
        maxValue = Integer.MAX_VALUE - Commands.MESSAGE_SIZE_FRAME_PADDING)
    private int maxMessageSize = Commands.DEFAULT_MAX_MESSAGE_SIZE;

    @FieldContext(
        category = CATEGORY_SERVER,
        doc = "Max uncompressed size of a message payload that the broker decompresses, for example when returning"
            + " messages through the admin API or when compacting a topic. A compressed message whose uncompressed"
            + " size is larger is rejected. The limit is never lower than maxMessageSize: a lower value is raised to"
            + " it, so a message the broker accepts is not rejected because of this setting. Setting this to 0 or a"
            + " negative value disables the limit.")
    private int maxMessageUncompressedSize = Commands.DEFAULT_MAX_MESSAGE_UNCOMPRESSED_SIZE;

    @FieldContext(
            category = CATEGORY_SERVER,
        doc = "Enable tracking of replicated subscriptions state across clusters.")
    private boolean enableReplicatedSubscriptions = true;

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "Frequency of snapshots for replicated subscriptions tracking.")
    private int replicatedSubscriptionsSnapshotFrequencyMillis = 1_000;

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "Timeout for building a consistent snapshot for tracking replicated subscriptions state. ")
    private int replicatedSubscriptionsSnapshotTimeoutSeconds = 30;

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "Max number of snapshot to be cached per subscription.")
    private int replicatedSubscriptionsSnapshotMaxCachedPerSubscription = 30;

    @FieldContext(
            category = CATEGORY_SERVER,
            dynamic = true,
            doc = "The position that replication task start at, it can be set to earliest or latest (default).")
    private String replicationStartAt = "latest";

    @FieldContext(
        category = CATEGORY_SERVER,
        dynamic = true,
        doc = "Max memory size for broker handling messages sending from producers.\n\n"
            + " If the processing message size exceed this value, broker will stop read data"
            + " from the connection. The processing messages means messages are sends to broker"
            + " but broker have not send response to client, usually waiting to write to bookies.\n\n"
            + " It's shared across all the topics running in the same broker.\n\n"
            + " Use -1 to disable the memory limitation. Default is 1/2 of direct memory.\n\n")
    private volatile int maxMessagePublishBufferSizeInMB = Math.max(64,
        (int) (DirectMemoryUtils.jvmMaxDirectMemory() / 2 / (1024 * 1024)));

    public enum RequestFrameMemoryMode {
        DISABLED, TRACKING, ENABLED
    }

    @FieldContext(category = CATEGORY_SERVER, doc = "Plaintext request allocator memory accounting. TRACKING "
            + "samples pinned and reserved bytes. ENABLED also pauses socket reads under global memory pressure "
            + "when maxMessagePublishBufferSizeInMB is positive and at most 60% of Netty's direct memory limit. "
            + "Changing mode requires a broker restart.")
    private RequestFrameMemoryMode inProgressRequestFrameMemoryLimitEnabled = RequestFrameMemoryMode.DISABLED;

    @FieldContext(category = CATEGORY_SERVER, doc = "Whether to recover cursors lazily when trying to recover a "
            + "managed ledger backing a persistent topic. It can improve write availability of topics.\n"
            + "The caveat is now when recovered ledger is ready to write we're not sure if all old consumers last mark "
            + "delete position can be recovered or not.")
    private boolean lazyCursorRecovery = false;

    @FieldContext(
        category = CATEGORY_SERVER,
        doc = "Minimum time in seconds between round starts for consumed ledger trimming and cursor ledger "
                + "rollover checks. The broker submits checks for at most one persistent topic "
                + "every 20 ms, so a round can take longer than this interval. "
                + "Set to 0 or a negative value to disable periodic checks."
    )
    private int retentionCheckIntervalInSeconds = 120;

    @FieldContext(
            category = CATEGORY_SERVER,
            dynamic = true,
            doc = "The number of partitions per partitioned topic.\n"
                + "If try to create or update partitioned topics by exceeded number of partitions, then fail.\n"
                + "Use 0 or negative number to disable the check."
    )
    private int maxNumPartitionsPerPartitionedTopic = 0;

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "The directory to locate broker interceptors"
    )
    private String brokerInterceptorsDirectory = "./interceptors";

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "List of broker interceptor to load, which is a list of broker interceptor names"
    )
    private Set<String> brokerInterceptors = new TreeSet<>();

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "List of interceptors for payload processing.")
    private Set<String> brokerEntryPayloadProcessors = new LinkedHashSet<>();

    @FieldContext(
        doc = "There are two policies to apply when broker metadata session expires: session expired happens, "
        + "\"shutdown\" or \"reconnect\". \n\n"
        + " With \"shutdown\", the broker will be restarted.\n\n"
        + " With \"reconnect\", the broker will keep serving the topics, while attempting to recreate a new session."
    )
    private MetadataSessionExpiredPolicy zookeeperSessionExpiredPolicy = MetadataSessionExpiredPolicy.reconnect;

    @FieldContext(
        category = CATEGORY_SERVER,
        doc = "If a topic remains fenced for this number of seconds, it will be closed forcefully.\n"
                + " If it is set to 0 or a negative number, the fenced topic will not be closed."
    )
    private int topicFencingTimeoutSeconds = 0;

    /**** --- Messaging Protocol. --- ****/

    @FieldContext(
        category = CATEGORY_PROTOCOLS,
        doc = "The directory to locate messaging protocol handlers"
    )
    private String protocolHandlerDirectory = "./protocols";

    @FieldContext(
            category = CATEGORY_PROTOCOLS,
            doc = "Use a separate ThreadPool for each Protocol Handler"
    )
    private boolean useSeparateThreadPoolForProtocolHandlers = true;

    @FieldContext(
        category = CATEGORY_PROTOCOLS,
        doc = "List of messaging protocols to load, which is a list of protocol names"
    )
    private Set<String> messagingProtocols = new TreeSet<>();

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "Enable or disable system topic.")
    private boolean systemTopicEnabled = true;

    @Deprecated
    @FieldContext(
            category = CATEGORY_SERVER,
            deprecated = true,
            doc = "Deprecated. This setting has no effect on topic name validation "
                    + "and is retained for compatibility.")
    private boolean strictTopicNameEnabled = false;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_SERVER,
            doc = "The regular expression implementation to use for topic pattern matching. \n"
                    + "RE2J_WITH_JDK_FALLBACK is the default. It uses the RE2J implementation and falls back to "
                    + "the JDK implementation for backwards compatibility reasons when the pattern compilation fails "
                    + "with the RE2/j library.\n"
                    + "RE2J is more performant but does not support all regex features (e.g. negative lookaheads). \n"
                    + "JDK uses the standard Java regex implementation which supports all features but can be slower.\n"
                    + "Bad or malicious regex patterns requiring extensive backtracing could cause high resource usage "
                    + "with RE2J_WITH_JDK_FALLBACK or JDK implementations."
    )
    private volatile TopicsPattern.RegexImplementation topicsPatternRegexImplementation =
            TopicsPattern.RegexImplementation.RE2J_WITH_JDK_FALLBACK;

    @FieldContext(
            category = CATEGORY_SCHEMA,
            doc = "The schema compatibility strategy to use for system topics"
    )
    private SchemaCompatibilityStrategy systemTopicSchemaCompatibilityStrategy =
            SchemaCompatibilityStrategy.ALWAYS_COMPATIBLE;

    @FieldContext(
        category = CATEGORY_SERVER,
        doc = "Enable or disable topic level policies, topic level policies depends on the system topic, "
                + "please enable the system topic first.")
    private boolean topicLevelPoliciesEnabled = true;

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "When enabled, all registered topic-policy listeners in a namespace are re-notified with the current"
                    + " topic policies after the namespace's topic-policy cache finishes its initial load. Topics load"
                    + " and apply their own policies when they are loaded, so this broadcast is normally redundant; it"
                    + " is only needed for custom plugins that register TopicPolicyListeners and depend on it for"
                    + " backwards compatibility. Disabled by default. Whatever this setting says, the listeners of a"
                    + " namespace are re-notified once when the broker, while it serves the namespace, has closed the"
                    + " namespace's __change_events reader and reads the topic again with a new one, for example"
                    + " after the reader stopped delivering (see topicPoliciesCacheInitTimeoutSeconds), because the"
                    + " topics that are already loaded missed the events that no reader delivered.")
    private boolean topicPolicyListenerReplayEnabled = false;

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = """
                    The class name of the topic policies service. There are 2 built-in implementations:
                    1. "org.apache.pulsar.broker.service.SystemTopicBasedTopicPoliciesService" (default)
                      It stores a topic's policies in the `__change_events` topic. If `systemTopicEnabled` is false,
                      the topic policies will just be disabled
                    2. "org.apache.pulsar.broker.service.MetadataStoreTopicPoliciesService"
                      It stores a topic's policies in the metadata store. If `systemTopicEnabled` is true and the
                      topic's namespace has a `__change_events` topic, the policies will still be stored in the
                      `__change_events` topic for backward compatibility.
                    """
    )
    private String topicPoliciesServiceClassName =
            "org.apache.pulsar.broker.service.SystemTopicBasedTopicPoliciesService";

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "List of interceptors for entry metadata.")
    private Set<String> brokerEntryMetadataInterceptors = new HashSet<>();

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "Enable or disable exposing broker entry metadata to client.")
    private boolean exposingBrokerEntryMetadataToClientEnabled = false;

    @Deprecated
    @FieldContext(
        category = CATEGORY_SERVER,
        deprecated = true,
        doc = "Deprecated. This setting has no effect and is retained for compatibility."
    )
    private boolean enableNamespaceIsolationUpdateOnTime = false;

    @FieldContext(category = CATEGORY_SERVER, doc = "Enable or disable strict bookie affinity.")
    private boolean strictBookieAffinityEnabled = false;

    /***** --- TLS. --- ****/
    @FieldContext(
        category = CATEGORY_TLS,
        doc = "Enable TLS"
    )
    @Deprecated
    private boolean tlsEnabled = false;
    @FieldContext(
        category = CATEGORY_TLS,
        doc = "Tls cert refresh duration in seconds. Set 0 to disable the background rotation "
            + "check, so the TLS material loaded at startup is kept until restart."
    )
    private long tlsCertRefreshCheckDurationSec = 300;
    @FieldContext(
        category = CATEGORY_TLS,
        doc = "Path for the TLS certificate file"
    )
    private String tlsCertificateFilePath;
    @FieldContext(
        category = CATEGORY_TLS,
        doc = "Path for the TLS private key file"
    )
    private String tlsKeyFilePath;
    @FieldContext(
        category = CATEGORY_TLS,
        doc = "Path for the trusted TLS certificate file"
    )
    private String tlsTrustCertsFilePath = "";
    @FieldContext(
        category = CATEGORY_TLS,
        doc = "Accept untrusted TLS certificate from client"
    )
    private boolean tlsAllowInsecureConnection = false;
    @FieldContext(
            category = CATEGORY_TLS,
            doc = "Whether the hostname is validated when the broker creates a TLS connection with other brokers"
                    + " (e.g. geo-replication and broker-to-broker lookup). Enabled by default since Pulsar 5.0"
                    + " (PIP-478): a peer broker whose certificate does not match its hostname/SAN is rejected."
    )
    private boolean tlsHostnameVerificationEnabled = true;
    @FieldContext(
        category = CATEGORY_TLS,
        doc = "Specify the tls protocols the broker will use to negotiate during TLS Handshake.\n\n"
            + "Example:- [TLSv1.3, TLSv1.2]"
    )
    private Set<String> tlsProtocols = new TreeSet<>();
    @FieldContext(
        category = CATEGORY_TLS,
        doc = "Specify the tls cipher the broker will use to negotiate during TLS Handshake.\n\n"
            + "Example:- [TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256]"
    )
    private Set<String> tlsCiphers = new TreeSet<>();
    @FieldContext(
            category = CATEGORY_TLS,
            doc = "TLS key exchange groups (a comma-separated list, in preference order) that"
                    + " the broker offers and accepts"
                    + " during the TLS handshake. Empty (the default) keeps the TLS engine defaults, which prefer"
                    + " the post-quantum hybrid X25519MLKEM768 on the OpenSSL engine, Conscrypt and recent JDKs."
                    + " Listing only post-quantum groups (for example X25519MLKEM768) requires post-quantum key"
                    + " exchange and rejects peers that do not support it: these groups exist only in TLS 1.3, so only"
                    + " TLS 1.3 is then enabled, and it is a configuration error to also enable an older version"
                    + " with the matching TLS protocols setting. Groups the TLS engine does not support are skipped"
                    + " with a warning.\n\n"
                    + "Example:- [X25519MLKEM768, x25519, secp256r1]"
    )
    private List<String> tlsNamedGroups = new ArrayList<>();
    @FieldContext(
        category = CATEGORY_TLS,
        deprecated = true,
        doc = "Deprecated: use tlsClientAuthMode=REQUIRE instead. Whether a trusted client certificate "
            + "is required; the connection is rejected if the client certificate is missing or not "
            + "trusted. Setting it to true together with tlsClientAuthMode=NONE or OPTIONAL is a "
            + "configuration error."
    )
    @Deprecated
    private boolean tlsRequireTrustedClientCertOnConnect = false;
    @FieldContext(
        category = CATEGORY_TLS,
        doc = "Whether the TLS listeners ask connecting clients for a certificate (TLS client "
            + "authentication): NONE does not request one, OPTIONAL requests one and accepts a "
            + "connection without it (a presented certificate must be trusted), REQUIRE requires a "
            + "trusted certificate.\n\n"
            + "When unset, it is REQUIRE if the deprecated tlsRequireTrustedClientCertOnConnect is "
            + "true, OPTIONAL if authentication is enabled with AuthenticationProviderTls among the "
            + "authenticationProviders, and NONE otherwise. A custom authentication provider that reads "
            + "the client certificate needs OPTIONAL or REQUIRE. Setting NONE while "
            + "AuthenticationProviderTls is enabled is a configuration error.\n\n"
            + "Requesting a certificate sends every client the names of all CAs in "
            + "tlsTrustCertsFilePath or tlsTrustStore, or of the JVM default trust store when neither is "
            + "set. With a large trust store, the TLS 1.3 handshake then spans several TLS records, which "
            + "some clients fail to handle, so the trust store should hold only the CAs that issue client "
            + "certificates."
    )
    private TlsClientAuthMode tlsClientAuthMode = null;
    @FieldContext(
            category = CATEGORY_TLS,
            doc = "PIP-478 TLS factory (PulsarTlsFactory) class name for the broker's server-side TLS "
                    + "(binary listener and web server; purposes BROKER/PROXY/WEB). An empty value or the "
                    + "literal 'default' selects the built-in DefaultBrokerTlsFactory composed from these "
                    + "tls* settings, otherwise the named class is instantiated via its public no-arg "
                    + "constructor. This is the only server TLS path; the removed PIP-337 sslFactoryPlugin "
                    + "keys are rejected at startup when set to a non-default value.")
    private String tlsFactoryClassName = "";
    @FieldContext(
            category = CATEGORY_TLS,
            doc = "PIP-478 configuration parameters for tlsFactoryClassName, passed to the factory as its "
                    + "init params. Accepts a JSON object or a comma-separated key=value list.")
    private String tlsFactoryConfig = "";

    /***** --- Authentication. --- ****/
    @FieldContext(
        category = CATEGORY_AUTHENTICATION,
        doc = "Enable authentication"
    )
    private boolean authenticationEnabled = false;

    @FieldContext(
        category = CATEGORY_AUTHENTICATION,
        doc = "Strictly enforce authentication method. If specified, Pulsar will only attempt to authenticate with "
                + "the provided method. If no method is provided, authentication fails."
    )
    private boolean strictAuthMethod = false;

    @FieldContext(
        category = CATEGORY_AUTHENTICATION,
        doc = "Authentication provider name list, which is a list of class names"
    )
    private Set<String> authenticationProviders = new TreeSet<>();

    @FieldContext(
        category = CATEGORY_AUTHENTICATION,
        doc = "Interval of time for checking for expired authentication credentials"
    )
    private int authenticationRefreshCheckSeconds = 60;

    @FieldContext(
        category = CATEGORY_AUTHORIZATION,
        doc = "Enforce authorization"
    )
    private boolean authorizationEnabled = false;
    @FieldContext(
        category = CATEGORY_AUTHORIZATION,
        doc = "Authorization provider fully qualified class-name"
    )
    private String authorizationProvider = PulsarAuthorizationProvider.class.getName();

    @FieldContext(
        category = CATEGORY_AUTHORIZATION,
        dynamic = true,
        doc = "Role names that are treated as `super-user`, meaning they will be able to"
            + " do all admin operations and publish/consume from all topics"
    )
    private Set<String> superUserRoles = new TreeSet<>();

    @FieldContext(
        category = CATEGORY_AUTHORIZATION,
        doc = "Role names that are treated as `proxy roles`. \n\nIf the broker sees"
            + " a request with role as proxyRoles - it will demand to see the original"
            + " client role or certificate.")
    private Set<String> proxyRoles = new TreeSet<>();

    @FieldContext(
        category = CATEGORY_AUTHORIZATION,
        doc = "If this flag is set then the broker authenticates the original Auth data"
            + " else it just accepts the originalPrincipal and authorizes it (if required)."
            + " Set false for TLS client-certificate authentication through a proxy, since the broker"
            + " receives the proxy certificate rather than the client certificate."
            + " Also set false for SASL authentication through a proxy, since the client-proxy handshake"
            + " cannot be replayed as a separate client-broker handshake.")
    private boolean authenticateOriginalAuthData = true;

    @FieldContext(
        category = CATEGORY_AUTHORIZATION,
        doc = "Allow wildcard matching in authorization\n\n"
            + "(wildcard matching only applicable if wildcard-char: * presents at first"
            + " or last position eg: *.pulsar.service, pulsar.service.*)")
    private boolean authorizationAllowWildcardsMatching = false;

    @FieldContext(
        category = CATEGORY_AUTHORIZATION,
        doc = "When this parameter is not empty, unauthenticated users perform as anonymousUserRole"
    )
    private String anonymousUserRole = null;

    @FieldContext(
        category =  CATEGORY_HTTP,
        doc = "If >0, it will reject all HTTP requests with bodies larged than the configured limit"
    )
    private long httpMaxRequestSize = -1;

    @FieldContext(
            category = CATEGORY_HTTP,
            doc = """
                The maximum size in bytes of the request header.
                Larger headers will allow for more and/or larger cookies plus larger form content encoded in a URL.
                However, larger headers consume more memory and can make a server more vulnerable to denial of service
                attacks.
              """
    )
    private int httpMaxRequestHeaderSize = 8 * 1024;

    @FieldContext(
            category = CATEGORY_HTTP,
            doc = """
                The maximum size in bytes of the response header.
                Larger headers will allow for larger response headers such as message properties
                in the Admin API message inspection endpoints (getMessageById, peekNthMessage,
                examineMessage). However, larger headers consume more memory and can make a server
                more vulnerable to denial of service attacks.
              """
    )
    private int httpMaxResponseHeaderSize = 8 * 1024;

    @FieldContext(
        category =  CATEGORY_HTTP,
        doc = "If true, the broker will reject all HTTP requests using the TRACE and TRACK verbs.\n"
        + " This setting may be necessary if the broker is deployed into an environment that uses http port\n"
        + " scanning and flags web servers allowing the TRACE method as insecure."
    )
    private boolean disableHttpDebugMethods = false;

    @FieldContext(
            category =  CATEGORY_HTTP,
            doc = "Enable the enforcement of limits on the incoming HTTP requests"
        )
    private boolean httpRequestsLimitEnabled = false;

    @FieldContext(
            category =  CATEGORY_HTTP,
            doc = "Max HTTP requests per seconds allowed. The excess of requests will be rejected with HTTP code 429 "
                    + "(Too many requests)"
        )
    private double httpRequestsMaxPerSecond = 100.0;

    @FieldContext(
            category =  CATEGORY_HTTP,
            dynamic = true,
            doc = "Admin API fail on unknown request parameter in request-body. see PIP-179. Default false."
        )
    private boolean httpRequestsFailOnUnknownPropertiesEnabled = false;

    @FieldContext(
        category = CATEGORY_SASL_AUTH,
        doc = "This is a regexp, which limits the range of possible ids which can connect to the Broker using SASL.\n"
            + " Default value is: \".*pulsar.*\", so only clients whose id contains 'pulsar' are allowed to connect."
    )
    private String saslJaasClientAllowedIds = SaslConstants.JAAS_CLIENT_ALLOWED_IDS_DEFAULT;

    @FieldContext(
        category = CATEGORY_SASL_AUTH,
        doc = "Service Principal, for login context name. Default value is \"PulsarBroker\"."
    )
    private String saslJaasServerSectionName = SaslConstants.JAAS_DEFAULT_BROKER_SECTION_NAME;

    @FieldContext(
            category = CATEGORY_SASL_AUTH,
            doc = "Path to file containing the secret to be used to SaslRoleTokenSigner\n"
                    + "The secret can be specified like:\n"
                    + "saslJaasServerRoleTokenSignerSecretPath=file:///my/saslRoleTokenSignerSecret.key."
    )
    private String saslJaasServerRoleTokenSignerSecretPath;

    @FieldContext(
        category = CATEGORY_SASL_AUTH,
        doc = "kerberos kinit command."
    )
    private String kinitCommand = "/usr/bin/kinit";

    @FieldContext(
            category = CATEGORY_SASL_AUTH,
            doc = "how often the broker expires the inflight SASL context."
    )
    private long inflightSaslContextExpiryMs = 30_000L;

    @FieldContext(
            category = CATEGORY_SASL_AUTH,
            doc = "Maximum number of inflight sasl context."
    )
    private long maxInflightSaslContext = 50_000L;

    /**** --- BookKeeper Client. --- ****/
    @FieldContext(
        category = CATEGORY_STORAGE_BK,
        doc = "Metadata service uri that bookkeeper is used for loading corresponding metadata driver"
            + " and resolving its metadata service location"
    )
    @Getter(AccessLevel.NONE)
    private String bookkeeperMetadataServiceUri;

    @FieldContext(
        category = CATEGORY_STORAGE_BK,
        doc = "Authentication plugin to use when connecting to bookies"
    )
    private String bookkeeperClientAuthenticationPlugin;
    @FieldContext(
        category = CATEGORY_STORAGE_BK,
        doc = "BookKeeper auth plugin implementation specifics parameters name and values"
    )
    private String bookkeeperClientAuthenticationParametersName;
    @FieldContext(
        category = CATEGORY_STORAGE_BK,
        doc = "Parameters for bookkeeper auth plugin"
    )
    @ToString.Exclude
    private String bookkeeperClientAuthenticationParameters;

    @FieldContext(
        category = CATEGORY_STORAGE_BK,
        doc = "Timeout for BK add / read operations"
    )
    private long bookkeeperClientTimeoutInSeconds = 30;
    @FieldContext(
        category = CATEGORY_STORAGE_BK,
        doc = "Speculative reads are initiated if a read request doesn't complete within"
            + " a certain time Using a value of 0, is disabling the speculative reads")
    private int bookkeeperClientSpeculativeReadTimeoutInMillis = 0;
    @FieldContext(
        category = CATEGORY_STORAGE_BK,
        doc = "Number of channels per bookie"
    )
    private int bookkeeperNumberOfChannelsPerBookie = 16;
    @FieldContext(
        dynamic = true,
        category = CATEGORY_STORAGE_BK,
        doc = "Use older Bookkeeper wire protocol with bookie"
    )
    private boolean bookkeeperUseV2WireProtocol = true;
    @FieldContext(
        category = CATEGORY_STORAGE_BK,
        doc = "Enable bookies health check. \n\n Bookies that have more than the configured"
            + " number of failure within the interval will be quarantined for some time."
            + " During this period, new ledgers won't be created on these bookies")
    private boolean bookkeeperClientHealthCheckEnabled = true;
    @FieldContext(
        category = CATEGORY_STORAGE_BK,
        doc = "Bookies health check interval in seconds"
    )
    private long bookkeeperClientHealthCheckIntervalSeconds = 60;
    @FieldContext(
        category = CATEGORY_STORAGE_BK,
        doc = "Bookies health check error threshold per check interval"
    )
    private long bookkeeperClientHealthCheckErrorThresholdPerInterval = 5;
    @FieldContext(
        category = CATEGORY_STORAGE_BK,
        doc = "Bookie health check quarantined time in seconds"
    )
    private long bookkeeperClientHealthCheckQuarantineTimeInSeconds = 1800;
    @FieldContext(
            category = CATEGORY_STORAGE_BK,
            doc = "bookie quarantine ratio to avoid all clients quarantine "
                    + "the high pressure bookie servers at the same time"
    )
    private double bookkeeperClientQuarantineRatio = 1.0;
    @FieldContext(
        category = CATEGORY_STORAGE_BK,
        doc = "Enable rack-aware bookie selection policy. \n\nBK will chose bookies from"
            + " different racks when forming a new bookie ensemble")
    private boolean bookkeeperClientRackawarePolicyEnabled = true;
    @FieldContext(
        category = CATEGORY_STORAGE_BK,
        doc = "Enable region-aware bookie selection policy. \n\nBK will chose bookies from"
            + " different regions and racks when forming a new bookie ensemble")
    private boolean bookkeeperClientRegionawarePolicyEnabled = false;
    @FieldContext(
        category = CATEGORY_STORAGE_BK,
        doc = "Minimum number of racks per write quorum. \n\nBK rack-aware bookie selection policy will try to"
            + " get bookies from at least 'bookkeeperClientMinNumRacksPerWriteQuorum' racks for a write quorum.")
    private int bookkeeperClientMinNumRacksPerWriteQuorum = 2;
    @FieldContext(
        category = CATEGORY_STORAGE_BK,
        doc = "Enforces rack-aware bookie selection policy to pick bookies from "
            + "'bookkeeperClientMinNumRacksPerWriteQuorum' racks for  a writeQuorum. \n\n"
            + "If BK can't find bookie then it would throw BKNotEnoughBookiesException instead of picking random one.")
    private boolean bookkeeperClientEnforceMinNumRacksPerWriteQuorum = false;
    @FieldContext(
        category = CATEGORY_STORAGE_BK,
        doc = "Enable/disable reordering read sequence on reading entries")
    private boolean bookkeeperClientReorderReadSequenceEnabled = true;
    @FieldContext(
        category = CATEGORY_STORAGE_BK,
        required = false,
        doc = "Enable bookie isolation by specifying a list of bookie groups to choose from. \n\n"
            + "Any bookie outside the specified groups will not be used by the broker")
    private String bookkeeperClientIsolationGroups;
    @FieldContext(
            category = CATEGORY_STORAGE_BK,
            required = false,
            doc = "Enable bookie secondary-isolation group if bookkeeperClientIsolationGroups doesn't have enough "
                    + "bookie available."
                )
    private String bookkeeperClientSecondaryIsolationGroups;

    @FieldContext(category = CATEGORY_STORAGE_BK, doc = "Set the interval to periodically check bookie info")
    private int bookkeeperClientGetBookieInfoIntervalSeconds = 60 * 60 * 24; // defaults to 24 hours

    @FieldContext(category = CATEGORY_STORAGE_BK, doc = "Set the interval to retry a failed bookie info lookup")
    private int bookkeeperClientGetBookieInfoRetryIntervalSeconds = 60;

    @FieldContext(category = CATEGORY_STORAGE_BK, doc = "Enable/disable having read operations for a ledger to be "
            + "sticky to a single bookie.\n"
            + "If this flag is enabled, the client will use one single bookie (by "
            + "preference) to read all entries for a ledger.")
    private boolean bookkeeperEnableStickyReads = true;

    @FieldContext(category = CATEGORY_STORAGE_BK, doc = "Set the client security provider factory class name. "
            + "Default: org.apache.bookkeeper.tls.TLSContextFactory")
    private String bookkeeperTLSProviderFactoryClass = "org.apache.bookkeeper.tls.TLSContextFactory";

    @FieldContext(category = CATEGORY_STORAGE_BK, doc = "Enable tls authentication with bookie")
    private boolean bookkeeperTLSClientAuthentication = false;

    @FieldContext(category = CATEGORY_STORAGE_BK, doc = "Supported type: PEM, JKS, PKCS12. Default value: PEM")
    private String bookkeeperTLSKeyFileType = "PEM";

    @FieldContext(category = CATEGORY_STORAGE_BK, doc = "Supported type: PEM, JKS, PKCS12. Default value: PEM")
    private String bookkeeperTLSTrustCertTypes = "PEM";

    @FieldContext(category = CATEGORY_STORAGE_BK, doc = "Path to file containing keystore password, "
            + "if the client keystore is password protected.")
    private String bookkeeperTLSKeyStorePasswordPath;

    @FieldContext(category = CATEGORY_STORAGE_BK, doc = "Path to file containing truststore password, "
            + "if the client truststore is password protected.")
    private String bookkeeperTLSTrustStorePasswordPath;

    @FieldContext(category = CATEGORY_STORAGE_BK, doc = "Path for the TLS private key file")
    private String bookkeeperTLSKeyFilePath;

    @FieldContext(category = CATEGORY_STORAGE_BK, doc = "Path for the TLS certificate file")
    private String bookkeeperTLSCertificateFilePath;

    @FieldContext(category = CATEGORY_STORAGE_BK, doc = "Path for the trusted TLS certificate file")
    private String bookkeeperTLSTrustCertsFilePath;

    @FieldContext(category = CATEGORY_STORAGE_BK, doc = "Tls cert refresh duration at bookKeeper-client in seconds (0 "
            + "to disable check)")
    private int bookkeeperTlsCertFilesRefreshDurationSeconds = 300;

    @FieldContext(category = CATEGORY_STORAGE_BK, doc = "Enable/disable disk weight based placement. Default is false")
    private boolean bookkeeperDiskWeightBasedPlacementEnabled = false;

    @FieldContext(category = CATEGORY_STORAGE_BK, doc = "Set the interval to check the need for sending an explicit "
            + "LAC")
    private int bookkeeperExplicitLacIntervalInMills = 0;

    @FieldContext(
        category = CATEGORY_STORAGE_BK,
        doc = "whether expose managed ledger client stats to prometheus"
    )
    private boolean bookkeeperClientExposeStatsToPrometheus = false;

    @FieldContext(
            category = CATEGORY_STORAGE_BK,
            doc = "whether limit per_channel_bookie_client metrics of bookkeeper client stats"
    )
    private boolean bookkeeperClientLimitStatsLogging = true;

    @FieldContext(
            category = CATEGORY_STORAGE_BK,
            doc = "Throttle value for bookkeeper client"
    )
    private int bookkeeperClientThrottleValue = 0;

    @FieldContext(
            category = CATEGORY_STORAGE_BK,
            doc = "Number of BookKeeper client worker threads. Default is Runtime.getRuntime().availableProcessors()"
    )
    private int bookkeeperClientNumWorkerThreads = Runtime.getRuntime().availableProcessors();

    @FieldContext(
            category = CATEGORY_STORAGE_BK,
            doc = "Number of BookKeeper client IO threads. Default is 4. Unless enableBusyWait is true, "
                    + "increase it when the busiest bookkeeper-io thread stays busy. Only used when "
                    + "bookkeeperClientSeparatedIoThreadsEnabled is true"
    )
    private int bookkeeperClientNumIoThreads = 4;

    @FieldContext(
            category = CATEGORY_STORAGE_BK,
            doc = "Use separated IO threads for BookKeeper client. Default is true, which will use dedicated "
                    + "BookKeeper IO threads"
    )
    private boolean bookkeeperClientSeparatedIoThreadsEnabled = true;

    /**** --- Managed Ledger. --- ****/
    @FieldContext(
        minValue = 1,
        category = CATEGORY_STORAGE_ML,
        doc = "Ensemble (E) size, Number of bookies to use for storing entries in a ledger.\n"
            + "Please notice that sticky reads enabled by bookkeeperEnableStickyReads=true aren’t used "
            + " unless ensemble size (E) equals write quorum (Qw) size."
    )
    private int managedLedgerDefaultEnsembleSize = 2;
    @FieldContext(
        minValue = 1,
        category = CATEGORY_STORAGE_ML,
        doc = "Write quorum (Qw) size, Replication factor for storing entries (messages) in a ledger."
    )
    private int managedLedgerDefaultWriteQuorum = 2;
    @FieldContext(
        minValue = 1,
        category = CATEGORY_STORAGE_ML,
        doc = "Ack quorum (Qa) size, Number of guaranteed copies "
               + "(acks to wait for before a write is considered completed)"
    )
    private int managedLedgerDefaultAckQuorum = 2;

    @FieldContext(minValue = 1,
            category = CATEGORY_STORAGE_ML,
            doc = "How frequently to flush the cursor positions that were accumulated due to rate limiting. (seconds)."
                    + " Default is 60 seconds")
    private int managedLedgerCursorPositionFlushSeconds = 60;

    @FieldContext(minValue = 1,
            category = CATEGORY_STORAGE_ML,
            doc = "How frequently to refresh the stats. (seconds). Default is 60 seconds")
    private int managedLedgerStatsPeriodSeconds = 60;

    //
    //
    @FieldContext(
        category = CATEGORY_STORAGE_ML,
        doc = "Default type of checksum to use when writing to BookKeeper. \n\nDefault is `CRC32C`."
            + " Other possible options are `CRC32`, `MAC` or `DUMMY` (no checksum)."
    )
    private DigestType managedLedgerDigestType = DigestType.CRC32C;

    @FieldContext(
            category = CATEGORY_STORAGE_ML,
            doc = "Default  password to use when writing to BookKeeper. \n\nDefault is ``."
        )
    @ToString.Exclude
    private String managedLedgerPassword = "";

    @FieldContext(
        minValue = 1,
        category = CATEGORY_STORAGE_ML,
        doc = "Max number of bookies to use when creating a ledger"
    )
    private int managedLedgerMaxEnsembleSize = 5;
    @FieldContext(
        minValue = 1,
        category = CATEGORY_STORAGE_ML,
        doc = "Max number of copies to store for each message"
    )
    private int managedLedgerMaxWriteQuorum = 5;
    @FieldContext(
        minValue = 1,
        category = CATEGORY_STORAGE_ML,
        doc = "Max number of guaranteed copies (acks to wait before write is complete)"
    )
    private int managedLedgerMaxAckQuorum = 5;
    @FieldContext(
        category = CATEGORY_STORAGE_ML,
        dynamic = true,
        doc = "Amount of memory to use for caching data payload in managed ledger. \n\nThis"
            + " memory is allocated from JVM direct memory and it's shared across all the topics"
            + " running in the same broker. By default, uses 1/5th of available direct memory")
    private int managedLedgerCacheSizeMB = Math.max(64,
            (int) (DirectMemoryUtils.jvmMaxDirectMemory() / 5 / (1024 * 1024)));

    @FieldContext(category = CATEGORY_STORAGE_ML, dynamic = true,
        doc = "Whether we should make a copy of the entry payloads when "
            + "inserting in cache. Without a copy, a cached entry keeps the buffer that it was received in allocated\n"
            + "while it stays in the cache. That is a buffer of the Netty connection that the entry arrived on, from\n"
            + "a client or from a bookie, such as a receive buffer or one that the TLS handler or the frame decoder\n"
            + "allocated, and it can be much larger than the entry. The cache size limit counts only\n"
            + "the entry's own size, so size-based eviction doesn't bound that memory, and\n"
            + "managedLedgerCacheEvictionExtendTTLOfEntriesWithRemainingExpectedReadsMaxTimes extends how long it\n"
            + "stays allocated. Dynamic updates apply to subsequent cache insertions; existing cached entries keep "
            + "their original buffers and are not cleared.")
    private boolean managedLedgerCacheCopyEntries = false;

    @FieldContext(category = CATEGORY_STORAGE_ML, doc = "Maximum buffer size in MB for bytes read from storage"
            + " (or from the cache). This is the memory retained by data read from storage (or cache) until it has"
            + " been delivered to the Consumer Netty channel. This provides backpressure for BookKeeper and tiered"
            + " storage reads, preventing the broker from having too many concurrent reads and running into Out of"
            + " Memory errors when there are multiple concurrent reads to multiple concurrent consumers.\n"
            + "When left unset (empty), it defaults to the greater of dispatcherMaxReadSizeBytes and 15% of"
            + " available JVM direct memory; dispatcherMaxReadSizeBytes is the minimum value so the limiter"
            + " can never block the completion of a single read.\n"
            + "Set to 0 to disable the feature.\n"
            + "Set to a value greater than 0 to use that many MB.")
    private Long managedLedgerMaxReadsInFlightSizeInMB = null;

    @FieldContext(
            category = CATEGORY_STORAGE_ML,
            doc = "Read ahead for cursors that read ranges of entries, such as subscriptions catching up with a"
                    + " backlog: when a cursor reads a range, the managed ledger also reads the next range of the"
                    + " same ledger into the entry cache, unless it's cached, so that the cursor's next read finds it"
                    + " in the cache or joins the read in progress instead of waiting for the storage. A cursor has at"
                    + " most one read ahead in progress; a read ahead takes no permits of"
                    + " managedLedgerMaxReadsInFlightSizeInMB that reads are waiting for, nor ones that would leave"
                    + " more than 70 % of the limit in use, and is skipped when the entry cache is at its eviction"
                    + " watermark (managedLedgerCacheEvictionWatermark). Set to false to disable it"
    )
    private boolean managedLedgerReadAheadEnabled = true;

    @FieldContext(category = CATEGORY_STORAGE_ML, doc = "Maximum time to wait for acquiring permits for max reads in "
            + "flight when managedLedgerMaxReadsInFlightSizeInMB is set (>0) and the limit is reached.")
    private long managedLedgerMaxReadsInFlightPermitsAcquireTimeoutMillis = 60000;

    @FieldContext(category = CATEGORY_STORAGE_ML, doc = "Maximum number of reads that can be queued for acquiring "
            + "permits for max reads in flight when managedLedgerMaxReadsInFlightSizeInMB is set (>0) and the limit "
            + "is reached.")
    private int managedLedgerMaxReadsInFlightPermitsAcquireQueueSize = 50000;

    @FieldContext(
        category = CATEGORY_STORAGE_ML,
        dynamic = true,
        doc = "Threshold to which bring down the cache level when eviction is triggered"
    )
    private double managedLedgerCacheEvictionWatermark = 0.9;
    @FieldContext(category = CATEGORY_STORAGE_ML,
            doc = "Configure the cache eviction frequency for the managed ledger cache.")
    @Deprecated
    private double managedLedgerCacheEvictionFrequency = 0;

    @FieldContext(category = CATEGORY_STORAGE_ML,
            doc = "Configure the cache eviction interval in milliseconds for the managed ledger cache, default is 10ms")
    private long managedLedgerCacheEvictionIntervalMs = 10;

    @FieldContext(category = CATEGORY_STORAGE_ML, dynamic = true, doc =
            "Controls time-to-live (TTL) for entries in the managed ledger (broker) cache.\n"
                    + "The TTL can be extended in two ways:\n"
                    + "1. When cacheEvictionByExpectedReadCount is enabled: TTL is extended for entries with "
                    + "remaining\n"
                    + "expected reads. The maximum number of extensions is controlled by\n"
                    + "managedLedgerCacheEvictionExtendTTLOfEntriesWithRemainingExpectedReadsMaxTimes.\n"
                    + "2. When cacheEvictionExtendTTLOfRecentlyAccessed is enabled: TTL is extended for entries\n"
                    + "accessed since the last expiration check.\n"
                    + "Default value is 1000ms.")
    private long managedLedgerCacheEvictionTimeThresholdMillis = 1000;

    @FieldContext(category = CATEGORY_STORAGE_ML, dynamic = true, doc = "Maximum number of times the cache can extend\n"
            + "the TTL of an entry that has remaining expected reads.\n"
            + "Only takes effect when cacheEvictionByExpectedReadCount is enabled.\n"
            + "This helps optimize cache efficiency for scenarios like:\n"
            + "- Key_Shared subscription replays\n"
            + "- Catch-up reads for lagging consumers\n"
            + "- Consumers temporarily falling behind the tail\n"
            + "Entries with remaining expected reads will have their TTL extended up to this many times\n"
            + "before being eligible for eviction. The TTL will be extended by\n"
            + "managedLedgerCacheEvictionTimeThresholdMillis each time. When the cache needs memory, size-based\n"
            + "eviction overrides this protection after requeuing an entry at most once per eviction pass. Both this\n"
            + "protection and the one of managedLedgerCacheEvictionExtendTTLOfRecentlyAccessed apply only in a\n"
            + "pass's first cycle through the cache's entries; after it, the pass removes entries in their order in\n"
            + "the queue. Entries added while a pass is running are past its first cycle, so that pass doesn't\n"
            + "requeue them.\n"
            + "Without managedLedgerCacheCopyEntries, a cached entry keeps the larger buffer that it was received in\n"
            + "allocated while its time to live is extended, so consider enabling copying before raising this value.\n"
            + "Default is 5.")
    private int managedLedgerCacheEvictionExtendTTLOfEntriesWithRemainingExpectedReadsMaxTimes = 5;

    @FieldContext(category = CATEGORY_STORAGE_ML, dynamic = true,
            doc = "Controls whether recently accessed entries in the managed ledger cache should have their "
                    + "lifetime extended before cache eviction.\n"
                    + "When enabled:\n"
                    + " - During eviction check, if an entry has been accessed since the last check, its expiration"
                    + " time will be extended by managedLedgerCacheEvictionTimeThresholdMillis\n"
                    + " - Makes the cache behave like a Least Recently Used (LRU) cache by keeping frequently "
                    + "accessed entries longer\n"
                    + " - Helps optimize performance for frequently accessed entries while still allowing old unused "
                    + "entries to be evicted\n"
                    + " - Minimum eviction time is 2x managedLedgerCacheEvictionTimeThresholdMillis\n"
                    + "When disabled:\n"
                    + " - Cache behaves more like a FIFO queue with time-based and size-based eviction\n"
                    + " - Minimum eviction time is managedLedgerCacheEvictionTimeThresholdMillis\n"
                    + "Default is false, to avoid extending cache retention for entries that have already been read."
    )
    private boolean managedLedgerCacheEvictionExtendTTLOfRecentlyAccessed = false;

    @FieldContext(category = CATEGORY_STORAGE_ML, dynamic = true,
            doc = "Enable the BookKeeper batch read API when reading entries from bookkeeper: a single RPC "
                    + "fetches multiple entries, reducing network overhead for sequential reads. Batch read "
                    + "requires the v2 wire protocol (bookkeeperUseV2WireProtocol) and BookKeeper's own batch "
                    + "read flag (bookkeeper_batchReadEnabled), checked on the BookKeeper client when a topic is "
                    + "loaded: regular reads are used otherwise, as well as for striped ledgers (where "
                    + "managedLedgerDefaultEnsembleSize differs from managedLedgerDefaultWriteQuorum) and for "
                    + "bookies without batch read support. Each batch read request is bounded by the size limit "
                    + "of the dispatcher read that triggered it (e.g. dispatcherMaxReadSizeBytes) and by the "
                    + "BookKeeper client's max frame size (maxMessageSize plus padding); a read needing more "
                    + "data is split into sequential batch read requests. Entries read this way are copied when "
                    + "inserted in the entry cache.")
    private boolean managedLedgerBatchReadEnabled = true;

    @FieldContext(category = CATEGORY_STORAGE_ML,
            doc = "Allow successful ordinary multi-entry managed-ledger read callbacks to complete on the current "
                    + "thread. Fully cached reads may complete before the read method returns. Set false to restore "
                    + "ledger-executor affinity, including bounded inline completion when already on that executor. "
                    + "False also restores the Exclusive/Failover cache-hit handoff used before PR #26619. "
                    + "The JVM-wide property pulsar.managedLedger.maxReadCompletionDepth limits nested inline "
                    + "callbacks in both modes when callbacks issue another read before returning "
                    + "(default 10, values below 1 use 1); set it at JVM startup. "
                    + "The depth accepts Integer.decode syntax, including hexadecimal and leading-zero octal. "
                    + "At the limit, enabled mode queues to the JVM common ForkJoinPool; disabled mode queues to "
                    + "the ledger executor. If common-pool parallelism is at most 1, both use the ledger executor. "
                    + "Common-pool parallelism normally uses available processors minus one (at least one); "
                    + "override it with -Djava.util.concurrent.ForkJoinPool.common.parallelism. "
                    + "A limit of 1 queues every subsequent completion in a nested cached-read chain. "
                    + "This is not a dynamic setting: the completion policy is captured when a managed "
                    + "ledger opens and does not change for already loaded topics. Failure callbacks, single-entry "
                    + "reads, and replay callbacks are unaffected.")
    private boolean managedLedgerReadEntriesCallbackInline = true;

    @FieldContext(category = CATEGORY_STORAGE_ML,
            dynamic = true,
            doc = "Maximum number of add entry requests handed over to the managed ledger's executor thread in one "
                    + "batch. Publishing threads queue adds for the ledger's executor, which takes them over in "
                    + "batches of up to this many adds and processes each batch before other tasks on that thread can "
                    + "run. A batch also stops before taking an entry that would exceed "
                    + "managedLedgerAddEntryHandoverMaxBatchBytesSize bytes. "
                    + "A larger value reduces scheduling overhead and contention between publishing threads under "
                    + "high publish rates, but keeps the executor thread occupied for longer per batch, which can "
                    + "delay add completions, reads and cursor notifications for the ledgers that share the thread. "
                    + "A smaller value favors those tasks over add throughput. Set to 0 or 1 to disable batching, so "
                    + "that each add is handed over to the executor as a task of its own. Updates apply to managed "
                    + "ledgers opened after the change; ledgers that are already open keep the value they opened with.")
    private int managedLedgerAddEntryHandoverMaxBatchItems = 1024;

    @FieldContext(category = CATEGORY_STORAGE_ML,
            dynamic = true,
            doc = "Maximum total entry size in bytes of a batch of add entry requests handed over to the "
                    + "managed ledger's executor thread. This keeps a ledger with large entries "
                    + "from occupying the executor thread for as long as a full batch of "
                    + "managedLedgerAddEntryHandoverMaxBatchItems adds would, which would delay add completions, "
                    + "reads and cursor notifications for the ledgers that share the thread. An entry larger than "
                    + "this runs in a batch of its own. Set to 0 to limit batches only by "
                    + "their number of adds. Updates apply to managed ledgers opened after the change; ledgers that "
                    + "are already open keep the value they opened with.")
    private long managedLedgerAddEntryHandoverMaxBatchBytesSize = 5 * 1024 * 1024;

    @FieldContext(category = CATEGORY_STORAGE_ML,
            doc = "Configure the threshold (in number of entries) from where a cursor should be considered 'backlogged'"
                    + " and thus should be set as inactive.\n"
                    + "Set to -1 to disable this behavior.\n"
                    + "This setting has no effect when cacheEvictionByExpectedReadCount is enabled.")
    private long managedLedgerCursorBackloggedThreshold = 1000;
    @FieldContext(
        category = CATEGORY_STORAGE_ML,
        doc = "Rate limit the amount of writes per second generated by consumer acking the messages"
    )
    private double managedLedgerDefaultMarkDeleteRateLimit = 1.0;
    @FieldContext(
            category = CATEGORY_STORAGE_ML,
            doc = "Max number of concurrent requests for deleting ledgers at broker level"
    )
    private int managedLedgerDeleteMaxConcurrentRequests = 1000;
    @FieldContext(
        category = CATEGORY_STORAGE_ML,
        dynamic = true,
        doc = "Allow automated creation of topics if set to true (default value)."
    )
    private boolean allowAutoTopicCreation = true;
    @FieldContext(
            category = CATEGORY_STORAGE_ML,
            dynamic = true,
            doc = "The type of topic that is allowed to be automatically created.(partitioned/non-partitioned)"
    )
    private TopicType allowAutoTopicCreationType = TopicType.NON_PARTITIONED;
    @FieldContext(category = CATEGORY_SERVER, dynamic = true,
            doc = "If 'strictSubscriptionNameVerification' is true, the new subscription name can only contain"
                + " (a-zA-Z_0-9) and these special chars -=:."
    )
    private boolean strictlyVerifySubscriptionName = false;
    @FieldContext(
        category = CATEGORY_STORAGE_ML,
        dynamic = true,
        doc = "Allow automated creation of subscriptions if set to true (default value)."
    )
    private boolean allowAutoSubscriptionCreation = true;
    @FieldContext(
            category = CATEGORY_STORAGE_ML,
            dynamic = true,
            doc = "The number of partitioned topics that is allowed to be automatically created"
                    + " if allowAutoTopicCreationType is partitioned."
    )
    private int defaultNumPartitions = 1;
    @FieldContext(
        category = CATEGORY_STORAGE_ML,
        doc = "The class of the managed ledger storage"
    )
    private String managedLedgerStorageClassName = "org.apache.pulsar.broker.ManagedLedgerClientFactory";
    @FieldContext(
        category = CATEGORY_STORAGE_ML,
        doc = "Number of threads to be used for managed ledger scheduled tasks"
    )
    private int managedLedgerNumSchedulerThreads = Runtime.getRuntime().availableProcessors();

    @FieldContext(
        category = CATEGORY_STORAGE_ML,
        doc = "Max number of entries to append to a ledger before triggering a rollover.\n\n"
            + "A ledger rollover is triggered after the min rollover time has passed"
            + " and one of the following conditions is true:"
            + " the max rollover time has been reached,"
            + " the max entries have been written to the ledger, or"
            + " the max ledger size has been written to the ledger")
    private int managedLedgerMaxEntriesPerLedger = 50000;
    @FieldContext(
        category = CATEGORY_STORAGE_ML,
        doc = "Minimum time between ledger rollover for a topic"
    )
    private int managedLedgerMinLedgerRolloverTimeMinutes = 10;
    @FieldContext(
        category = CATEGORY_STORAGE_ML,
        doc = "Maximum time before forcing a ledger rollover for a topic"
    )
    private int managedLedgerMaxLedgerRolloverTimeMinutes = 240;
    @FieldContext(
            category = CATEGORY_STORAGE_ML,
            doc = "Maximum ledger size before triggering a rollover for a topic (MB)"
    )
    private int managedLedgerMaxSizePerLedgerMbytes = 2048;
    @FieldContext(
        category = CATEGORY_STORAGE_OFFLOADING,
        doc = "Delay between a ledger being successfully offloaded to long term storage,"
            + " and the ledger being deleted from bookkeeper"
    )
    private long managedLedgerOffloadDeletionLagMs = TimeUnit.HOURS.toMillis(4);
    @FieldContext(
        category = CATEGORY_STORAGE_OFFLOADING,
        doc = "The number of bytes before triggering automatic offload to long term storage"
    )
    private long managedLedgerOffloadAutoTriggerSizeThresholdBytes = -1L;
    @FieldContext(
        category = CATEGORY_STORAGE_OFFLOADING,
        doc = "The threshold to triggering automatic offload to long term storage"
    )
    private long managedLedgerOffloadThresholdInSeconds = -1L;
    @FieldContext(
        category = CATEGORY_STORAGE_OFFLOADING,
        doc = "The number of bytes permitted per second to read from bookies for offloading on this broker."
                + " A non-positive value disables offload read throttling."
    )
    private long managedLedgerOffloadFlowPermitsPerSecond = -1;
    @FieldContext(
        category = CATEGORY_STORAGE_OFFLOADING,
        doc = "Trigger offload on topic load or not. Default is false"
    )
    private boolean triggerOffloadOnTopicLoad = false;
    @FieldContext(
        category = CATEGORY_STORAGE_ML,
        doc = "Max number of entries to append to a cursor ledger"
    )
    private int managedLedgerCursorMaxEntriesPerLedger = 50000;
    @FieldContext(
        category = CATEGORY_STORAGE_ML,
        doc = "Max time before triggering a rollover on a cursor ledger"
    )
    private int managedLedgerCursorRolloverTimeInSeconds = 14400;

    @FieldContext(
            category = CATEGORY_STORAGE_ML,
            dynamic = true,
            doc = "When resetting a subscription by timestamp, the broker will use the"
                    + " ledger closing timestamp metadata to determine the range of ledgers"
                    + " to search for the message where the subscription position is reset to. "
                    + " Since by default, the search condition is based on the message publish time provided by the "
                    + " client at the publish time, there will be some clock skew between the ledger closing timestamp "
                    + " metadata and the publish time."
                    + " This configuration is used to set the max clock skew between the ledger closing"
                    + " timestamp and the message publish time for finding the range of ledgers to open for searching."
                    + " The default value is 60000 milliseconds (60 seconds). When set to -1, the broker will not"
                    + " use the ledger closing timestamp metadata to determine the range of ledgers to search for the"
                    + " message."
    )
    private int managedLedgerCursorResetLedgerCloseTimestampMaxClockSkewMillis = 60000;

    @FieldContext(
        category = CATEGORY_STORAGE_ML,
        doc = "Max number of `acknowledgment holes` that are going to be persistently stored.\n\n"
            + "When acknowledging out of order, a consumer will leave holes that are supposed"
            + " to be quickly filled by acking all the messages. The information of which"
            + " messages are acknowledged is persisted by compressing in `ranges` of messages"
            + " that were acknowledged. After the max number of ranges is reached, the information"
            + " will only be tracked in memory and messages will be redelivered in case of"
            + " crashes.\n"
            + "Note: when managedLedgerPersistIndividualAckAsLongArray is enabled (the default), the persisted"
            + " size is bounded by the backlog size (the range of entries the cursor spans), not by this max"
            + " number of unacked ranges. For BookKeeper ledger storage, with the default broker maxMessageSize"
            + " and BookKeeper nettyMaxFrameSizeBytes, the state fits a backlog of about 30M entries (excluding"
            + " the managedLedgerMaxBatchDeletedIndexToPersist storage, whose size is instead relative to the"
            + " number of acknowledgment holes).")
    private int managedLedgerMaxUnackedRangesToPersist = 200000;

    @FieldContext(category = CATEGORY_STORAGE_ML,
            doc = "Maximum number of partially acknowledged batch messages per subscription that will have their batch "
                + "deleted indexes persisted. Batch deleted index state is handled when "
                + "acknowledgmentAtBatchIndexLevelEnabled=true.\n\n"
                + "When this limit is exceeded, remaining batch message containing the batch deleted indexes will "
                + "only be tracked in memory. In case of broker restarts or load balancing events, the batch "
                + "deleted indexes will be cleared while redelivering the messages to consumers.")
    private int managedLedgerMaxBatchDeletedIndexToPersist = 200000;

    @FieldContext(category = CATEGORY_STORAGE_ML,
            doc = "When storing acknowledgement state, choose a more compact serialization format that stores"
                    + " individual acknowledgements as a bitmap which is serialized to an array of long values.")
    private boolean managedLedgerPersistIndividualAckAsLongArray = true;

    @FieldContext(
        category = CATEGORY_STORAGE_ML,
        doc = "If enabled, the maximum \"acknowledgment holes\" will not be limited and \"acknowledgment holes\" "
                + "are stored in multiple entries.")
    private boolean persistentUnackedRangesWithMultipleEntriesEnabled = false;
    @Deprecated
    @FieldContext(
        category = CATEGORY_STORAGE_ML,
        deprecated = true,
        doc = "Max number of `acknowledgment holes` that can be stored in Zookeeper.\n\n"
            + "If number of unack message range is higher than this limit then broker will persist"
            + " unacked ranges into bookkeeper to avoid additional data overhead into zookeeper.\n"
            + "@deprecated - use managedLedgerMaxUnackedRangesToPersistInMetadataStore.")
    private int managedLedgerMaxUnackedRangesToPersistInZooKeeper = -1;
    @FieldContext(
            category = CATEGORY_STORAGE_ML,
            doc = "Max number of `acknowledgment holes` that can be stored in MetadataStore.\n\n"
                    + "If number of unack message range is higher than this limit then broker will persist"
                    + " unacked ranges into bookkeeper to avoid additional data overhead into MetadataStore.")
    private int managedLedgerMaxUnackedRangesToPersistInMetadataStore = 200000;
    @FieldContext(
        dynamic = true,
        category = CATEGORY_STORAGE_ML,
        doc = "After enabling this feature, Pulsar will stop delivery messages to clients if the cursor metadata is"
            + " too large to persist, it will help to reduce the duplicates caused by the ack state that can not be"
            + " fully persistent. Default false.")
    private boolean dispatcherPauseOnAckStatePersistentEnabled = false;
    @FieldContext(
        dynamic = true,
        category = CATEGORY_STORAGE_ML,
        doc = "Skip reading non-recoverable/unreadable data-ledger under managed-ledger's list.\n\n"
            + " It helps when data-ledgers gets corrupted at bookkeeper and managed-cursor is stuck at that ledger."
    )
    private boolean autoSkipNonRecoverableData = false;
    @FieldContext(
        dynamic = true,
        category = CATEGORY_STORAGE_ML,
        doc = "Skip managed ledger failure to forcefully recover managed ledger.\n\n"
            + " A cursor whose cursor ledger fails to open or read is rewound to the mark-delete position last"
            + " saved in the cursor metadata, so the messages acknowledged after it are delivered again. A last"
            + " data ledger whose recovery fails, even because bookies are only down temporarily, is skipped,"
            + " so its messages are lost; it is left in BookKeeper. Pending ack replay records a skip through the"
            + " recovery boundary for missing data or a ledger that stays unavailable after three retries."
            + " Later loads honor the skip. Messages covered by a skipped ack or a discarded pending cumulative ack"
            + " may be redelivered."
            + " Enable it only for disaster recovery."
    )
    private boolean managedLedgerForceRecovery = false;
    @FieldContext(
        dynamic = true,
        category = CATEGORY_STORAGE_ML,
        doc = "Skip schema ledger failure to forcefully recover topic successfully."
    )
    private boolean schemaLedgerForceRecovery = false;
    @FieldContext(
        category = CATEGORY_STORAGE_ML,
        doc = "operation timeout while updating managed-ledger metadata."
    )
    private long managedLedgerMetadataOperationsTimeoutSeconds = 60;

    @FieldContext(
            category = CATEGORY_STORAGE_ML,
            doc = "Read entries timeout when broker tries to read messages from bookkeeper "
                    + "(0 to disable it)"
        )
    private long managedLedgerReadEntryTimeoutSeconds = 0;

    @FieldContext(category = CATEGORY_STORAGE_ML,
            doc = "Add entry timeout when broker tries to publish message to bookkeeper.(0 to disable it)")
    private long managedLedgerAddEntryTimeoutSeconds = 0;

    @FieldContext(
            category = CATEGORY_STORAGE_ML,
            doc = "Managed ledger prometheus stats latency rollover seconds"
    )
    private int managedLedgerPrometheusStatsLatencyRolloverSeconds = 60;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_STORAGE_ML,
            doc = "Whether trace managed ledger task execution time"
    )
    private boolean managedLedgerTraceTaskExecution = true;

    @FieldContext(category = CATEGORY_STORAGE_ML,
            doc = "How long, in milliseconds, a cursor, such as that of a subscription, waits before it checks "
                    + "again when it finds no new messages to read. If there are still none then, it is notified "
                    + "when the next message is stored.\n"
                    + "The delay lets messages that arrive close together be read and dispatched together. It can "
                    + "add about its own length to the end-to-end latency of consumers that keep up with the "
                    + "topic.\n"
                    + "A smaller value can lower that latency, but can lead to more frequent reads and dispatches. "
                    + "This can cost more CPU in the broker and in the consuming applications, and may degrade "
                    + "consumption throughput. How much depends on the workload.\n"
                    + "With 0, the cursor is notified of new messages without this delay. Default is 10.")
    private int managedLedgerNewEntriesCheckDelayInMillis = 10;

    @FieldContext(category = CATEGORY_STORAGE_ML,
            doc = "Read priority when ledgers exists in both bookkeeper and the second layer storage.")
    private String managedLedgerDataReadPriority = OffloadedReadPriority.TIERED_STORAGE_FIRST
            .getValue();

    @FieldContext(category = CATEGORY_STORAGE_ML,
            doc = "ManagedLedgerInfo compression type, option values (NONE, LZ4, ZLIB, ZSTD, SNAPPY). \n"
                    + "If value is invalid or NONE, then save the ManagedLedgerInfo bytes data directly.")
    private String managedLedgerInfoCompressionType = "LZ4";

    @FieldContext(category = CATEGORY_STORAGE_ML,
            doc = "ManagedLedgerInfo compression size threshold (bytes), "
                    + "only compress metadata when origin size more then this value.\n"
                    + "0 means compression will always apply.\n")
    private long managedLedgerInfoCompressionThresholdInBytes = 16 * 1024;


    @FieldContext(category = CATEGORY_STORAGE_ML,
            doc = "ManagedCursorInfo compression type, option values (NONE, LZ4, ZLIB, ZSTD, SNAPPY). \n"
                    + "If value is NONE, then save the ManagedCursorInfo bytes data directly.")
    private String managedCursorInfoCompressionType = "LZ4";


    @FieldContext(category = CATEGORY_STORAGE_ML,
            doc = "ManagedCursorInfo compression size threshold (bytes), "
                    + "only compress metadata when origin size more then this value.\n"
                    + "0 means compression will always apply.\n")
    private long managedCursorInfoCompressionThresholdInBytes = 16 * 1024;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_STORAGE_ML,
            doc = "Minimum cursors that must be in backlog state to cache and reuse the read entries."
                    + "(Default =0 to disable backlog reach cache)\n"
                    + "This has no effect when cacheEvictionByExpectedReadCount is enabled."
    )
    private int managedLedgerMinimumBacklogCursorsForCaching = 0;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_STORAGE_ML,
            doc = "Minimum backlog entries for any cursor before start caching reads\n"
                    + "This has no effect when cacheEvictionByExpectedReadCount is enabled."
    )
    private int managedLedgerMinimumBacklogEntriesForCaching = 1000;
    @FieldContext(
            dynamic = true,
            category = CATEGORY_STORAGE_ML,
            doc = "Maximum backlog entry difference to prevent caching entries that can't be reused\n"
                    + "This has no effect when cacheEvictionByExpectedReadCount is enabled."
    )
    private int managedLedgerMaxBacklogBetweenCursorsForCaching = 1000;

    /*** --- Load balancer. --- ****/
     @FieldContext(
            category = CATEGORY_LOAD_BALANCER,
            doc = "Enable load balancer"
    )
    private boolean loadBalancerEnabled = true;
    @Deprecated
    @FieldContext(
            category = CATEGORY_LOAD_BALANCER,
            deprecated = true,
            doc = "load placement strategy[weightedRandomSelection/leastLoadedServer] (only used by "
                    + "SimpleLoadManagerImpl)"
    )
    private String loadBalancerPlacementStrategy = "leastLoadedServer"; // weighted random selection

    @FieldContext(
            category = CATEGORY_LOAD_BALANCER,
            dynamic = true,
            doc = "load balance load shedding strategy "
                + "(It requires broker restart if value is changed using dynamic config). "
                + "Default is AvgShedder since 5.0.0 (ThresholdShedder was the default from 2.10.0 to 4.x). "
                + "AvgShedder implements both the shedding and the placement strategy and must be paired with "
                + "loadBalancerLoadPlacementStrategy=AvgShedder; when a different shedding strategy is configured, "
                + "an AvgShedder placement strategy falls back to LeastLongTermMessageRate."
    )
    private String loadBalancerLoadSheddingStrategy = "org.apache.pulsar.broker.loadbalance.impl.AvgShedder";

    @FieldContext(
            category = CATEGORY_LOAD_BALANCER,
            doc = "When [current usage < average usage - threshold], "
                    + "the broker with the highest load will be triggered to unload"
    )
    private boolean lowerBoundarySheddingEnabled = false;

    @FieldContext(
            category = CATEGORY_LOAD_BALANCER,
            doc = "load balance placement strategy. "
                    + "Default is AvgShedder since 5.0.0 (LeastLongTermMessageRate before), which binds placement to "
                    + "the AvgShedder shedding strategy so that unloaded bundles land on the broker the shedder "
                    + "chose for them. It only takes effect together with "
                    + "loadBalancerLoadSheddingStrategy=AvgShedder; with any other shedding strategy the broker "
                    + "falls back to LeastLongTermMessageRate placement and logs a warning."
    )
    private String loadBalancerLoadPlacementStrategy =
            "org.apache.pulsar.broker.loadbalance.impl.AvgShedder";

    @FieldContext(
        dynamic = true,
        category = CATEGORY_LOAD_BALANCER,
        doc = "Percentage of change to trigger load report update"
    )
    private int loadBalancerReportUpdateThresholdPercentage = 10;
    @FieldContext(
        dynamic = true,
        category = CATEGORY_LOAD_BALANCER,
        doc = "maximum interval to update load report"
    )
    private int loadBalancerReportUpdateMinIntervalMillis = 5000;
    @FieldContext(
            category = CATEGORY_LOAD_BALANCER,
            dynamic = true,
            doc = "Min delay of load report to collect, in minutes"
    )
    private int loadBalancerReportUpdateMaxIntervalMinutes = 15;
    @FieldContext(
        category = CATEGORY_LOAD_BALANCER,
        dynamic = true,
        doc = "Frequency of report to collect, in minutes"
    )
    private int loadBalancerHostUsageCheckIntervalMinutes = 1;
    @FieldContext(
        dynamic = true,
        category = CATEGORY_LOAD_BALANCER,
        doc = "Enable/disable automatic bundle unloading for load-shedding"
    )
    private boolean loadBalancerSheddingEnabled = true;
    @FieldContext(
        category = CATEGORY_LOAD_BALANCER,
        dynamic = true,
        doc = "Load shedding interval. \n\nBroker periodically checks whether some traffic"
            + " should be offload from some over-loaded broker to other under-loaded brokers"
    )
    private int loadBalancerSheddingIntervalMinutes = 1;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_LOAD_BALANCER,
            doc = "Enable/disable distributing bundles evenly across brokers when a bundle is assigned. "
                    + "When enabled, the candidate brokers for a new assignment are first narrowed to those "
                    + "owning the fewest bundles of that namespace, before the placement strategy runs. This "
                    + "overrides load-aware placement and can discard the destination the AvgShedder shedding "
                    + "strategy planned for an unloaded bundle, so it is disabled by default since 5.0.0 "
                    + "(it was enabled before). Bundles of the system namespace are always distributed evenly."
    )
    private boolean loadBalancerDistributeBundlesEvenlyEnabled = false;

    @FieldContext(
        category = CATEGORY_LOAD_BALANCER,
        dynamic = true,
        doc = "Prevent the same topics to be shed and moved to other broker more than"
            + " once within this timeframe"
    )
    private long loadBalancerSheddingGracePeriodMinutes = 30;
    @FieldContext(
        category = CATEGORY_LOAD_BALANCER,
        deprecated = true,
        doc = "Usage threshold to determine a broker as under-loaded (only used by SimpleLoadManagerImpl)"
    )
    @Deprecated
    private int loadBalancerBrokerUnderloadedThresholdPercentage = 50;
    @FieldContext(
        dynamic = true,
        category = CATEGORY_LOAD_BALANCER,
        doc = "Usage threshold to allocate max number of topics to broker"
    )
    private int loadBalancerBrokerMaxTopics = 50000;

    @FieldContext(
        dynamic = true,
        category = CATEGORY_LOAD_BALANCER,
        doc = "Usage threshold to determine a broker as over-loaded"
    )
    private int loadBalancerBrokerOverloadedThresholdPercentage = 85;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_LOAD_BALANCER,
            doc = "Usage threshold to determine a broker whether to start threshold shedder"
    )
    private int loadBalancerBrokerThresholdShedderPercentage = 10;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_LOAD_BALANCER,
            doc = "Average resource usage difference threshold to determine a broker whether to be a best candidate in "
                    + "LeastResourceUsageWithWeight.(eg: broker1 with 10% resource usage with weight "
                    + "and broker2 with 30% and broker3 with 80% will have 40% average resource usage. "
                    + "The placement strategy can select broker1 and broker2 as best candidates.)"
    )
    private int loadBalancerAverageResourceUsageDifferenceThresholdPercentage = 10;


    @FieldContext(
            dynamic = true,
            category = CATEGORY_LOAD_BALANCER,
            doc = "In FlowOrQpsEquallyDivideBundleSplitAlgorithm,"
                    + " if msgRate >= loadBalancerNamespaceBundleMaxMsgRate * "
                    + " (100 + flowOrQpsDifferenceThresholdPercentage)/100.0 "
                    + " or throughput >=  loadBalancerNamespaceBundleMaxBandwidthMbytes * "
                    + " (100 + flowOrQpsDifferenceThresholdPercentage)/100.0, "
                    + " execute split bundle"
    )
    private int flowOrQpsDifferenceThresholdPercentage = 10;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_LOAD_BALANCER,
            doc = "The low threshold for the difference between the highest and lowest loaded brokers."
    )
    private int loadBalancerAvgShedderLowThreshold = 15;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_LOAD_BALANCER,
            doc = "The high threshold for the difference between the highest and lowest loaded brokers."
    )
    private int loadBalancerAvgShedderHighThreshold = 40;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_LOAD_BALANCER,
            doc = "The number of times the low threshold is triggered before the bundle is unloaded."
    )
    private int loadBalancerAvgShedderHitCountLowThreshold = 8;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_LOAD_BALANCER,
            doc = "The number of times the high threshold is triggered before the bundle is unloaded."
    )
    private int loadBalancerAvgShedderHitCountHighThreshold = 2;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_LOAD_BALANCER,
            doc = "In the UniformLoadShedder and AvgShedder strategy, the minimum message that triggers unload."
    )
    private int minUnloadMessage = 1000;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_LOAD_BALANCER,
            doc = "In the UniformLoadShedder and AvgShedder strategy, the minimum throughput that triggers unload."
    )
    private int minUnloadMessageThroughput = 1 * 1024 * 1024;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_LOAD_BALANCER,
            doc = "In the UniformLoadShedder and AvgShedder strategy, the maximum unload ratio: the share of "
                    + "the load difference between the highest and the lowest loaded broker that is moved in one "
                    + "shedding cycle. Default is 0.5 since 5.0.0 (0.2 before), which lets AvgShedder equalize "
                    + "the load of the two brokers in a single cycle."
    )
    private double maxUnloadPercentage = 0.5;

    @FieldContext(
        dynamic = true,
        category = CATEGORY_LOAD_BALANCER,
        doc = "Message-rate percentage threshold between highest and least loaded brokers for "
                + "uniform load shedding. (eg: broker1 with 50K msgRate and broker2 with 30K msgRate "
                + "will have 66% msgRate difference and load balancer can unload bundles from broker-1 "
                + "to broker-2)"
    )
    private double loadBalancerMsgRateDifferenceShedderThreshold = 50;
    @FieldContext(
        dynamic = true,
        category = CATEGORY_LOAD_BALANCER,
        doc = "Message-throughput threshold between highest and least loaded brokers for "
                + "uniform load shedding. (eg: broker1 with 450MB msgRate and broker2 with 100MB msgRate "
                + "will have 4.5 times msgThroughout difference and load balancer can unload bundles "
                + "from broker-1 to broker-2)"
    )
    private double loadBalancerMsgThroughputMultiplierDifferenceShedderThreshold = 4;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_LOAD_BALANCER,
            doc = "In each shedding round of UniformLoadShedder or AvgShedder, the maximum number of bundles"
                    + " that can be unloaded. The default value is -1, which means no limit"
    )
    private int maxUnloadBundleNumPerShedding = -1;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_LOAD_BALANCER,
            doc = "Resource history Usage Percentage When adding new resource usage info"
    )
    private double loadBalancerHistoryResourcePercentage = 0.9;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_LOAD_BALANCER,
            doc = "BandwidthIn Resource Usage Weight"
    )
    private double loadBalancerBandwidthInResourceWeight = 1.0;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_LOAD_BALANCER,
            doc = "BandwidthOut Resource Usage Weight"
    )
    private double loadBalancerBandwidthOutResourceWeight = 1.0;

    @Deprecated
    @FieldContext(
            dynamic = true,
            category = CATEGORY_LOAD_BALANCER,
            doc = "BandwidthIn Resource Usage Weight, Deprecated: Use loadBalancerBandwidthInResourceWeight"
    )
    private double loadBalancerBandwithInResourceWeight = 1.0;

    @Deprecated
    @FieldContext(
            dynamic = true,
            category = CATEGORY_LOAD_BALANCER,
            doc = "BandwidthOut Resource Usage Weight, Deprecated: Use loadBalancerBandwidthOutResourceWeight"
    )
    private double loadBalancerBandwithOutResourceWeight = 1.0;

    /**
     * Get the load balancer bandwidth in resource weight.
     * To be compatible with the old configuration, we still support the old configuration.
     * If a configuration is not the default configuration, use that configuration.
     * If both the new and the old are configured different from the default value, use the new one.
     * @return
     */
    public double getLoadBalancerBandwidthInResourceWeight() {
        if (loadBalancerBandwidthInResourceWeight != 1.0) {
            return loadBalancerBandwidthInResourceWeight;
        }
        if (loadBalancerBandwithInResourceWeight != 1.0) {
            return loadBalancerBandwithInResourceWeight;
        }
        return 1.0;
    }

    public double getLoadBalancerBandwidthOutResourceWeight() {
        if (loadBalancerBandwidthOutResourceWeight != 1.0) {
            return loadBalancerBandwidthOutResourceWeight;
        }
        if (loadBalancerBandwithOutResourceWeight != 1.0) {
            return loadBalancerBandwithOutResourceWeight;
        }
        return 1.0;
    }

    @FieldContext(
            dynamic = true,
            category = CATEGORY_LOAD_BALANCER,
            doc = "CPU Resource Usage Weight"
    )
    private double loadBalancerCPUResourceWeight = 1.0;

    @Deprecated(since = "3.0.0")
    @FieldContext(
            dynamic = true,
            category = CATEGORY_LOAD_BALANCER,
            doc = "Memory Resource Usage Weight. Deprecated: Memory is no longer used as a load balancing item.",
            deprecated = true
    )
    private double loadBalancerMemoryResourceWeight = 0;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_LOAD_BALANCER,
            doc = "Direct Memory Resource Usage Weight. Direct memory usage cannot accurately reflect the "
                    + "machine's load, and it is not recommended to use it to score the machine's load."
    )
    private double loadBalancerDirectMemoryResourceWeight = 0;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_LOAD_BALANCER,
            doc = "Bundle unload minimum throughput threshold (MB)"
    )
    private double loadBalancerBundleUnloadMinThroughputThreshold = 10;

    @FieldContext(
        category = CATEGORY_LOAD_BALANCER,
        doc = "Interval to flush dynamic resource quota to ZooKeeper"
    )
    private int loadBalancerResourceQuotaUpdateIntervalMinutes = 15;
    @FieldContext(
        category = CATEGORY_LOAD_BALANCER,
        minValue = 0,
        doc = "Maximum number of bundle and broker time-average metadata writes per batch on the "
                + "ModularLoadManagerImpl leader. Zero (default) submits the whole round at once. Set a positive "
                + "value, for example 32, to pace large clusters and avoid a burst of metadata store writes."
    )
    private int loadBalancerLoadDataWriteBatchSize = 0;
    @FieldContext(
        category = CATEGORY_LOAD_BALANCER,
        minValue = 0,
        doc = "Delay in milliseconds between completion of one load data write batch and the next batch "
                + "on the ModularLoadManagerImpl leader. Applies only when loadBalancerLoadDataWriteBatchSize "
                + "is positive. Zero disables the delay."
    )
    private long loadBalancerLoadDataWriteBatchDelayMillis = 100;
    @Deprecated
    @FieldContext(
        category = CATEGORY_LOAD_BALANCER,
        deprecated = true,
        doc = "Usage threshold to determine a broker is having just right level of load"
            + " (only used by SimpleLoadManagerImpl)"
    )
    private int loadBalancerBrokerComfortLoadLevelPercentage = 65;
    @FieldContext(
        dynamic = true,
        category = CATEGORY_LOAD_BALANCER,
        doc = "enable/disable automatic namespace bundle split"
    )
    private boolean loadBalancerAutoBundleSplitEnabled = true;
    @FieldContext(
        dynamic = true,
        category = CATEGORY_LOAD_BALANCER,
        doc = "enable/disable automatic unloading of split bundles"
    )
    private boolean loadBalancerAutoUnloadSplitBundlesEnabled = true;
    @FieldContext(
        category = CATEGORY_LOAD_BALANCER,
        dynamic = true,
        doc = "maximum topics in a bundle, otherwise bundle split will be triggered"
    )
    private int loadBalancerNamespaceBundleMaxTopics = 1000;
    @FieldContext(
        category = CATEGORY_LOAD_BALANCER,
        dynamic = true,
        doc = "maximum sessions (producers + consumers) in a bundle, otherwise bundle split will be triggered"
                + "(disable threshold check with value -1)"
    )
    private int loadBalancerNamespaceBundleMaxSessions = 1000;
    @FieldContext(
        category = CATEGORY_LOAD_BALANCER,
        dynamic = true,
        doc = "maximum msgRate (in + out) in a bundle, otherwise bundle split will be triggered"
    )
    private int loadBalancerNamespaceBundleMaxMsgRate = 30000;
    @FieldContext(
        category = CATEGORY_LOAD_BALANCER,
        dynamic = true,
        doc = "maximum bandwidth (in + out) in a bundle, otherwise bundle split will be triggered"
    )
    private int loadBalancerNamespaceBundleMaxBandwidthMbytes = 100;
    @FieldContext(
        category = CATEGORY_LOAD_BALANCER,
        dynamic = true,
        doc = "maximum number of bundles in a namespace"
    )
    private int loadBalancerNamespaceMaximumBundles = 128;
    @FieldContext(
        dynamic = true,
        category = CATEGORY_LOAD_BALANCER,
        doc = "Name of load manager to use"
    )
    private String loadManagerClassName = "org.apache.pulsar.broker.loadbalance.impl.ModularLoadManagerImpl";

    @FieldContext(
            dynamic = true,
            category = CATEGORY_LOAD_BALANCER,
            doc = "When load manager migration is enabled, the broker will redirect requests to another broker if the "
                    + "load manager on the current broker is not using the load manager of the latest service "
                    + "lookup data available in the metadata store."
    )
    private boolean loadManagerMigrationEnabled = false;

    @FieldContext(category = CATEGORY_LOAD_BALANCER, doc = "Name of topic bundle assignment strategy to use")
    private String topicBundleAssignmentStrategy =
            "org.apache.pulsar.common.naming.ConsistentHashingTopicBundleAssigner";
    @FieldContext(
        dynamic = true,
        category = CATEGORY_LOAD_BALANCER,
        doc = "Supported algorithms name for namespace bundle split"
    )
    private List<String> supportedNamespaceBundleSplitAlgorithms = Lists.newArrayList("range_equally_divide",
            "topic_count_equally_divide", "specified_positions_divide", "flow_or_qps_equally_divide");
    @FieldContext(
        dynamic = true,
        category = CATEGORY_LOAD_BALANCER,
        doc = "Default algorithm name for namespace bundle split"
    )
    private String defaultNamespaceBundleSplitAlgorithm = "range_equally_divide";
    @FieldContext(
        category = CATEGORY_LOAD_BALANCER,
        doc = "Option to override the auto-detected network interfaces max speed"
    )
    private Optional<Double> loadBalancerOverrideBrokerNicSpeedGbps = Optional.empty();
    @FieldContext(
            category = CATEGORY_LOAD_BALANCER,
            doc = "Option to override the auto-detected network interfaces"
    )
    private List<String> loadBalancerOverrideBrokerNics = new ArrayList<>();
    @FieldContext(
        category = CATEGORY_LOAD_BALANCER,
        dynamic = true,
        doc = "Time to wait for the unloading of a namespace bundle"
    )
    private long namespaceBundleUnloadingTimeoutMs = 60000;

    /**** --- Load Balancer Extension. --- ****/
    @FieldContext(
            category = CATEGORY_LOAD_BALANCER,
            dynamic = true,
            doc = "Option to enable the debug mode for the load balancer logics. "
                    + "The debug mode prints more logs to provide more information "
                    + "such as load balance states and decisions. "
                    + "(only used in load balancer extension logics)"
    )
    private boolean loadBalancerDebugModeEnabled = false;

    @FieldContext(
            category = CATEGORY_LOAD_BALANCER,
            dynamic = true,
            doc = "The target standard deviation of the resource usage across brokers "
                    + "(100% resource usage is 1.0 load). "
                    + "The shedder logic tries to distribute bundle load across brokers to meet this target std. "
                    + "The smaller value will incur load balancing more frequently. "
                    + "(only used in load balancer extension TransferShedder)"
    )
    private double loadBalancerBrokerLoadTargetStd = 0.25;

    @FieldContext(
            category = CATEGORY_LOAD_BALANCER,
            dynamic = true,
            doc = "Threshold to the consecutive count of fulfilled shedding(unload) conditions. "
                    + "If the unload scheduler consecutively finds bundles that meet unload conditions "
                    + "many times bigger than this threshold, the scheduler will shed the bundles. "
                    + "The bigger value will incur less bundle unloading/transfers. "
                    + "(only used in load balancer extension TransferShedder)"
    )
    private int loadBalancerSheddingConditionHitCountThreshold = 3;

    @FieldContext(
            category = CATEGORY_LOAD_BALANCER,
            dynamic = true,
            doc = "Option to enable the bundle transfer mode when distributing bundle loads. "
                    + "On: transfer bundles from overloaded brokers to underloaded "
                    + "-- pre-assigns the destination broker upon unloading). "
                    + "Off: unload bundles from overloaded brokers "
                    + "-- post-assigns the destination broker upon lookups). "
                    + "(only used in load balancer extension TransferShedder)"
    )
    private boolean loadBalancerTransferEnabled = true;

    @FieldContext(
            category = CATEGORY_LOAD_BALANCER,
            dynamic = true,
            doc = "Maximum number of brokers to unload bundle load for each unloading cycle. "
                    + "The bigger value will incur more unloading/transfers for each unloading cycle. "
                    + "(only used in load balancer extension TransferShedder)"
    )
    private int loadBalancerMaxNumberOfBrokerSheddingPerCycle = 3;

    @FieldContext(
            category = CATEGORY_LOAD_BALANCER,
            dynamic = true,
            doc = "Delay (in seconds) to the next unloading cycle after unloading. "
                    + "The logic tries to give enough time for brokers to recompute load after unloading. "
                    + "The bigger value will delay the next unloading cycle longer. "
                    + "(only used in load balancer extension TransferShedder)"
    )
    private long loadBalanceSheddingDelayInSeconds = 180;

    @FieldContext(
            category = CATEGORY_LOAD_BALANCER,
            dynamic = true,
            doc = "Broker load data time to live (TTL in seconds). "
                    + "The logic tries to avoid (possibly unavailable) brokers with out-dated load data, "
                    + "and those brokers will be ignored in the load computation. "
                    + "When tuning this value, please consider loadBalancerReportUpdateMaxIntervalMinutes. "
                    + "The current default value is loadBalancerReportUpdateMaxIntervalMinutes * 120, reflecting "
                    + "twice the duration in seconds. "
                    + "(only used in load balancer extension TransferShedder)"
    )
    private long loadBalancerBrokerLoadDataTTLInSeconds = 1800;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_LOAD_BALANCER,
            doc = "Max number of bundles in bundle load report from each broker. "
                    + "The load balancer distributes bundles across brokers, "
                    + "based on topK bundle load data and other broker load data."
                    + "The bigger value will increase the overhead of reporting many bundles in load data. "
                    + "Used for ExtensibleLoadManagerImpl and ModularLoadManagerImpl, default value is 10. "
                    + "User can disable the bundle filtering feature of ModularLoadManagerImpl by setting to -1."
                    + "Enabling this feature can reduce the pressure on the zookeeper when doing load report."
                    + "WARNING: too small value could result in a long load balance time."
    )
    private int loadBalancerMaxNumberOfBundlesInBundleLoadReport = 10;
    @FieldContext(
            category = CATEGORY_LOAD_BALANCER,
            doc = "Service units'(bundles) split interval. Broker periodically checks whether "
                    + "some service units(e.g. bundles) should split if they become hot-spots. "
                    + "(only used in load balancer extension logics)"
    )
    private int loadBalancerSplitIntervalMinutes = 1;
    @FieldContext(
            category = CATEGORY_LOAD_BALANCER,
            dynamic = true,
            doc = "Max number of bundles to split to per cycle. "
                    + "(only used in load balancer extension logics)"
    )
    private int loadBalancerMaxNumberOfBundlesToSplitPerCycle = 10;
    @FieldContext(
            category = CATEGORY_LOAD_BALANCER,
            dynamic = true,
            doc = "Threshold to the consecutive count of fulfilled split conditions. "
                    + "If the split scheduler consecutively finds bundles that meet split conditions "
                    + "many times bigger than this threshold, the scheduler will trigger splits on the bundles "
                    + "(if the number of bundles is less than loadBalancerNamespaceMaximumBundles). "
                    + "(only used in load balancer extension logics)"
    )
    private int loadBalancerNamespaceBundleSplitConditionHitCountThreshold = 3;

    @FieldContext(
            category = CATEGORY_LOAD_BALANCER,
            doc = "After this delay, the service-unit state channel tombstones any service units (e.g., bundles) "
                    + "in semi-terminal states. For example, after splits, parent bundles will be `deleted`, "
                    + "and then after this delay, the parent bundles' state will be `tombstoned` "
                    + "in the service-unit state channel. "
                    + "Pulsar does not immediately remove such semi-terminal states "
                    + "to avoid unnecessary system confusion, "
                    + "as the bundles in the `tombstoned` state might temporarily look available to reassign. "
                    + "Rarely, one could lower this delay in order to aggressively clean "
                    + "the service-unit state channel when there are a large number of bundles. "
                    + "minimum value = 30 secs"
                    + "(only used in load balancer extension logics)"
    )
    private long loadBalancerServiceUnitStateTombstoneDelayTimeInSeconds = 3600;

    @FieldContext(
            category = CATEGORY_LOAD_BALANCER,
            dynamic = true,
            doc = "Option to automatically unload namespace bundles with affinity(isolation) "
                    + "or anti-affinity group policies."
                    + "Such bundles are not ideal targets to auto-unload as destination brokers are limited."
                    + "(only used in load balancer extension logics)"
    )
    private boolean loadBalancerSheddingBundlesWithPoliciesEnabled = false;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_LOAD_BALANCER,
            doc = "The namespaces to be excluded from load shedding"
    )
    private Set<String> loadBalancerSheddingExcludedNamespaces = new HashSet<>();

    @FieldContext(
            category = CATEGORY_LOAD_BALANCER,
            doc = "Time to wait before fixing any stuck in-flight service unit states. "
                    + "The leader monitor fixes any in-flight service unit(bundle) states "
                    + "by reassigning the ownerships if stuck too long, longer than this period."
                    + "(only used in load balancer extension logics)"
    )
    private long loadBalancerInFlightServiceUnitStateWaitingTimeInMillis = 30 * 1000;

    @FieldContext(
            category = CATEGORY_LOAD_BALANCER,
            doc = "Interval between service unit state monitor checks. "
                    + "The service unit(bundle) state channel is periodically monitored"
                    + " by the leader broker at this interval"
                    + " to fix any orphan bundle ownerships, stuck in-flight states, and other cleanup jobs."
                    + "`loadBalancerServiceUnitStateTombstoneDelayTimeInSeconds` * 1000 must be bigger than "
                    + "`loadBalancerInFlightServiceUnitStateWaitingTimeInMillis`."
                    + "(only used in load balancer extension logics)"
    )
    private long loadBalancerServiceUnitStateMonitorIntervalInSeconds = 60;

    @FieldContext(
            category = CATEGORY_LOAD_BALANCER,
            doc = "Enables the multi-phase unloading of bundles. Set to true, forwards destination broker information "
                    + "to consumers and producers during bundle unload, allowing them to quickly reconnect to the "
                    + "broker without performing an additional topic lookup."
    )
    private boolean loadBalancerMultiPhaseBundleUnload = true;

    @FieldContext(
            dynamic = false,
            category = CATEGORY_LOAD_BALANCER,
            doc = "Name of ServiceUnitStateTableView implementation class to use"
    )
    private String loadManagerServiceUnitStateTableViewClassName =
            "org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitStateTableViewImpl";

    @FieldContext(
            dynamic = true,
            category = CATEGORY_LOAD_BALANCER,
            doc = "Specify ServiceUnitTableViewSyncer to sync service unit(bundle) states between metadata store and "
                    + "system topic table views during migration from one to the other. One could enable this"
                    + " syncer before migration and disable it after the migration finishes. "
                    + "It accepts `MetadataStoreToSystemTopicSyncer` or `SystemTopicToMetadataStoreSyncer` to "
                    + "enable it. It accepts `None` to disable it."
    )
    private ServiceUnitTableViewSyncerType loadBalancerServiceUnitTableViewSyncer = ServiceUnitTableViewSyncerType.None;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_LOAD_BALANCER,
            doc = "Specify the maximum number of concurrent orphan bundle ownership overrides. "
                    + "The leader broker triggers these overrides upon detecting orphaned bundles. "
                    + "It identifies orphan bundle ownerships by periodically scanning ownership data "
                    + "and monitoring for broker shutdowns or inactive states."
    )
    private int loadBalancerServiceUnitStateMaxConcurrentOverrides = 64;

    /**** --- Replication. --- ****/
    @FieldContext(
        category = CATEGORY_REPLICATION,
        doc = "Enable replication metrics"
    )
    private boolean replicationMetricsEnabled = true;
    @FieldContext(
        category = CATEGORY_REPLICATION,
        doc = "Max number of connections to open for each broker in a remote cluster.\n\n"
            + "More connections host-to-host lead to better throughput over high-latency links"
    )
    private int replicationConnectionsPerBroker = 16;
    @FieldContext(
        required = false,
        category = CATEGORY_REPLICATION,
        doc = "replicator prefix used for replicator producer name and cursor name"
    )
    private String replicatorPrefix = "pulsar.repl";
    @FieldContext(
        category = CATEGORY_REPLICATION,
        dynamic = true,
        doc = "Replicator producer queue size. "
                + "When dynamically modified, it only takes effect for the newly added replicators"
    )
    private int replicationProducerQueueSize = 1000;
    @FieldContext(
        category = CATEGORY_REPLICATION,
        minValue = 1,
        doc = "Maximum read-processing steps per persistent replicator before yielding to the broker executor. "
                + "A step initiates a read, processes a completed batch, or handles cancellation or rewind; "
                + "it is not a message limit. Lower values improve fairness between tasks; higher values reduce "
                + "scheduling overhead. Must be at least 1. Requires a broker restart."
    )
    private int replicationMaxReadProcessingStepsPerTurn = 64;
    @FieldContext(
            category = CATEGORY_REPLICATION,
            doc = "Duration to check replication policy to avoid replicator "
                    + "inconsistency due to missing ZooKeeper watch (disable with value 0)"
        )
    private int replicationPolicyCheckDurationSeconds = 600;
    @FieldContext(
            category = CATEGORY_REPLICATION,
            doc = "Whether the internal replicator will trigger topic auto-creation on the remote cluster."
        )
    private boolean createTopicToRemoteClusterForReplication = true;
    @Deprecated
    @FieldContext(
        category = CATEGORY_REPLICATION,
        deprecated = true,
        doc = "Deprecated. This setting has no effect and is retained for compatibility. "
                + "Use brokerClientTlsEnabled instead."
    )
    private boolean replicationTlsEnabled = false;
    @FieldContext(
        category = CATEGORY_POLICIES,
        doc = "Default message retention time."
            + " 0 means retention is disabled. -1 means data is not removed by time quota"
    )
    private int defaultRetentionTimeInMinutes = 0;
    @FieldContext(
        category = CATEGORY_POLICIES,
        doc = "Default retention size."
            + " 0 means retention is disabled. -1 means data is not removed by size quota"
    )
    private int defaultRetentionSizeInMB = 0;
    @FieldContext(
        category = CATEGORY_SERVER,
        doc = "How often to check pulsar connection is still alive"
    )
    private int keepAliveIntervalSeconds = 30;
    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "Timeout for connection liveness check used to check liveness of possible consumer or producer "
                    + "duplicates. Helps prevent ProducerFencedException with exclusive producer, "
                    + "ConsumerAssignException with range conflict for Key Shared with sticky hash ranges or "
                    + "ConsumerBusyException in the case of an exclusive consumer. Set to 0 to disable connection "
                    + "liveness check."
    )
    private long connectionLivenessCheckTimeoutMillis = 5000L;
    @Deprecated
    @FieldContext(
        category = CATEGORY_POLICIES,
        deprecated = true,
        doc = "Deprecated. This setting has no effect and is retained for compatibility. "
                + "Use brokerDeleteInactiveTopicsFrequencySeconds instead."
    )
    private int brokerServicePurgeInactiveFrequencyInSeconds = 60;
    @FieldContext(
        category = CATEGORY_SERVER,
        doc = "A comma-separated list of namespaces to bootstrap"
    )
    private List<String> bootstrapNamespaces = new ArrayList<String>();

    @ToString.Exclude
    @com.fasterxml.jackson.annotation.JsonIgnore
    private Properties properties = new Properties();

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "The properties whose name starts with this prefix will be uploaded to the metadata store for "
                    + " the topic lookup"
    )
    private String lookupPropertyPrefix = "lookup.";

    @FieldContext(
        dynamic = true,
        category = CATEGORY_SERVER,
        doc = "If true, (and ModularLoadManagerImpl is being used), the load manager will attempt to "
            + "use only brokers running the latest software version (to minimize impact to bundles)"
    )
    private boolean preferLaterVersions = false;

    @FieldContext(
        category = CATEGORY_SERVER,
        doc = "Interval between checks to see if topics with compaction policies need to be compacted"
    )
    private int brokerServiceCompactionMonitorIntervalInSeconds = 60;

    @FieldContext(
        category = CATEGORY_SERVER,
        doc = "The estimated backlog size is greater than this threshold, compression will be triggered.\n"
            + "Using a value of 0, is disabling compression check."
    )
    private long brokerServiceCompactionThresholdInBytes = 0;

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "Timeout for each read request in the compaction phase one loop, If the execution time of one "
                    + "single message read operation exceeds this time, the compaction will not proceed."
    )
    private long brokerServiceCompactionPhaseOneLoopTimeInSeconds = 30;

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "Whether retain null-key message during topic compaction."
    )
    private boolean topicCompactionRetainNullKey = false;

    @FieldContext(
        category = CATEGORY_SERVER,
        doc = "Interval between checks to see if cluster is migrated and marks topic migrated "
                + " if cluster is marked migrated. Disable with value 0. (Default disabled)."
    )
    private int clusterMigrationCheckDurationSeconds = 0;

    @FieldContext(
        category = CATEGORY_SERVER,
        doc = "Flag to start cluster migration for topic only after creating all topic's resources"
                + " such as tenant, namespaces, subscriptions at new green cluster. (Default disabled)."
    )
    private boolean clusterMigrationAutoResourceCreation = false;

    @FieldContext(
        category = CATEGORY_SCHEMA,
        doc = "Enforce schema validation on following cases:\n\n"
            + " - if a producer without a schema attempts to produce to a topic with schema, the producer will be\n"
            + "   failed to connect. PLEASE be carefully on using this, since non-java clients don't support schema.\n"
            + "   if you enable this setting, it will cause non-java clients failed to produce."
    )
    private boolean isSchemaValidationEnforced = false;

    @FieldContext(
        category = CATEGORY_SCHEMA,
        doc = "The schema storage implementation used by this broker"
    )
    private String schemaRegistryStorageClassName = "org.apache.pulsar.broker.service.schema"
            + ".BookkeeperSchemaStorageFactory";

    @FieldContext(
        category = CATEGORY_SCHEMA,
        doc = "The compatibility checker classes used by the schema registry. For opt-in PROTOBUF_NATIVE field "
            + "checks, replace ProtobufNativeSchemaCompatibilityCheck with "
            + "org.apache.pulsar.broker.service.schema.ProtobufNativeSchemaAdvancedCompatibilityCheck. "
            + "Configure only one PROTOBUF_NATIVE checker and use the same selection on all brokers that can own "
            + "a topic. Changes require a broker restart. Review retained history and consumer schemas before "
            + "activation: reconnecting consumers can be rejected, even with an unchanged schema, when another "
            + "selected historical version is incompatible or unsupported. A configured checker that cannot be "
            + "instantiated fails broker startup. Restore the default entry before downgrading broker binaries. "
            + "Advanced checks allow up to 100,000 work units per historical version and direction, with a lower "
            + "limit for smaller descriptor graphs. Even a compatible optional-field addition under BACKWARD can "
            + "exceed the cap for a flat message around 14,500 fields or a referenced enum around 16,700 values; "
            + "the threshold depends on the descriptor graph. "
            + "Check representative large schemas in staging before activation; the cap is not configurable."
    )
    private Set<String> schemaRegistryCompatibilityCheckers = Sets.newHashSet(
            "org.apache.pulsar.broker.service.schema.JsonSchemaCompatibilityCheck",
            "org.apache.pulsar.broker.service.schema.AvroSchemaCompatibilityCheck",
            "org.apache.pulsar.broker.service.schema.ProtobufNativeSchemaCompatibilityCheck",
            "org.apache.pulsar.broker.service.schema.ExternalSchemaCompatibilityCheck"
    );

    @FieldContext(
            category = CATEGORY_SCHEMA,
            doc = "The schema compatibility strategy in broker level"
    )
    private SchemaCompatibilityStrategy schemaCompatibilityStrategy = SchemaCompatibilityStrategy.FULL;

    @FieldContext(
        category = CATEGORY_SCHEMA,
        doc = "Whether to allow legacy Jackson JsonSchema format for SchemaType.JSON schema definitions. "
            + "When false (default), only valid Apache Avro schema format is accepted for SchemaType.JSON, "
            + "consistent with what the consumer side requires. When true, the pre-2.1 backward-compatible "
            + "behavior is preserved for deployments that still have topics with legacy-format schemas. "
            + "See PIP-464 for details."
    )
    private boolean schemaJsonAllowLegacyJacksonFormat = false;

    /**** --- WebSocket. --- ****/
    @FieldContext(
        category = CATEGORY_WEBSOCKET,
        doc = "Number of IO threads in Pulsar Client used in WebSocket proxy"
    )
    private int webSocketNumIoThreads = Runtime.getRuntime().availableProcessors();

    @FieldContext(category = CATEGORY_WEBSOCKET,
            doc = "Number of threads used by Websocket service")
    private int webSocketNumServiceThreads = 20;

    @FieldContext(
        category = CATEGORY_WEBSOCKET,
        doc = "Number of connections per Broker in Pulsar Client used in WebSocket proxy"
    )
    private int webSocketConnectionsPerBroker = Runtime.getRuntime().availableProcessors();

    @FieldContext(
            category = CATEGORY_WEBSOCKET,
            doc = "Memory limit in MBs for direct memory in Pulsar Client used in WebSocket proxy"
    )
    private int webSocketPulsarClientMemoryLimitInMB = 0;

    @FieldContext(
        category = CATEGORY_WEBSOCKET,
        doc = "Time in milliseconds that idle WebSocket session times out"
    )
    private int webSocketSessionIdleTimeoutMillis = 300000;

    @FieldContext(
            category = CATEGORY_WEBSOCKET,
            doc = "Interval of time to sending the ping to keep alive in WebSocket proxy. "
                    + "This value greater than 0 means enabled")
    private int webSocketPingDurationSeconds = -1;

    @FieldContext(
        category = CATEGORY_WEBSOCKET,
        doc = "The maximum size of a text message during parsing in WebSocket proxy."
    )
    private int webSocketMaxTextFrameSize = 1048576;

    /**** --- Metrics. --- ****/
    @FieldContext(
            category = CATEGORY_METRICS,
            doc = "Whether the '/metrics' endpoint requires authentication. Defaults to false."
                    + "'authenticationEnabled' must also be set for this to take effect."
    )
    private boolean authenticateMetricsEndpoint = false;
    @FieldContext(
        category = CATEGORY_METRICS,
        dynamic = true,
        doc = "If true, export topic level metrics otherwise namespace level"
    )
    private volatile boolean exposeTopicLevelMetricsInPrometheus = true;
    @FieldContext(
            category = CATEGORY_METRICS,
            doc = "Set to true to enable the broker to cache the metrics response; the default is false. "
                    + "The caching period is defined by `managedLedgerStatsPeriodSeconds`. "
                    + "The broker returns the same response for subsequent requests within the same period. "
                    + "Ensure that the scrape interval of your monitoring system matches the caching period.")
    private boolean metricsBufferResponse = false;
    @FieldContext(
        category = CATEGORY_METRICS,
        dynamic = true,
        doc = "If true, export consumer level metrics otherwise namespace level"
    )
    private volatile boolean exposeConsumerLevelMetricsInPrometheus = false;
    @FieldContext(
            category = CATEGORY_METRICS,
            dynamic = true,
            doc = "If true, export producer level metrics otherwise namespace level"
    )
    private volatile boolean exposeProducerLevelMetricsInPrometheus = false;
    @FieldContext(
            category = CATEGORY_METRICS,
            dynamic = true,
            doc = "If true, export managed ledger metrics (aggregated by namespace)"
    )
    private volatile boolean exposeManagedLedgerMetricsInPrometheus = true;
    @FieldContext(
            category = CATEGORY_METRICS,
            dynamic = true,
            doc = "If true, export managed cursor metrics"
    )
    private volatile boolean exposeManagedCursorMetricsInPrometheus = false;
    @FieldContext(
            category = CATEGORY_METRICS,
            doc = "Classname of Pluggable JVM GC metrics logger that can log GC specific metrics")
    private String jvmGCMetricsLoggerClassName;

    @FieldContext(
        category = CATEGORY_METRICS,
        dynamic = true,
        doc = "Enable expose the precise backlog stats.\n"
                + " Set false to use published counter and consumed counter to calculate,\n"
                + " this would be more efficient but may be inaccurate. Default is false."
    )
    private volatile boolean exposePreciseBacklogInPrometheus = false;

    @FieldContext(
        category = CATEGORY_METRICS,
        doc = "Time in milliseconds that metrics endpoint would time out. Default is 30s.\n"
                + " Increase it if there are a lot of topics to expose topic-level metrics.\n"
                + " Set it to 0 to disable timeout."
    )
    private long metricsServletTimeoutMs = 30000;

    @FieldContext(
            category = CATEGORY_METRICS,
            dynamic = true,
            doc = "Enable expose the backlog size for each subscription when generating stats.\n"
                    + " Locking is used for fetching the status so default to false."
    )
    private volatile boolean exposeSubscriptionBacklogSizeInPrometheus = false;

    @FieldContext(
            category = CATEGORY_METRICS,
            doc = "Enable computing the age of the oldest unacknowledged message for each subscription and exposing "
                    + "it through topic stats and Prometheus.\n"
                    + " When disabled, the broker skips computing per-subscription backlog age and "
                    + "SubscriptionStats.oldestBacklogMessageAgeSeconds remains -1. Default is false."
    )
    private boolean exposeSubscriptionBacklogAgeInPrometheus = false;

    @FieldContext(
            category = CATEGORY_METRICS,
            doc = "Enable splitting topic and partition label in Prometheus.\n"
                    + " If enabled, a topic name will split into 2 parts, one is topic name without partition index,\n"
                    + " another one is partition index, e.g. (topic=xxx, partition=0).\n"
                    + " If the topic is a non-partitioned topic, -1 will be used for the partition index.\n"
                    + " If disabled, one label to represent the topic and partition, e.g. (topic=xxx-partition-0)\n"
                    + " Default is false."
    )
    private boolean splitTopicAndPartitionLabelInPrometheus = false;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_METRICS,
            doc = "Enable expose the broker bundles metrics."
    )
    private boolean exposeBundlesMetricsInPrometheus = false;

    @FieldContext(
            category = CATEGORY_METRICS,
            doc = "Enable or disable custom topic metric labels feature. "
                    + "If enabled, custom metric labels can be set on topics and will be exposed in metrics. "
                    + "Default is false."
    )
    private boolean exposeCustomTopicMetricLabelsEnabled = false;

    @FieldContext(
            category = CATEGORY_METRICS,
            doc = "A comma-separated list of Topic Property keys that are allowed to be exposed as metrics."
            + "Only keys explicitly listed here will be exposed."
    )
    private Set<String> allowedTopicPropertyKeysForMetrics = new HashSet<>();

    /**** --- Functions. --- ****/
    @FieldContext(
        category = CATEGORY_FUNCTIONS,
        doc = "Flag indicates enabling or disabling function worker on brokers"
    )
    private boolean functionsWorkerEnabled = false;

    @FieldContext(
        category = CATEGORY_FUNCTIONS,
        doc = "The nar package for the function worker service"
    )
    private String functionsWorkerServiceNarPackage = "";

    @FieldContext(
            category = CATEGORY_FUNCTIONS,
            doc = "Flag indicates enabling or disabling function worker using unified PackageManagement service."
    )
    private boolean functionsWorkerEnablePackageManagement = false;

    /**** --- Broker Web Stats. --- ****/
    @FieldContext(
        category = CATEGORY_METRICS,
        doc = "If true, export publisher stats when returning topics stats from the admin rest api"
    )
    private boolean exposePublisherStats = true;
    @FieldContext(
        category = CATEGORY_METRICS,
        minValue = 1,
        doc = "Stats update frequency in seconds"
    )
    private int statsUpdateFrequencyInSecs = 60;
    @FieldContext(
        category = CATEGORY_METRICS,
        doc = "Stats update initial delay in seconds"
    )
    private int statsUpdateInitialDelayInSecs = 60;
    @FieldContext(
            category = CATEGORY_METRICS,
            minValue = -1,
            doc = "HealthCheck update frequency in seconds. Disable health check with value -1 (Default value -1)"
    )
    private int healthCheckMetricsUpdateTimeInSeconds = -1;
    @FieldContext(
        category = CATEGORY_METRICS,
        doc = "If true, aggregate publisher stats of PartitionedTopicStats by producerName"
    )
    private boolean aggregatePublisherStatsByProducerName = false;

    /**** --- Ledger Offloading. --- ****/
    /****
     * NOTES: all implementation related settings should be put in implementation package.
     *        only common settings like driver name, io threads can be added here.
     ****/
    @FieldContext(
        category = CATEGORY_STORAGE_OFFLOADING,
        doc = "The directory to locate offloaders"
    )
    private String offloadersDirectory = "./offloaders";

    @FieldContext(
        category = CATEGORY_STORAGE_OFFLOADING,
        doc = "Driver to use to offload old data to long term storage"
    )
    private String managedLedgerOffloadDriver = null;

    @FieldContext(
        category = CATEGORY_STORAGE_OFFLOADING,
        minValue = 0,
        doc = "Timeout in seconds for the asynchronous offload storage check at broker startup. "
            + "Supported drivers check access by writing and deleting a temporary object. "
            + "Failures are logged without failing startup. Set to 0 to disable the check."
    )
    private int managedLedgerOffloadStorageCheckTimeoutSeconds = 30;

    @FieldContext(
        category = CATEGORY_STORAGE_OFFLOADING,
        doc = "Maximum number of thread pool threads for ledger offloading"
    )
    private int managedLedgerOffloadMaxThreads = 2;

    @FieldContext(
            category = CATEGORY_STORAGE_OFFLOADING,
            doc = "Maximum number of thread pool threads for offloaded ledger reading"
    )
    private int managedLedgerOffloadReadThreads = 2;

    @FieldContext(
        category = CATEGORY_STORAGE_OFFLOADING,
        doc = "The directory where nar packages are extracted. Default is java.io.tmpdir. Outside of Kubernetes,"
            + " OS cleanup of /tmp (for example, by systemd-tmpfiles) can delete extracted files while the broker is"
            + " running, which causes ClassNotFoundException or NoClassDefFoundError errors. In that case, set this"
            + " to a dedicated directory that isn't cleaned up automatically."
    )
    private String narExtractionDirectory = NarClassLoader.DEFAULT_NAR_EXTRACTION_DIR;

    @FieldContext(
            category = CATEGORY_STORAGE_OFFLOADING,
            doc = "Maximum prefetch rounds for ledger reading for offloading"
    )
    private int managedLedgerOffloadPrefetchRounds = 1;

    @FieldContext(
        dynamic = true,
        category = CATEGORY_STORAGE_ML,
        doc = "Time to rollover ledger for inactive topic (duration without any publish on that topic). "
                + "Disable rollover with value 0 (Default value 0)"
        )
    private int managedLedgerInactiveLedgerRolloverTimeSeconds = 0;

    @FieldContext(
            dynamic = true,
            category = CATEGORY_STORAGE_ML,
            doc = "Time to evict inactive offloaded ledger for inactive topic. "
                    + "Disable eviction with value 0 (Default value 600)"
    )
    private int managedLedgerInactiveOffloadedLedgerEvictionTimeSeconds = 600;

    @FieldContext(
            category = CATEGORY_STORAGE_ML,
            doc = "Evicting cache data by the slowest markDeletedPosition (true) or slowest read position (false)."
                    + "This setting is ignored when cacheEvictionByExpectedReadCount is true."
    )
    private boolean cacheEvictionByMarkDeletedPosition = false;

    @FieldContext(
            category = CATEGORY_STORAGE_ML,
            doc = "Evicting cache data by expected read count. Expected read count is calculated by the number of "
                    + "active cursors with a read position that is behind the position of the cached entry. "
                    + "This setting will override the cacheEvictionByMarkDeletedPosition setting."
    )
    private boolean cacheEvictionByExpectedReadCount = true;

    @FieldContext(
            category = CATEGORY_STORAGE_ML,
            doc = "This setting configures the duration of continuing to cache added entries while there are no "
                    + "active cursors, when the last active cursor has left or immediately after initialization when "
                    + "the persistent topic and the managed ledger gets loaded. "
                    + "This setting is ignored unless cacheEvictionByExpectedReadCount is enabled."
                    + "The default value is 2 * managedLedgerCacheEvictionTimeThresholdMillis."
    )
    private Long managedLedgerContinueCachingAddedEntriesAfterLastActiveCursorLeavesMillis;

    /**** --- Transaction config variables. --- ****/
    @FieldContext(
            category = CATEGORY_TRANSACTION,
            doc = "Enable transaction coordinator in broker"
    )
    private boolean transactionCoordinatorEnabled = false;

    @FieldContext(
            category = CATEGORY_TRANSACTION,
            doc = "Enable the metadata-driven transaction coordinator used by scalable topics."
                    + " When true, transaction wire commands flagged as scalable (sent by v5 SDK"
                    + " clients) are served by the metadata-store-backed coordinator, while legacy"
                    + " (v4) clients continue to be served by TransactionMetadataStoreService — the"
                    + " two coexist on the same cluster. Requires transactionCoordinatorEnabled"
                    + " = true. Enabled by default together with the dispatching transaction buffer"
                    + " and pending-ack store providers."
    )
    private boolean transactionCoordinatorScalableTopicsEnabled = true;

    @FieldContext(
            category = CATEGORY_TRANSACTION,
            doc = "Interval, in seconds, at which the scalable-topics transaction coordinator sweeps"
                    + " for timed-out open transactions and aborts them. Only the broker that owns"
                    + " partition 0 of the transaction-coordinator-assign topic runs the sweep."
                    + " Only relevant when transactionCoordinatorScalableTopicsEnabled = true."
    )
    private int transactionCoordinatorScalableTopicsTimeoutSweepIntervalSeconds = 60;

    @FieldContext(
            category = CATEGORY_TRANSACTION,
            doc = "Interval, in seconds, at which the scalable-topics transaction coordinator sweeps"
                    + " for finalized transactions whose retention has elapsed and garbage-collects"
                    + " their metadata. Only relevant when transactionCoordinatorScalableTopicsEnabled"
                    + " = true."
    )
    private int transactionCoordinatorScalableTopicsGcIntervalSeconds = 300;

    @FieldContext(
            category = CATEGORY_TRANSACTION,
            doc = "How long, in seconds, a finalized (committed/aborted) transaction's metadata is"
                    + " retained before the scalable-topics transaction coordinator's GC sweep is"
                    + " allowed to delete it. Gives participants time to observe the outcome via the"
                    + " durable per-segment visibility state. Only relevant when"
                    + " transactionCoordinatorScalableTopicsEnabled = true."
    )
    private int transactionCoordinatorScalableTopicsGcRetentionSeconds = 900;

    @FieldContext(
            category = CATEGORY_TRANSACTION,
            minValue = 1,
            doc = "Degree of parallelism for the scalable-topics transaction coordinator: how many"
                    + " independent coordinator instances run across the cluster. Each is"
                    + " leader-elected independently in the metadata store and coordinates the"
                    + " transactions whose id maps to it. Fixed at cluster bring-up — changing it"
                    + " later would strand the coordinator id encoded in existing transaction ids"
                    + " (and, because an aborted transaction's records are retained as long as its"
                    + " messages are, the value can only be reduced once all transactions created"
                    + " under the previous value have been fully cleaned up). All brokers must agree"
                    + " on this value; a mismatch is rejected at startup. Only relevant when"
                    + " transactionCoordinatorScalableTopicsEnabled = true."
    )
    private int transactionCoordinatorScalableTopicsParallelism = 16;

    @FieldContext(
        category = CATEGORY_TRANSACTION,
            doc = "Class name for transaction metadata store provider"
    )
    private String transactionMetadataStoreProviderClassName =
            "org.apache.pulsar.transaction.coordinator.impl.MLTransactionMetadataStoreProvider";

    @FieldContext(
            category = CATEGORY_TRANSACTION,
            doc = "Class name for transaction buffer provider. The default DispatchingTransactionBufferProvider"
                    + " routes segment:// topics to the metadata-driven MetadataTransactionBuffer (PIP-473)"
                    + " and persistent:// / topic:// topics to the legacy TopicTransactionBuffer. Set this to"
                    + " org.apache.pulsar.broker.transaction.buffer.impl.TopicTransactionBufferProvider to"
                    + " force the legacy buffer for all topics."
    )
    private String transactionBufferProviderClassName =
            "org.apache.pulsar.broker.transaction.buffer.impl.DispatchingTransactionBufferProvider";

    @FieldContext(
            category = CATEGORY_TRANSACTION,
            doc = "Class name for transaction pending ack store provider. The default"
                    + " DispatchingTransactionPendingAckStoreProvider routes subscriptions on segment:// topics"
                    + " to the metadata-driven MetadataPendingAckStore (PIP-473) and others to the legacy"
                    + " MLPendingAckStore. Set this to"
                    + " org.apache.pulsar.broker.transaction.pendingack.impl.MLPendingAckStoreProvider to force"
                    + " the legacy store for all subscriptions."
    )
    private String transactionPendingAckStoreProviderClassName =
            "org.apache.pulsar.broker.transaction.pendingack.impl.DispatchingTransactionPendingAckStoreProvider";

    @FieldContext(
            category = CATEGORY_TRANSACTION,
            doc = "Number of threads to use for pulsar transaction replay PendingAckStore or TransactionBuffer."
                    + "Default is 5"
    )
    private int numTransactionReplayThreadPoolSize = Runtime.getRuntime().availableProcessors();

    @FieldContext(
            category = CATEGORY_TRANSACTION,
            doc = "Transaction buffer take snapshot transaction count"
                    + "If transaction buffer enables snapshot segment, transaction buffer updates snapshot metadata"
                    + "after the number of transaction operations reaches this value."
    )
    private int transactionBufferSnapshotMaxTransactionCount = 1000;

    @FieldContext(
            category = CATEGORY_TRANSACTION,
            doc = "The interval time for transaction buffer to take snapshots."
                    + "If transaction buffer enables snapshot segment, "
                    + "it is the interval time for transaction buffer to update snapshot metadata."
    )
    private int transactionBufferSnapshotMinTimeInMillis = 5000;

    @FieldContext(
            category = CATEGORY_TRANSACTION,
            doc = "Transaction buffer stores the transaction ID of aborted transactions and takes snapshots."
                    + "This configuration determines the size of the snapshot segment. "
                    + "The default value is 256 KB (262144 bytes)."
    )
    private int transactionBufferSnapshotSegmentSize = 262144;

    @FieldContext(
            category = CATEGORY_TRANSACTION,
            doc = "Whether to enable segmented transaction buffer snapshot "
                    + "to handle a large number of aborted transactions."
    )
    private boolean transactionBufferSegmentedSnapshotEnabled = false;

    @FieldContext(
            category = CATEGORY_TRANSACTION,
            doc = "The max concurrent requests for transaction buffer client."
    )
    private int transactionBufferClientMaxConcurrentRequests = 1000;

    @FieldContext(
            category = CATEGORY_TRANSACTION,
            doc = "The transaction buffer client's operation timeout in milliseconds."
    )
    private long transactionBufferClientOperationTimeoutInMills = 3000L;

    @FieldContext(
            category = CATEGORY_TRANSACTION,
            doc = "The max active transactions per transaction coordinator, default value 0 indicates no limit."
    )
    private long maxActiveTransactionsPerCoordinator = 0L;

    @FieldContext(
            category = CATEGORY_TRANSACTION,
            doc = "MLPendingAckStore maintain a ConcurrentSkipListMap pendingAckLogIndex`,"
                    + "it store the position in pendingAckStore as value and save a position used to determine"
                    + "whether the previous data can be cleaned up as a key."
                    + "transactionPendingAckLogIndexMinLag is used to configure the minimum lag between indexes"
    )
    private long transactionPendingAckLogIndexMinLag = 500L;

    @FieldContext(
            category = CATEGORY_SERVER,
            dynamic = true,
            doc = "Provide a mechanism allowing the Transaction Log Store to aggregate multiple records into a batched"
                    + " record and persist into a single BK entry. This will make Pulsar transactions work more"
                    + " efficiently, aka batched log. see: https://github.com/apache/pulsar/issues/15370. Default false"
    )
    private boolean transactionLogBatchedWriteEnabled = false;

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "If enabled the feature that transaction log batch, this attribute means maximum log records count"
                    + " in a batch, default 512."
    )
    private int transactionLogBatchedWriteMaxRecords = 512;

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "If enabled the feature that transaction log batch, this attribute means bytes size in a"
                    + " batch, default 4m."
    )
    private int transactionLogBatchedWriteMaxSize = 1024 * 1024 * 4;

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "If enabled the feature that transaction log batch, this attribute means maximum wait time(in millis)"
                    + " for the first record in a batch, default 1 millisecond."
    )
    private int transactionLogBatchedWriteMaxDelayInMillis = 1;

    @FieldContext(
            category = CATEGORY_SERVER,
            dynamic = true,
            doc = "Provide a mechanism allowing the transaction pending ack Log Store to aggregate multiple records"
                    + " into a batched record and persist into a single BK entry. This will make Pulsar transactions"
                    + " work more efficiently, aka batched log. see: https://github.com/apache/pulsar/issues/15370."
                    + " Default false."
    )
    private boolean transactionPendingAckBatchedWriteEnabled = false;

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "If enabled the feature that transaction log batch, this attribute means maximum log records count"
                    + " in a batch, default 512."
    )
    private int transactionPendingAckBatchedWriteMaxRecords = 512;

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "If enabled the feature that transaction pending ack log batch, this attribute means bytes size in"
                    + " a batch, default 4m."
    )
    private int transactionPendingAckBatchedWriteMaxSize = 1024 * 1024 * 4;

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "If enabled the feature that transaction pending ack log batch, this attribute means maximum wait"
                    + " time(in millis) for the first record in a batch, default 1 millisecond."
    )
    private int transactionPendingAckBatchedWriteMaxDelayInMillis = 1;

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "The class name of the factory that implements the topic compaction service."
    )
    private String compactionServiceFactoryClassName = "org.apache.pulsar.compaction.PulsarCompactionServiceFactory";

    @FieldContext(
            category = CATEGORY_SERVER,
            doc = "Opt-out of topic-existence check when setting permissions"
    )
    private boolean allowAclChangesOnNonExistentTopics = false;

    /**** --- KeyStore TLS config variables. --- ****/
    @FieldContext(
            category = CATEGORY_KEYSTORE_TLS,
            doc = "Enable TLS with KeyStore type configuration in broker"
    )
    private boolean tlsEnabledWithKeyStore = false;

    @FieldContext(
            category = CATEGORY_KEYSTORE_TLS,
            doc = "Select the TLS engine for the broker service: either OPENSSL or JDK.\n"
                    + "Leave unset (the default) to let Pulsar choose the engine: the native OpenSSL engine when a\n"
                    + "netty-tcnative binary is available for the platform, otherwise the JDK engine.\n"
                    + "To pin a JSSE (SSLContext) provider such as BCJSSE or Conscrypt, use jsseProvider instead.\n"
                    + "For compatibility this key stays overloaded across both axes: a value that is not an engine\n"
                    + "literal (JDK, OPENSSL, OPENSSL_REFCNT) is read as a JSSE provider name and routed to\n"
                    + "jsseProvider, which takes precedence when both are set."
    )
    private String tlsProvider = null;

    @FieldContext(
            category = CATEGORY_TLS,
            doc = "PIP-478: the name of a JSSE (SSLContext) provider — a java.security.Provider that supplies "
                    + "an SSLContext (TLS) implementation (e.g. the BouncyCastle JSSE provider BCJSSE for FIPS, "
                    + "with BCFIPS registered separately as the crypto provider it uses) — used to build the "
                    + "broker's server-side (listener/web) TLS SSLContext. A distinct axis from tlsProvider (the "
                    + "JDK-vs-OpenSSL engine switch): when set, the default factory builds the JDK engine with "
                    + "this provider as the SSLContext provider, overriding the engine choice. Resolved by "
                    + "preferring a provider already registered in the JVM (Security.getProvider), falling back "
                    + "to the ServiceLoader mechanism, and failing loudly when unresolvable.")
    private String jsseProvider = null;

    @FieldContext(
            category = CATEGORY_TLS,
            doc = "PIP-478: the name of a JCA (material) provider — a java.security.Provider supplying the "
                    + "KeyStore, CertificateFactory and KeyFactory engines that parse the TLS material (e.g. "
                    + "BCFIPS for FIPS, alongside jsseProvider=BCJSSE). A distinct axis from jsseProvider, "
                    + "which supplies the SSLContext: JSSE service types are never taken from this provider. "
                    + "Unset uses the JVM provider search order, i.e. the behaviour of releases before "
                    + "PIP-478. Applies to the broker's listeners.")
    private String jcaProvider = null;

    @FieldContext(
            category = CATEGORY_KEYSTORE_TLS,
            doc = "TLS KeyStore type configuration in broker: JKS, PKCS12"
    )
    private String tlsKeyStoreType = "JKS";

    @FieldContext(
            category = CATEGORY_KEYSTORE_TLS,
            doc = "TLS KeyStore path in broker"
    )
    private String tlsKeyStore = null;

    @FieldContext(
            category = CATEGORY_KEYSTORE_TLS,
            doc = "TLS KeyStore password for broker"
    )
    @ToString.Exclude
    private String tlsKeyStorePassword = null;

    @FieldContext(
            category = CATEGORY_KEYSTORE_TLS,
            doc = "TLS TrustStore type configuration in broker: JKS, PKCS12"
    )
    private String tlsTrustStoreType = "JKS";

    @FieldContext(
            category = CATEGORY_KEYSTORE_TLS,
            doc = "TLS TrustStore path in broker"
    )
    private String tlsTrustStore = null;

    @FieldContext(
            category = CATEGORY_KEYSTORE_TLS,
            doc = "TLS TrustStore password for broker, null means empty password."
    )
    @ToString.Exclude
    private String tlsTrustStorePassword = null;

    /**** --- Config variables used for internal client/admin to auth with other broker. --- ****/
    @FieldContext(
            category = CATEGORY_AUTHENTICATION,
            dynamic = true,
            doc = "Authentication settings of the broker itself. \n\nUsed when the broker connects"
                    + " to other brokers, either in same or other clusters. "
                    + "Default uses plugin which disables authentication"
    )
    private String brokerClientAuthenticationPlugin = "org.apache.pulsar.client.impl.auth.AuthenticationDisabled";
    @FieldContext(
            category = CATEGORY_AUTHENTICATION,
            dynamic = true,
            doc = "Authentication parameters of the authentication plugin the broker is using to connect "
                    + "to other brokers"
    )
    @ToString.Exclude
    private String brokerClientAuthenticationParameters = "";
    @FieldContext(
            category = CATEGORY_REPLICATION,
            dynamic = true,
            doc = "Enable TLS when talking with other brokers in the same cluster (admin operation) "
                    + "or different clusters (replication)"
    )
    private boolean brokerClientTlsEnabled = false;
    @FieldContext(
            category = CATEGORY_KEYSTORE_TLS,
            doc = "Whether internal client use KeyStore type to authenticate with other Pulsar brokers"
    )
    private boolean brokerClientTlsEnabledWithKeyStore = false;
    @FieldContext(
            category = CATEGORY_KEYSTORE_TLS,
            doc = "The TLS Provider used by internal client to authenticate with other Pulsar brokers"
    )
    private String brokerClientSslProvider = null;
    @FieldContext(
            category = CATEGORY_AUTHENTICATION,
            doc = "TLS trusted certificate file for internal client, "
                    + "used by the internal client to authenticate with Pulsar brokers")
    private String brokerClientTrustCertsFilePath = "";
    @FieldContext(
            category = CATEGORY_AUTHENTICATION,
            doc = "TLS private key file for internal client, "
                    + "used by the internal client to authenticate with Pulsar brokers")
    private String brokerClientKeyFilePath = "";
    @FieldContext(
            category = CATEGORY_AUTHENTICATION,
            doc = "TLS certificate file for internal client, "
                    + "used by the internal client to authenticate with Pulsar brokers"
    )
    private String brokerClientCertificateFilePath = "";
    @FieldContext(
            category = CATEGORY_KEYSTORE_TLS,
            doc = "TLS TrustStore type configuration for internal client: JKS, PKCS12 "
                    + " used by the internal client to authenticate with Pulsar brokers"
    )
    private String brokerClientTlsTrustStoreType = "JKS";
    @FieldContext(
            category = CATEGORY_KEYSTORE_TLS,
            doc = "TLS TrustStore path for internal client, "
                    + " used by the internal client to authenticate with Pulsar brokers"
    )
    private String brokerClientTlsTrustStore = null;
    @FieldContext(
            category = CATEGORY_KEYSTORE_TLS,
            doc = "TLS TrustStore password for internal client, "
                  + " used by the internal client to authenticate with Pulsar brokers"
    )
    @ToString.Exclude
    private String brokerClientTlsTrustStorePassword = null;
    @FieldContext(
            category = CATEGORY_KEYSTORE_TLS,
            doc = "TLS KeyStore type configuration for internal client: JKS, PKCS12,"
                  + " used by the internal client to authenticate with Pulsar brokers"
    )
    private String brokerClientTlsKeyStoreType = "JKS";
    @FieldContext(
            category = CATEGORY_KEYSTORE_TLS,
            doc = "TLS KeyStore path for internal client, "
                  + " used by the internal client to authenticate with Pulsar brokers"
    )
    private String brokerClientTlsKeyStore = null;
    @FieldContext(
            category = CATEGORY_KEYSTORE_TLS,
            doc = "TLS KeyStore password for internal client, "
                  + " used by the internal client to authenticate with Pulsar brokers"
    )
    @ToString.Exclude
    private String brokerClientTlsKeyStorePassword = null;
    @FieldContext(
            category = CATEGORY_KEYSTORE_TLS,
            doc = "Specify the tls cipher the internal client will use to negotiate during TLS Handshake"
                  + " (a comma-separated list of ciphers).\n\n"
                  + "Examples:- [TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256].\n"
                  + " used by the internal client to authenticate with Pulsar brokers"
    )
    private Set<String> brokerClientTlsCiphers = new TreeSet<>();
    @FieldContext(
            category = CATEGORY_KEYSTORE_TLS,
            doc = "Specify the tls protocols the broker will use to negotiate during TLS handshake"
                  + " (a comma-separated list of protocol names).\n\n"
                  + "Examples:- [TLSv1.3, TLSv1.2] \n"
                  + " used by the internal client to authenticate with Pulsar brokers"
    )
    private Set<String> brokerClientTlsProtocols = new TreeSet<>();
    @FieldContext(
            category = CATEGORY_TLS,
            doc = "TLS key exchange groups (a comma-separated list, in preference order) that"
                    + " the broker's internal client offers on its connections to brokers"
                    + " during the TLS handshake. Empty (the default) keeps the TLS engine defaults, which prefer"
                    + " the post-quantum hybrid X25519MLKEM768 on the OpenSSL engine, Conscrypt and recent JDKs."
                    + " Listing only post-quantum groups (for example X25519MLKEM768) requires post-quantum key"
                    + " exchange and rejects peers that do not support it: these groups exist only in TLS 1.3, so only"
                    + " TLS 1.3 is then enabled, and it is a configuration error to also enable an older version"
                    + " with the matching TLS protocols setting. Groups the TLS engine does not support are skipped"
                    + " with a warning.\n\n"
                    + "Example:- [X25519MLKEM768, x25519, secp256r1]"
    )
    private List<String> brokerClientTlsNamedGroups = new ArrayList<>();
    @FieldContext(
            category = CATEGORY_TLS,
            doc = "PIP-478 TLS factory (PulsarTlsFactory) class name for the broker's own outbound "
                    + "(broker-to-broker) client connections (purpose BROKER_CLIENT). An empty value or the "
                    + "literal 'default' selects the built-in default factory composed from the brokerClient "
                    + "tls* settings, otherwise the named class is instantiated via its public no-arg "
                    + "constructor. This is the only outbound-client TLS path; the removed PIP-337 "
                    + "brokerClientSslFactoryPlugin keys are rejected at startup when set to a non-default "
                    + "value.")
    private String brokerClientTlsFactoryClassName = "";
    @FieldContext(
            category = CATEGORY_TLS,
            doc = "PIP-478 configuration parameters for brokerClientTlsFactoryClassName. Accepts a JSON "
                    + "object or a comma-separated key=value list.")
    private String brokerClientTlsFactoryConfig = "";
    @FieldContext(
            category = CATEGORY_TLS,
            doc = "PIP-478: the name of a JSSE (SSLContext) provider — a java.security.Provider that supplies "
                    + "an SSLContext (TLS) implementation (e.g. the BouncyCastle JSSE provider BCJSSE for FIPS, "
                    + "with BCFIPS registered separately as the crypto provider it uses) — used to build the "
                    + "broker's own outbound (broker-to-broker / replication) client TLS SSLContext. When set, "
                    + "the default factory builds the JDK engine with this provider as the SSLContext provider, "
                    + "overriding the engine choice. Resolved by preferring a provider already registered in the "
                    + "JVM (Security.getProvider), falling back to the ServiceLoader mechanism, and failing "
                    + "loudly when unresolvable.")
    private String brokerClientJsseProvider = null;

    @FieldContext(
            category = CATEGORY_TLS,
            doc = "PIP-478: the JCA (material) provider for the broker's own outbound (broker-to-broker) "
                    + "client connections — the outbound counterpart of jcaProvider, on the same axis. "
                    + "Unset uses the JVM provider search order.")
    private String brokerClientJcaProvider = null;

    /* packages management service configurations (begin) */

    @FieldContext(
        category = CATEGORY_PACKAGES_MANAGEMENT,
        doc = "Enable the packages management service or not"
    )
    private boolean enablePackagesManagement = false;

    @FieldContext(
        category = CATEGORY_PACKAGES_MANAGEMENT,
        doc = "The packages management service storage service provider"
    )
    private String packagesManagementStorageProvider = "org.apache.pulsar.packages.management.storage.bookkeeper"
            + ".BookKeeperPackagesStorageProvider";

    @FieldContext(
        category = CATEGORY_PACKAGES_MANAGEMENT,
        doc = "When the packages storage provider is bookkeeper, you can use this configuration to\n"
            + "control the number of replicas for storing the package"
    )
    private int packagesReplicas = 1;

    @FieldContext(
        category = CATEGORY_PACKAGES_MANAGEMENT,
        doc = "The bookkeeper ledger root path"
    )
    private String packagesManagementLedgerRootPath = "/ledgers";

    @FieldContext(
        category = CATEGORY_PACKAGES_MANAGEMENT,
        doc = "Whether new package metadata writes use JSON (safe) or the legacy Java serialization format. "
            + "Defaults to true. Set to false only as a temporary rollback path; the legacy format will be "
            + "removed in a future release."
    )
    private boolean packagesManagementJsonSerializationEnabled = true;

    @FieldContext(
        category = CATEGORY_PACKAGES_MANAGEMENT,
        doc = "Whether to accept reading legacy Java-serialized package metadata written by older brokers. "
            + "A strict ObjectInputFilter allowlist is applied unconditionally whenever the legacy path "
            + "runs. Defaults to true for upgrade compatibility; disable once all existing packages have "
            + "been re-uploaded or rewritten via updateMeta. This default is scheduled to flip to false in "
            + "a future release."
    )
    private boolean packagesManagementAllowLegacyJavaSerialization = true;

    /* packages management service configurations (end) */

    @FieldContext(
            category = CATEGORY_PLUGIN,
            doc = "The directory to locate broker additional servlet"
    )
    private String additionalServletDirectory = "./brokerAdditionalServlet";

    @FieldContext(
            category = CATEGORY_PLUGIN,
            doc = "List of broker additional servlet to load, which is a list of broker additional servlet names"
    )
    private Set<String> additionalServlets = new TreeSet<>();

    /**
     * @deprecated Use {@link #getSubscriptionTypesEnabled()} instead
     */
    @Deprecated
    public boolean isSubscriptionKeySharedEnable() {
        return subscriptionKeySharedEnable && subscriptionTypesEnabled.contains("Key_Shared");
    }

    public String getMetadataStoreUrl() {
        if (StringUtils.isNotBlank(metadataStoreUrl)) {
            return metadataStoreUrl;
        } else if (StringUtils.isNotBlank(zookeeperServers)) {
            // Fallback to old setting
            return ZKMetadataStore.ZK_SCHEME_IDENTIFIER + zookeeperServers;
        } else {
            return "";
        }
    }

    /**
     * Tells whether the selected metadata store implementation is based on ZooKeeper.
     */
    public boolean isMetadataStoreBackedByZookeeper() {
        return MetadataStoreFactory.isBasedOnZookeeper(getMetadataStoreUrl());
    }

    public String getConfigurationMetadataStoreUrl() {
        if (StringUtils.isNotBlank(configurationMetadataStoreUrl)) {
            return configurationMetadataStoreUrl;
        } else if (StringUtils.isNotBlank(configurationStoreServers)) {
            return configurationStoreServers;
        } else if (StringUtils.isNotBlank(globalZookeeperServers)) {
            return globalZookeeperServers;
        } else {
            // Fallback to local zookeeper
            return getMetadataStoreUrl();
        }
    }

    public boolean isConfigurationStoreSeparated() {
        return !Objects.equals(getConfigurationMetadataStoreUrl(), getMetadataStoreUrl());
    }

    public boolean isBookkeeperMetadataStoreSeparated() {
        return StringUtils.isNotBlank(bookkeeperMetadataServiceUri);
    }

    public String getBookkeeperMetadataStoreUrl() {
        if (isBookkeeperMetadataStoreSeparated()) {
            return bookkeeperMetadataServiceUri;
        } else {
            // Fallback to same metadata service used by broker, adding the "metadata-store" to specify the BK
            // metadata adapter
            // Note: chroot is not settable by using 'zookeeperServers' config.
            return "metadata-store:" + getMetadataStoreUrl() + BookKeeperConstants.DEFAULT_ZK_LEDGERS_ROOT_PATH;
        }
    }

    public Object getProperty(String key) {
        return properties.get(key);
    }

    @Override
    public Properties getProperties() {
        return properties;
    }

    @Override
    public void setProperties(Properties properties) {
        this.properties = properties;
    }

    public boolean isDefaultTopicTypePartitioned() {
        return TopicType.PARTITIONED.equals(allowAutoTopicCreationType);
    }

    /**
     * Returns the max uncompressed size of a message payload that the broker decompresses: the configured value, but
     * never lower than {@link #getMaxMessageSize()}. A value less than or equal to 0 means no limit.
     */
    public int getMaxMessageUncompressedSize() {
        if (maxMessageUncompressedSize <= 0) {
            return maxMessageUncompressedSize;
        }
        return Math.max(maxMessageUncompressedSize, maxMessageSize);
    }

    public int getBrokerDeleteInactiveTopicsMaxInactiveDurationSeconds() {
        if (brokerDeleteInactiveTopicsMaxInactiveDurationSeconds == null) {
            return brokerDeleteInactiveTopicsFrequencySeconds;
        } else {
            return brokerDeleteInactiveTopicsMaxInactiveDurationSeconds;
        }
    }

    public SchemaCompatibilityStrategy getSchemaCompatibilityStrategy() {
        if (SchemaCompatibilityStrategy.isUndefined(schemaCompatibilityStrategy)) {
            return SchemaCompatibilityStrategy.FULL;
        }
        return schemaCompatibilityStrategy;
    }

    public int getManagedLedgerMaxUnackedRangesToPersistInMetadataStore() {
        return managedLedgerMaxUnackedRangesToPersistInZooKeeper > 0
                ? managedLedgerMaxUnackedRangesToPersistInZooKeeper :
                managedLedgerMaxUnackedRangesToPersistInMetadataStore;
    }

    public long getMetadataStoreSessionTimeoutMillis() {
        return zooKeeperSessionTimeoutMillis > 0 ? zooKeeperSessionTimeoutMillis : metadataStoreSessionTimeoutMillis;
    }

    public int getMetadataStoreOperationTimeoutSeconds() {
        return zooKeeperOperationTimeoutSeconds > 0 ? zooKeeperOperationTimeoutSeconds
                : metadataStoreOperationTimeoutSeconds;
    }

    public int getMetadataStoreCacheExpirySeconds() {
        return zooKeeperCacheExpirySeconds > 0 ? zooKeeperCacheExpirySeconds : metadataStoreCacheExpirySeconds;
    }

    public boolean isMetadataStoreAllowReadOnlyOperations() {
        return zooKeeperAllowReadOnlyOperations || metadataStoreAllowReadOnlyOperations;
    }

    public long getManagedLedgerCacheEvictionIntervalMs() {
        return managedLedgerCacheEvictionFrequency > 0
                ? (long) (1000 / Math.max(
                        Math.min(managedLedgerCacheEvictionFrequency, MAX_ML_CACHE_EVICTION_FREQUENCY),
                                   MIN_ML_CACHE_EVICTION_FREQUENCY))
                : Math.min(MAX_ML_CACHE_EVICTION_INTERVAL_MS, managedLedgerCacheEvictionIntervalMs);
    }

    public int getTopicOrderedExecutorThreadNum() {
        return numWorkerThreadsForNonPersistentTopic > 0
                ? numWorkerThreadsForNonPersistentTopic : topicOrderedExecutorThreadNum;
    }

    public Map<String, String> lookupProperties() {
        final var map = new HashMap<String, String>();
        properties.forEach((key, value) -> {
            if (key instanceof String && value instanceof String && ((String) key).startsWith(lookupPropertyPrefix)) {
                map.put((String) key, (String) value);
            }
        });
        return map;
    }

    /** Resolve the initial poll interval and the exponential backoff cap, before jitter. */
    public Range<Integer> resolveScalableTopicDrainPollIntervalSeconds() {
        String[] parts = scalableTopicDrainPollIntervalSeconds.orElse("").split(",", -1);
        String error = "scalableTopicDrainPollIntervalSeconds requires two positive integers in seconds,"
                + " initial <= maximum (for example 2,900)";
        if (parts.length != 2) {
            throw new IllegalArgumentException(error);
        }
        try {
            int initial = Integer.parseInt(parts[0].trim());
            int max = Integer.parseInt(parts[1].trim());
            if (initial <= 0 || initial > max) {
                throw new IllegalArgumentException(error);
            }
            return Range.closed(initial, max);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(error, e);
        }
    }

    public boolean isLoadBalancerServiceUnitTableViewSyncerEnabled() {
        return loadBalancerServiceUnitTableViewSyncer != ServiceUnitTableViewSyncerType.None;
    }

    public enum ServiceUnitTableViewSyncerType {
        None,
        MetadataStoreToSystemTopicSyncer,
        SystemTopicToMetadataStoreSyncer;
    }

    /**
     * The effective TLS client-auth mode of the TLS listeners, resolved from {@code tlsClientAuthMode}, the
     * deprecated {@code tlsRequireTrustedClientCertOnConnect} and the authentication settings; see
     * {@link TlsFactorySupport#resolveClientAuthMode}.
     *
     * @return the effective mode
     * @throws IllegalArgumentException if the settings conflict
     */
    @SuppressWarnings("deprecation")
    public TlsClientAuthMode resolveTlsClientAuthMode() {
        return TlsFactorySupport.resolveClientAuthMode(tlsClientAuthMode, tlsRequireTrustedClientCertOnConnect,
                authenticationEnabled, authenticationProviders);
    }

    /**
     * Resolve the effective TLS client-auth mode like {@link #resolveTlsClientAuthMode()} and log it with where it
     * came from; see {@link TlsFactorySupport#logClientAuthMode}. Called once when a component with a TLS listener
     * starts.
     *
     * @param component the component name for the log
     * @return the effective mode
     * @throws IllegalArgumentException if the settings conflict
     */
    @SuppressWarnings("deprecation")
    public TlsClientAuthMode logTlsClientAuthMode(String component) {
        return TlsFactorySupport.logClientAuthMode(component, tlsClientAuthMode, tlsRequireTrustedClientCertOnConnect,
                authenticationEnabled, authenticationProviders);
    }
}
