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
package org.apache.pulsar.websocket.service;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;
import lombok.Getter;
import lombok.Setter;
import lombok.ToString;
import org.apache.pulsar.broker.authorization.PulsarAuthorizationProvider;
import org.apache.pulsar.broker.tls.TlsFactorySupport;
import org.apache.pulsar.common.configuration.FieldContext;
import org.apache.pulsar.common.configuration.PulsarConfiguration;
import org.apache.pulsar.common.tls.TlsClientAuthMode;

@Getter
@Setter
public class WebSocketProxyConfiguration implements PulsarConfiguration {
    @FieldContext(required = true, doc = "Name of the cluster to which this broker belongs to")
    private String clusterName;

    @FieldContext(doc = "The HTTPS REST service URL to connect to broker")
    private String serviceUrl;

    @FieldContext(doc = "The HTTPS REST service TLS URL")
    private String serviceUrlTls;

    @FieldContext(doc = "The broker binary service URL (for produce and consume operations)")
    private String brokerServiceUrl;

    @FieldContext(doc = "The secured broker binary service URL (for produce and consume operations)")
    private String brokerServiceUrlTls;

    @FieldContext(doc = "Path for the file used to determine the rotation status for the broker "
            + "when responding to service discovery health checks")
    private String statusFilePath;

    @Deprecated
    @FieldContext(
            doc = "Configuration Store connection string",
            deprecated = true
    )
    private String globalZookeeperServers;

    @Deprecated
    @FieldContext(
            deprecated = true,
            doc = "Configuration store connection string (as a comma-separated list). Deprecated in favor of "
                    + "`configurationMetadataStoreUrl`"
    )
    private String configurationStoreServers;

    @FieldContext(doc = "Connection string of configuration metadata store servers")
    private String configurationMetadataStoreUrl;

    @FieldContext(doc = "Metadata store session timeout in milliseconds.")
    private long metadataStoreSessionTimeoutMillis = 30_000;

    @FieldContext(doc = "Metadata store cache expiry time in seconds.")
    private int metadataStoreCacheExpirySeconds = 300;

    @FieldContext(doc = "Is metadata store read-only operations.")
    private boolean metadataStoreAllowReadOnlyOperations;

    @FieldContext(
            deprecated = true,
            doc = "ZooKeeper session timeout in milliseconds. "
                        + "@deprecated - Use metadataStoreSessionTimeoutMillis instead.")
    private long zooKeeperSessionTimeoutMillis = -1;

    @FieldContext(
            deprecated = true,
            doc = "ZooKeeper cache expiry time in seconds. "
                        + "@deprecated - Use metadataStoreCacheExpirySeconds instead.")
    private int zooKeeperCacheExpirySeconds = -1;

    @FieldContext(doc = "Port to use to server HTTP request")
    private Optional<Integer> webServicePort = Optional.of(8080);

    @FieldContext(doc = "Port to use to server HTTPS request")
    private Optional<Integer> webServicePortTls = Optional.empty();

    @FieldContext(doc = "Hostname or IP address the service binds on, default is 0.0.0.0.")
    private String bindAddress = "0.0.0.0";

    @FieldContext(doc = "Enable or disable the use of HA proxy protocol for resolving the client IP for http/https "
                    + "requests. Default is false.")
    private boolean webServiceHaProxyProtocolEnabled = false;

    @FieldContext(doc = "Trust X-Forwarded-For header for resolving the client IP for http/https requests.\n"
                    + "Default is false.")
    private boolean webServiceTrustXForwardedFor = false;

    @FieldContext(doc =
            "Add detailed client/remote and server/local addresses and ports to http/https request logging.\n"
                    + "Defaults to true when either webServiceHaProxyProtocolEnabled or webServiceTrustXForwardedFor "
                    + "is enabled.")
    private Boolean webServiceLogDetailedAddresses;

    @FieldContext(doc = "Maximum size of a text message during parsing in WebSocket proxy")
    private int webSocketMaxTextFrameSize = 1024 * 1024;
    // --- Authentication ---
    @FieldContext(doc = "Enable authentication")
    private boolean authenticationEnabled;

    @FieldContext(doc = "Authentication provider name list, which is a list of class names")
    private Set<String> authenticationProviders = new TreeSet<>();

    @FieldContext(doc = "Enforce authorization")
    private boolean authorizationEnabled;

    @FieldContext(doc = "Authorization provider fully qualified class name")
    private String authorizationProvider = PulsarAuthorizationProvider.class.getName();

    @FieldContext(doc = "Role names that are treated as \"super-user\", "
            + "which means they can do all admin operations and publish to or consume from all topics")
    private Set<String> superUserRoles = new TreeSet<>();

    @FieldContext(doc = "Allow wildcard matching in authorization "
            + "(wildcard matching only applicable if wildcard-char: "
            + "presents at first or last position. For example: *.pulsar.service,pulsar.service.*)")
    private boolean authorizationAllowWildcardsMatching = false;

    @FieldContext(doc = "Proxy authentication settings used to connect to brokers")
    private String brokerClientAuthenticationPlugin;

    @FieldContext(doc = "Proxy authentication parameters used to connect to brokers")
    private String brokerClientAuthenticationParameters;

    @FieldContext(doc = "Path for the trusted TLS certificate file for outgoing connection to a server (broker)")
    private String brokerClientTrustCertsFilePath = "";

    // Note: name matches the ServiceConfiguration name to ensure correct mapping
    @FieldContext(doc = "Enable TLS hostname verification when connecting to broker. Enabled by default since "
            + "Pulsar 5.0 (PIP-478): a broker whose certificate does not match its hostname/SAN is rejected.")
    private boolean tlsHostnameVerificationEnabled = true;

    @FieldContext(doc = "Number of IO threads in Pulsar client used in WebSocket proxy")
    private int webSocketNumIoThreads = Runtime.getRuntime().availableProcessors();

    @FieldContext(doc = "Number of threads to used in HTTP server")
    private int numHttpServerThreads = Math.max(6, Runtime.getRuntime().availableProcessors());

    @FieldContext(doc = "Number of threads used by Websocket service")
    private int webSocketNumServiceThreads = 20;

    @FieldContext(doc = "Max concurrent web requests")
    private int maxConcurrentHttpRequests = 1024;

    @FieldContext(doc = "Capacity for thread pool queue in the HTTP server"
                    + " Default is set to 8192."
    )
    private int httpServerThreadPoolQueueSize = 8192;

    @FieldContext(doc = "Capacity for accept queue in the HTTP server"
                    + " Default is set to 8192."
    )
    private int httpServerAcceptQueueSize = 8192;

    @FieldContext(doc = "Maximum number of inbound http connections. "
            + "(0 to disable limiting)")
    private int maxHttpServerConnections = 2048;

    @FieldContext(doc = "Number of connections per broker in Pulsar client used in WebSocket proxy")
    private int webSocketConnectionsPerBroker = Runtime.getRuntime().availableProcessors();

    @FieldContext(doc = "Memory limit in MBs for direct memory in Pulsar Client used in WebSocket proxy")
    private int webSocketPulsarClientMemoryLimitInMB = 0;

    @FieldContext(doc = "Timeout of idling WebSocket session (in milliseconds)")
    private int webSocketSessionIdleTimeoutMillis = 300000;

    @FieldContext(doc = "Interval of time to sending the ping to keep alive. This value greater than 0 means enabled")
    private int webSocketPingDurationSeconds = -1;

    @FieldContext(doc = "When this parameter is not empty, unauthenticated users perform as anonymousUserRole")
    private String anonymousUserRole = null;

    /* --- TLS --- */
    @Deprecated
    private boolean tlsEnabled = false;

    @FieldContext(doc = "Enable TLS of broker client")
    private boolean brokerClientTlsEnabled = false;

    @FieldContext(doc = "Path for the TLS certificate file")
    private String tlsCertificateFilePath;

    @FieldContext(doc = "Path for the TLS private key file")
    private String tlsKeyFilePath;

    @FieldContext(doc = "Path for the trusted TLS certificate file")
    private String tlsTrustCertsFilePath = "";

    @FieldContext(doc = "Accept untrusted TLS certificate from client and broker")
    private boolean tlsAllowInsecureConnection = false;

    @FieldContext(
        deprecated = true,
        doc = "Deprecated: use tlsClientAuthMode=REQUIRE instead. Whether a trusted client certificate "
            + "is required; the connection is rejected if the client certificate is missing or not "
            + "trusted. Setting it to true together with tlsClientAuthMode=NONE or OPTIONAL is a "
            + "configuration error."
    )
    @Deprecated
    private boolean tlsRequireTrustedClientCertOnConnect = false;

    @FieldContext(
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

    @FieldContext(doc = "TLS cert refresh duration (in seconds). Set 0 to disable the background rotation "
            + "check, so the TLS material loaded at startup is kept until restart.")
    private long tlsCertRefreshCheckDurationSec = 300;

    @FieldContext(doc = "PIP-478 TLS factory (PulsarTlsFactory) class name for the WebSocket proxy's web "
            + "server TLS (purpose WEB). When set, the new PIP-478 TLS SPI is used instead of the built-in "
            + "file-based TLS loading: an empty value or the literal 'default' selects the built-in default "
            + "factory composed from these tls* settings, otherwise the named class is instantiated via its "
            + "public no-arg constructor. This is the WebSocket proxy's first TLS-factory pluggability.")
    private String tlsFactoryClassName = "";
    @FieldContext(doc = "PIP-478 configuration parameters for tlsFactoryClassName. Accepts a JSON object or "
            + "a comma-separated key=value list.")
    private String tlsFactoryConfig = "";

    @FieldContext(doc = "PIP-478 TLS factory (PulsarTlsFactory) class name for the WebSocket proxy's own "
            + "outbound (websocket-to-broker) client connections (purpose BROKER_CLIENT). An empty value or "
            + "the literal 'default' selects the built-in default factory composed from the broker-client "
            + "tls* settings, otherwise the named class is instantiated via its public no-arg constructor. "
            + "This is the only outbound-client TLS-factory path for the WebSocket proxy.")
    private String brokerClientTlsFactoryClassName = "";
    @FieldContext(doc = "PIP-478 configuration parameters for brokerClientTlsFactoryClassName. Accepts a JSON "
            + "object or a comma-separated key=value list.")
    private String brokerClientTlsFactoryConfig = "";

    /**** --- KeyStore TLS config variables. --- ****/
    @FieldContext(
            doc = "Enable TLS with KeyStore type configuration for WebSocket"
    )
    private boolean tlsEnabledWithKeyStore = false;

    @FieldContext(
            doc = "Specify the TLS provider for the WebSocket service: SunJSSE, Conscrypt and etc.\n"
                    + "Leave unset (the default) to use Conscrypt when it is available on this platform, else\n"
                    + "the JVM's default provider; a configured name is pinned and startup fails if it cannot be\n"
                    + "resolved. Conscrypt ships native libraries for x86_64 and, since 2.6.1, aarch64 — but not\n"
                    + "for every platform, which is why the default falls back instead of failing where it cannot\n"
                    + "load; pinning it explicitly there does fail."
    )
    private String tlsProvider = null;

    @FieldContext(
            doc = "PIP-478: the name of a JSSE (SSLContext) provider — a java.security.Provider that supplies "
                    + "an SSLContext (TLS) implementation (e.g. the BouncyCastle JSSE provider BCJSSE for FIPS, "
                    + "with BCFIPS registered separately as the crypto provider it uses) — used to build the "
                    + "WebSocket service's web-listener TLS SSLContext. When set, the default factory builds the "
                    + "JDK engine with this provider as the SSLContext provider. Resolved by preferring a "
                    + "provider already registered in the JVM (Security.getProvider), falling back to the "
                    + "ServiceLoader mechanism, and failing loudly when unresolvable."
    )
    private String jsseProvider = null;

    @FieldContext(
            doc = "PIP-478: the Netty SSL engine provider for the WebSocket proxy's own outbound "
                    + "(proxy-to-broker) client connections — JDK, OPENSSL or OPENSSL_REFCNT. The "
                    + "listener-side tlsProvider governs the proxy's web server only; this is the outbound "
                    + "counterpart, matching the broker's brokerClientSslProvider. Leave unset to keep the "
                    + "JVM default."
    )
    private String brokerClientSslProvider = null;

    @FieldContext(
            doc = "PIP-478: the name of a JSSE (SSLContext) provider used for the WebSocket proxy's own "
                    + "outbound (proxy-to-broker) client connections (e.g. BCJSSE for FIPS). The "
                    + "listener-side jsseProvider governs the proxy's web server only; this is the outbound "
                    + "counterpart, matching the broker's brokerClientJsseProvider. Applied independently of "
                    + "brokerClientTlsFactoryClassName. Leave unset to use the JVM provider search order."
    )
    private String brokerClientJsseProvider = null;

    @FieldContext(
            doc = "TLS key exchange groups (a comma-separated list, in preference order) that"
                    + " the WebSocket proxy offers on its connections to brokers"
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
            doc = "PIP-478: the name of a JCA (material) provider — a java.security.Provider supplying the "
                    + "KeyStore, CertificateFactory and KeyFactory engines that parse the TLS material (e.g. "
                    + "BCFIPS for FIPS, alongside jsseProvider=BCJSSE). A distinct axis from jsseProvider, "
                    + "which supplies the SSLContext. Unset uses the JVM provider search order. Applies to "
                    + "the WebSocket proxy's web listener."
    )
    private String jcaProvider = null;

    @FieldContext(
            doc = "PIP-478: the JCA (material) provider for the WebSocket proxy's own outbound "
                    + "(proxy-to-broker) client connections — the outbound counterpart of jcaProvider."
    )
    private String brokerClientJcaProvider = null;

    @FieldContext(
            doc = "TLS KeyStore type configuration in WebSocket: JKS, PKCS12"
    )
    private String tlsKeyStoreType = "JKS";

    @FieldContext(
            doc = "TLS KeyStore path in WebSocket"
    )
    private String tlsKeyStore = null;

    @FieldContext(
            doc = "TLS KeyStore password for WebSocket"
    )
    @ToString.Exclude
    private String tlsKeyStorePassword = null;

    @FieldContext(
            doc = "TLS TrustStore type configuration in WebSocket: JKS, PKCS12"
    )
    private String tlsTrustStoreType = "JKS";

    @FieldContext(
            doc = "TLS TrustStore path in WebSocket"
    )
    private String tlsTrustStore = null;

    @FieldContext(
            doc = "TLS TrustStore password for WebSocket, null means empty password."
    )
    @ToString.Exclude
    private String tlsTrustStorePassword = null;

    @FieldContext(
            doc = "Specify the tls protocols the proxy's web service will use to negotiate during TLS Handshake.\n\n"
                    + "Example:- [TLSv1.3, TLSv1.2]"
    )
    private Set<String> webServiceTlsProtocols = new TreeSet<>();

    @FieldContext(
            doc = "Specify the tls cipher the proxy's web service will use to negotiate during TLS Handshake.\n\n"
                    + "Example:- [TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256]"
    )
    private Set<String> webServiceTlsCiphers = new TreeSet<>();

    @FieldContext(
            doc = "TLS key exchange groups (a comma-separated list, in preference order) that"
                    + " the WebSocket service offers and accepts"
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
            doc = "CryptoKeyReader factory classname to support encryption at websocket."
    )
    private String cryptoKeyReaderFactoryClassName;

    @FieldContext(doc = "Key-value properties. Types are all String")
    private Properties properties = new Properties();

    public long getMetadataStoreSessionTimeoutMillis() {
        return zooKeeperSessionTimeoutMillis > 0 ? zooKeeperSessionTimeoutMillis : metadataStoreSessionTimeoutMillis;
    }

    public int getMetadataStoreCacheExpirySeconds() {
        return zooKeeperCacheExpirySeconds > 0 ? zooKeeperCacheExpirySeconds : metadataStoreCacheExpirySeconds;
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
