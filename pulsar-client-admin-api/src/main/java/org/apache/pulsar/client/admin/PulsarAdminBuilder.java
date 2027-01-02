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
package org.apache.pulsar.client.admin;

import java.net.InetSocketAddress;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.client.api.Authentication;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.PulsarClientException.UnsupportedAuthenticationException;
import org.apache.pulsar.client.api.PulsarClientSharedResources;

/**
 * Builder class for a {@link PulsarAdmin} instance.
 *
 */
public interface PulsarAdminBuilder {

    /**
     * @return the new {@link PulsarAdmin} instance
     * @throws PulsarClientException if the admin client cannot be created
     * @throws IllegalStateException if a {@code PulsarTlsFactory} set on this builder's configuration was
     *         already taken by an earlier {@code build()} — taking it initializes it, so it belongs to that
     *         build and cannot be handed over twice. Deliberately unchecked: it reports a programming error
     *         in how the builder is used, not a failure to reach or configure a cluster, so it is not
     *         something a caller catching {@link PulsarClientException} should be made to handle
     */
    PulsarAdmin build() throws PulsarClientException;

    /**
     * Load the configuration from provided <tt>config</tt> map.
     *
     * <p>Example:
     *
     * <pre>
     * {@code
     * Map<String, Object> config = new HashMap<>();
     * config.put("serviceUrl", "pulsar://localhost:6650");
     *
     * PulsarAdminBuilder builder = ...;
     * builder = builder.loadConf(config);
     *
     * PulsarAdmin client = builder.build();
     * }
     * </pre>
     *
     * @param config
     *            configuration to load
     * @return the client builder instance
     */
    PulsarAdminBuilder loadConf(Map<String, Object> config);

    /**
     * Create a copy of the current client builder.
     * <p/>
     * Cloning the builder can be used to share an incomplete configuration and specialize it multiple times. For
     * example:
     *
     * <pre>
     * PulsarAdminBuilder builder = PulsarAdmin.builder().allowTlsInsecureConnection(false);
     *
     * PulsarAdmin client1 = builder.clone().serviceHttpUrl(URL_1).build();
     * PulsarAdmin client2 = builder.clone().serviceHttpUrl(URL_2).build();
     * </pre>
     */
    PulsarAdminBuilder clone();

    /**
     * Set the Pulsar service HTTP URL for the admin endpoint (eg. "http://my-broker.example.com:8080", or
     * "https://my-broker.example.com:8443" for TLS)
     */
    PulsarAdminBuilder serviceHttpUrl(String serviceHttpUrl);

    /**
     * Set the authentication provider to use in the Pulsar client instance.
     * <p/>
     * Example:
     * <p/>
     *
     * <pre>
     * <code>
     * String AUTH_CLASS = "org.apache.pulsar.client.impl.auth.AuthenticationTls";
     * String AUTH_PARAMS = "tlsCertFile:/my/cert/file,tlsKeyFile:/my/key/file";
     *
     * PulsarAdmin client = PulsarAdmin.builder()
     *          .serviceHttpUrl(SERVICE_HTTP_URL)
     *          .authentication(AUTH_CLASS, AUTH_PARAMS)
     *          .build();
     * ....
     * </code>
     * </pre>
     *
     * @param authPluginClassName
     *            name of the Authentication-Plugin you want to use
     * @param authParamsString
     *            string which represents parameters for the Authentication-Plugin, e.g., "key1:val1,key2:val2"
     * @throws UnsupportedAuthenticationException
     *             failed to instantiate specified Authentication-Plugin
     */
    PulsarAdminBuilder authentication(String authPluginClassName, String authParamsString)
            throws UnsupportedAuthenticationException;

    /**
     * Set the authentication provider to use in the Pulsar client instance.
     * <p/>
     * Example:
     * <p/>
     *
     * <pre>{@code
     * String AUTH_CLASS = "org.apache.pulsar.client.impl.auth.AuthenticationTls";
     *
     * Map<String, String> conf = new TreeMap<>();
     * conf.put("tlsCertFile", "/my/cert/file");
     * conf.put("tlsKeyFile", "/my/key/file");
     *
     * PulsarAdmin client = PulsarAdmin.builder()
     *          .serviceHttpUrl(SERVICE_HTTP_URL)
     *          .authentication(AUTH_CLASS, conf)
     *          .build();
     * ....
     * }
     * </pre>
     *
     * @param authPluginClassName
     *            name of the Authentication-Plugin you want to use
     * @param authParams
     *            map which represents parameters for the Authentication-Plugin
     * @throws UnsupportedAuthenticationException
     *             failed to instantiate specified Authentication-Plugin
     */
    PulsarAdminBuilder authentication(String authPluginClassName, Map<String, String> authParams)
            throws UnsupportedAuthenticationException;

    /**
     * Set the authentication provider to use in the Pulsar admin instance.
     * <p/>
     * Example:
     * <p/>
     *
     * <pre>{@code
     * String AUTH_CLASS = "org.apache.pulsar.client.impl.auth.AuthenticationTls";
     *
     * Map<String, String> conf = new TreeMap<>();
     * conf.put("tlsCertFile", "/my/cert/file");
     * conf.put("tlsKeyFile", "/my/key/file");
     *
     * Authentication auth = AuthenticationFactor.create(AUTH_CLASS, conf);
     *
     * PulsarAdmin admin = PulsarAdmin.builder()
     *          .serviceHttpUrl(SERVICE_URL)
     *          .authentication(auth)
     *          .build();
     * ....
     * }
     * </pre>
     *
     * @param authentication
     *            an instance of the {@link Authentication} provider already constructed
     */
    PulsarAdminBuilder authentication(Authentication authentication);

    /**
     * Set the path to the TLS key file.
     *
     * @param tlsKeyFilePath
     * @return the admin builder instance
     */
    PulsarAdminBuilder tlsKeyFilePath(String tlsKeyFilePath);

    /**
     * Set the path to the TLS certificate file.
     *
     * @param tlsCertificateFilePath
     * @return the admin builder instance
     */
    PulsarAdminBuilder tlsCertificateFilePath(String tlsCertificateFilePath);

    /**
     * Set the path to the trusted TLS certificate file.
     *
     * @param tlsTrustCertsFilePath
     */
    PulsarAdminBuilder tlsTrustCertsFilePath(String tlsTrustCertsFilePath);

    /**
     * Configure whether the Pulsar admin client accept untrusted TLS certificate from broker <i>(default: false)</i>.
     *
     * @param allowTlsInsecureConnection
     */
    PulsarAdminBuilder allowTlsInsecureConnection(boolean allowTlsInsecureConnection);

    /**
     * It allows to validate hostname verification when client connects to broker over TLS. It validates incoming x509
     * certificate and matches provided hostname(CN/SAN) with expected broker's host name. It follows RFC 2818, 3.1.
     * Server Identity hostname verification.
     *
     * <p>The CN is only a fallback, and only on the default engines: it is consulted when the client connects by
     * hostname and the certificate carries no {@code dNSName} SAN, and ignored once any is present. A client that
     * pins Conscrypt as its JSSE provider verifies against the SAN alone and never falls back to the CN (Pulsar
     * 5.0, PIP-478). A connection to an IP literal is matched against {@code iPAddress} SANs, never the CN.
     *
     * @see <a href="https://tools.ietf.org/html/rfc2818">rfc2818</a>
     *
     * @param enableTlsHostnameVerification
     */
    PulsarAdminBuilder enableTlsHostnameVerification(boolean enableTlsHostnameVerification);

    /**
     * If Tls is enabled, whether use KeyStore type as tls configuration parameter.
     * False means use default pem type configuration.
     *
     * @param useKeyStoreTls
     */
    PulsarAdminBuilder useKeyStoreTls(boolean useKeyStoreTls);

    /**
     * The name of the security provider used for SSL connections.
     * Default value is the default security provider of the JVM.
     *
     * @param sslProvider
     */
    PulsarAdminBuilder sslProvider(String sslProvider);

    /**
     * The file format of the key store file.
     *
     * @param tlsKeyStoreType
     * @return the admin builder instance
     */
    PulsarAdminBuilder tlsKeyStoreType(String tlsKeyStoreType);

    /**
     * The location of the key store file.
     *
     * @param tlsTrustStorePath
     * @return the admin builder instance
     */
    PulsarAdminBuilder tlsKeyStorePath(String tlsTrustStorePath);

    /**
     * The store password for the key store file.
     *
     * @param tlsKeyStorePassword
     * @return the admin builder instance
     */
    PulsarAdminBuilder tlsKeyStorePassword(String tlsKeyStorePassword);

    /**
     * The file format of the trust store file.
     *
     * @param tlsTrustStoreType
     */
    PulsarAdminBuilder tlsTrustStoreType(String tlsTrustStoreType);

    /**
     * The location of the trust store file.
     *
     * @param tlsTrustStorePath
     */
    PulsarAdminBuilder tlsTrustStorePath(String tlsTrustStorePath);

    /**
     * The store password for the key store file.
     *
     * @param tlsTrustStorePassword
     * @return the client builder instance
     */
    PulsarAdminBuilder tlsTrustStorePassword(String tlsTrustStorePassword);

    /**
     * A list of cipher suites.
     * This is a named combination of authentication, encryption, MAC and key exchange algorithm
     * used to negotiate the security settings for a network connection using TLS or SSL network protocol.
     * By default all the available cipher suites are supported.
     *
     * @param tlsCiphers
     */
    PulsarAdminBuilder tlsCiphers(Set<String> tlsCiphers);

    /**
     * The SSL protocol used to generate the SSLContext.
     * Default setting is TLS, which is fine for most cases.
     * Allowed values in recent JVMs are TLS, TLSv1.3, TLSv1.2 and TLSv1.1.
     *
     * @param tlsProtocols
     */
    PulsarAdminBuilder tlsProtocols(Set<String> tlsProtocols);

    /**
     * The TLS key exchange groups (named groups) that the admin client offers during the TLS handshake, in
     * preference order, for example {@code X25519MLKEM768}, {@code x25519} or {@code secp256r1}.
     *
     * <p>Empty (the default) keeps the TLS engine defaults, which prefer the post-quantum hybrid group
     * {@code X25519MLKEM768} on the OpenSSL engine, on Conscrypt and on recent JDKs. Listing only post-quantum
     * groups requires post-quantum key exchange, and connections to brokers or proxies that do not support it
     * fail. Groups that the TLS engine does not support are skipped with a warning; if none of the groups is
     * supported, creating the TLS context fails.
     *
     * <p>Post-quantum groups, hybrid or not, exist only in TLS 1.3, and a TLS 1.2 handshake would use a
     * classical key exchange instead. When the list has no classical group, the admin client therefore enables
     * TLS 1.3 only, and creating the TLS context fails if {@link #tlsProtocols(Set)} enables an older version.
     *
     * @param tlsNamedGroups the named groups, in preference order; null or empty keeps the TLS engine defaults
     * @return the admin builder instance
     */
    PulsarAdminBuilder tlsNamedGroups(List<String> tlsNamedGroups);

    /**
     * Set the class name of a custom {@code PulsarTlsFactory} (PIP-478) used to build the admin client's TLS
     * engines. An empty value or the literal {@code "default"} selects the built-in file-based factory
     * composed from the {@code tls*} settings; any other value is instantiated reflectively via its public
     * no-arg constructor. This is the by-name successor of the removed PIP-337 {@code sslFactoryPlugin}.
     *
     * @param tlsFactoryClassName the {@code PulsarTlsFactory} class name (blank/{@code default} for built-in)
     * @return the admin builder instance
     */
    PulsarAdminBuilder tlsFactoryClassName(String tlsFactoryClassName);

    /**
     * Set the configuration parameters passed to a custom {@link #tlsFactoryClassName(String)} as its init
     * params (PIP-478). Accepts a JSON object or a comma-separated {@code key=value} list; ignored by the
     * built-in file-based factory.
     *
     * @param tlsFactoryConfig the factory configuration (JSON object or {@code key=value} list)
     * @return the admin builder instance
     */
    PulsarAdminBuilder tlsFactoryConfig(String tlsFactoryConfig);

    /**
     * This sets the connection time out for the pulsar admin client.
     *
     * @param connectionTimeout
     * @param connectionTimeoutUnit
     */
    PulsarAdminBuilder connectionTimeout(int connectionTimeout, TimeUnit connectionTimeoutUnit);

    /**
     * This sets the server response read time out for the pulsar admin client for any request.
     *
     * @param readTimeout
     * @param readTimeoutUnit
     */
    PulsarAdminBuilder readTimeout(int readTimeout, TimeUnit readTimeoutUnit);

    /**
     * This sets the server request time out for the pulsar admin client for any request.
     *
     * @param requestTimeout
     * @param requestTimeoutUnit
     */
    PulsarAdminBuilder requestTimeout(int requestTimeout, TimeUnit requestTimeoutUnit);

    /**
     * This sets auto cert refresh time if Pulsar admin uses tls authentication.
     *
     * @param autoCertRefreshTime
     * @param autoCertRefreshTimeUnit
     */
    PulsarAdminBuilder autoCertRefreshTime(int autoCertRefreshTime, TimeUnit autoCertRefreshTimeUnit);
    /**
     *
     * @return
     */
    PulsarAdminBuilder setContextClassLoader(ClassLoader clientBuilderClassLoader);

    /**
     * Determines whether to include the "Accept-Encoding: gzip" header in HTTP requests.
     * By default, the "Accept-Encoding: gzip" header is included in HTTP requests.
     * If this is set to false, the "Accept-Encoding: gzip" header will not be included in the requests.
     *
     * @param acceptGzipCompression A flag that indicates whether to include the "Accept-Encoding: gzip" header in HTTP
     *                              requests
     */
    PulsarAdminBuilder acceptGzipCompression(boolean acceptGzipCompression);

    /**
     * Configures the maximum number of connections that the client library will establish with a single host.
     * <p>
     * By default, the connection pool maintains up to 16 connections to a single host. This method allows you to
     * modify this default behavior and limit the number of connections.
     * <p>
     * This setting can be useful in scenarios where you want to limit the resources used by the client library,
     * or control the level of parallelism for operations so that a single client does not overwhelm
     * the Pulsar cluster with too many concurrent connections.
     *
     * @param maxConnectionsPerHost the maximum number of connections to establish per host. Set to <= 0 to disable
     *                             the limit.
     * @return the PulsarAdminBuilder instance, allowing for method chaining
     */
    PulsarAdminBuilder maxConnectionsPerHost(int maxConnectionsPerHost);

    /**
     * Sets the maximum idle time for a pooled connection. If a connection is idle for more than the specified
     * amount of seconds, it will be released back to the connection pool.
     * Defaults to 60 seconds.
     *
     * @param connectionMaxIdleSeconds the maximum idle time, in seconds, for a pooled connection
     * @return the PulsarAdminBuilder instance
     */
    PulsarAdminBuilder connectionMaxIdleSeconds(int connectionMaxIdleSeconds);

    /**
     * Set the description.
     *
     * <p> By default, PulsarAdmin sends an HTTP <i>User-Agent</i> header such as
     * <code>Pulsar-Java-v&lt;x.y.z&gt;</code> when making requests to the broker.
     *
     * <p> This method provides a way to add more description to a specific PulsarAdmin instance. If it's configured,
     * the description will be appended to the original admin version string, with '-' as the separator.
     *
     * <p>For example, if the admin version is 4.0.0, and the description is "forked", the final client version string
     * will be "Pulsar-Java-v4.0.0-forked".
     *
     * @param description the description of the current PulsarAdmin instance
     * @throws IllegalArgumentException if the length of description exceeds 64
     */
    PulsarAdminBuilder description(String description);

    /**
     * Set the SOCKS5 proxy address to be used by the Pulsar Admin client for outgoing HTTP(S)
     * requests. When set, all admin traffic is tunneled through the given SOCKS5 proxy.
     *
     * @param socks5ProxyAddress the SOCKS5 proxy address (host + port), or {@code null} to disable
     * @return the admin builder instance
     */
    PulsarAdminBuilder socks5ProxyAddress(InetSocketAddress socks5ProxyAddress);

    /**
     * Set the username used to authenticate against the SOCKS5 proxy configured via
     * {@link #socks5ProxyAddress(InetSocketAddress)}. If the username is {@code null} or blank,
     * no authentication will be performed against the proxy.
     *
     * @param socks5ProxyUsername the SOCKS5 proxy username
     * @return the admin builder instance
     */
    PulsarAdminBuilder socks5ProxyUsername(String socks5ProxyUsername);

    /**
     * Set the password used to authenticate against the SOCKS5 proxy configured via
     * {@link #socks5ProxyAddress(InetSocketAddress)}. Only used when a non-blank username has
     * been configured.
     *
     * @param socks5ProxyPassword the SOCKS5 proxy password
     * @return the admin builder instance
     */
    PulsarAdminBuilder socks5ProxyPassword(String socks5ProxyPassword);

    /**
     * Provide a set of shared client resources to be reused by this client.
     * <p>
     * Providing a shared resource instance allows PulsarClient instances to share resources
     * (only support IO/event loops, timers, DNS resolver/cache) with other PulsarClient
     * instances, reducing memory footprint and thread usage when creating many clients in the same JVM.
     *
     * @param sharedResources the shared resources instance created with {@link PulsarClientSharedResources#builder()}
     * @return the adminClient builder instance
     */
    PulsarAdminBuilder sharedResources(PulsarClientSharedResources sharedResources);

}