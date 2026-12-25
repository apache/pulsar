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
package org.apache.pulsar.client.impl.auth.oauth2;

import com.google.common.annotations.VisibleForTesting;
import io.netty.handler.ssl.SslContextBuilder;
import java.io.File;
import java.io.IOException;
import java.net.MalformedURLException;
import java.net.URL;
import java.time.Duration;
import java.time.format.DateTimeParseException;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLException;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.PulsarVersion;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.impl.auth.oauth2.protocol.DefaultMetadataResolver;
import org.apache.pulsar.client.impl.auth.oauth2.protocol.Metadata;
import org.apache.pulsar.client.impl.auth.oauth2.protocol.MetadataResolver;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.client.util.PulsarHttpAsyncSslEngineFactory;
import org.apache.pulsar.common.util.PulsarSslConfiguration;
import org.apache.pulsar.common.util.PulsarSslFactory;
import org.asynchttpclient.AsyncHttpClient;
import org.asynchttpclient.DefaultAsyncHttpClient;
import org.asynchttpclient.DefaultAsyncHttpClientConfig;
import org.asynchttpclient.SslEngineFactory;

/**
 * An abstract OAuth 2.0 authorization flow.
 */
@Slf4j
abstract class FlowBase implements Flow {

    public static final String CONFIG_PARAM_CONNECT_TIMEOUT = "connectTimeout";
    public static final String CONFIG_PARAM_READ_TIMEOUT = "readTimeout";
    public static final String CONFIG_PARAM_TRUST_CERTS_FILE_PATH = "trustCertsFilePath";
    public static final String CONFIG_PARAM_CERT_FILE = "tlsCertFile";
    public static final String CONFIG_PARAM_TLS_KEY_FILE = "tlsKeyFile";
    public static final String CONFIG_PARAM_AUTO_CERT_REFRESH_DURATION = "autoCertRefreshDuration";
    public static final String CONFIG_PARAM_WELL_KNOWN_METADATA_PATH = "wellKnownMetadataPath";

    protected static final Duration DEFAULT_CONNECT_TIMEOUT = Duration.ofSeconds(10);
    protected static final Duration DEFAULT_READ_TIMEOUT = Duration.ofSeconds(30);
    protected static final Duration DEFAULT_AUTO_CERT_REFRESH_DURATION = Duration.ofSeconds(300);

    private static final long serialVersionUID = 1L;

    protected final URL issuerUrl;
    private final Duration connectTimeout;
    private final Duration readTimeout;
    private final String trustCertsFilePath;
    private final String certFile;
    private final String keyFile;
    private final long autoCertRefreshSeconds;
    protected final String wellKnownMetadataPath;
    protected transient PulsarSslFactory sslFactory;
    protected transient ScheduledExecutorService sslRefreshScheduler;
    protected transient Metadata metadata;
    private transient AsyncHttpClient httpClient;

    protected FlowBase(URL issuerUrl, Duration connectTimeout, Duration readTimeout, String trustCertsFilePath,
                       String certFile, String keyFile, Duration autoCertRefreshDuration,
                       String wellKnownMetadataPath) {
        this.issuerUrl = issuerUrl;
        this.connectTimeout = connectTimeout;
        this.readTimeout = readTimeout;
        this.trustCertsFilePath = trustCertsFilePath;
        this.certFile = certFile;
        this.keyFile = keyFile;
        this.autoCertRefreshSeconds = getParameterDurationToSeconds(CONFIG_PARAM_AUTO_CERT_REFRESH_DURATION,
                autoCertRefreshDuration, DEFAULT_AUTO_CERT_REFRESH_DURATION);
        this.wellKnownMetadataPath = wellKnownMetadataPath;
        getHttpClient();
    }

    private AsyncHttpClient defaultHttpClient(Duration readTimeout, Duration connectTimeout,
                                              String trustCertsFilePath, String certFile, String keyFile) {
        DefaultAsyncHttpClientConfig.Builder confBuilder = new DefaultAsyncHttpClientConfig.Builder();
        confBuilder.setCookieStore(null);
        confBuilder.setUseProxyProperties(true);
        confBuilder.setFollowRedirect(true);
        confBuilder.setConnectTimeout(
                getParameterDurationToMillis(CONFIG_PARAM_CONNECT_TIMEOUT, connectTimeout,
                        DEFAULT_CONNECT_TIMEOUT));
        confBuilder.setReadTimeout(
                getParameterDurationToMillis(CONFIG_PARAM_READ_TIMEOUT, readTimeout, DEFAULT_READ_TIMEOUT));
        confBuilder.setUserAgent(String.format("Pulsar-Java-v%s", PulsarVersion.getVersion()));
        boolean hasCertFile = StringUtils.isNotBlank(certFile);
        boolean hasKeyFile = StringUtils.isNotBlank(keyFile);
        if (hasCertFile != hasKeyFile) {
            throw new IllegalArgumentException("Invalid TLS client certificate configuration: " + CONFIG_PARAM_CERT_FILE
                    + " and " + CONFIG_PARAM_TLS_KEY_FILE + " must be provided together");
        }
        if (hasCertFile && hasKeyFile) {
            try {
                PulsarSslConfiguration sslConfiguration = PulsarSslConfiguration.builder()
                        .tlsCertificateFilePath(certFile)
                        .tlsKeyFilePath(keyFile)
                        .tlsTrustCertsFilePath(trustCertsFilePath)
                        .allowInsecureConnection(false)
                        .serverMode(false)
                        .isHttps(true)
                        .build();
                sslFactory = new org.apache.pulsar.common.util.DefaultPulsarSslFactory();
                sslFactory.initialize(sslConfiguration);
                sslFactory.createInternalSslContext();
                SslEngineFactory sslEngineFactory = new PulsarHttpAsyncSslEngineFactory(sslFactory, null);
                confBuilder.setSslEngineFactory(sslEngineFactory);
            } catch (Exception e) {
                throw new IllegalArgumentException("Invalid TLS client certificate configuration", e);
            }
        } else if (StringUtils.isNotBlank(trustCertsFilePath)) {
            try {
                confBuilder.setSslContext(SslContextBuilder.forClient()
                        .trustManager(new File(trustCertsFilePath))
                        .build());
            } catch (SSLException e) {
                log.error("Could not set " + CONFIG_PARAM_TRUST_CERTS_FILE_PATH, e);
            }
        }
        return new DefaultAsyncHttpClient(confBuilder.build());
    }

    protected synchronized AsyncHttpClient getHttpClient() {
        if (httpClient == null) {
            httpClient = defaultHttpClient(readTimeout, connectTimeout, trustCertsFilePath, certFile, keyFile);
            scheduleSslContextRefreshIfEnabled(autoCertRefreshSeconds);
        }
        return httpClient;
    }

    private void scheduleSslContextRefreshIfEnabled(long refreshSeconds) {
        if (sslFactory == null || refreshSeconds <= 0 || sslRefreshScheduler != null) {
            return;
        }
        sslRefreshScheduler = Executors.newSingleThreadScheduledExecutor(
                new ExecutorProvider.ExtendedThreadFactory("oauth2-tls-cert-refresher", true));
        sslRefreshScheduler.scheduleWithFixedDelay(this::refreshSslContext,
                refreshSeconds, refreshSeconds, TimeUnit.SECONDS);
        log.info("Scheduled TLS certificate refresh, refreshSeconds {}", refreshSeconds);
    }

    private void refreshSslContext() {
        if (this.sslFactory == null) {
            return;
        }
        try {
            this.sslFactory.update();
            log.debug("Successfully refreshed SSL context");
        } catch (Exception e) {
            log.error("Failed to refresh SSL context", e);
        }
    }

    private int getParameterDurationToMillis(String name, Duration value, Duration defaultValue) {
        return (int) getParameterDuration(name, value, defaultValue).toMillis();
    }

    private long getParameterDurationToSeconds(String name, Duration value, Duration defaultValue) {
        Duration duration = getParameterDuration(name, value, defaultValue);
        // Only an explicit zero should disable the refresh.
        return duration.compareTo(Duration.ZERO) > 0 ? Math.max(1L, duration.getSeconds()) : duration.getSeconds();
    }

    @VisibleForTesting
    long getAutoCertRefreshSeconds() {
        return autoCertRefreshSeconds;
    }

    private Duration getParameterDuration(String name, Duration value, Duration defaultValue) {
        Duration duration;
        if (value == null) {
            log.debug("Configuration is using the default value, name {}, defaultValue {}", name, defaultValue);
            duration = defaultValue;
        } else {
            log.debug("Configuration, name {}, value {}", name, value);
            duration = value;
        }
        return duration;
    }

    public void initialize() throws PulsarClientException {
        try {
            this.metadata = createMetadataResolver().resolve();
        } catch (IOException e) {
            log.error("Unable to retrieve OAuth 2.0 server metadata", e);
            throw new PulsarClientException.AuthenticationException("Unable to retrieve OAuth 2.0 server metadata");
        }
    }

    protected MetadataResolver createMetadataResolver() {
        return DefaultMetadataResolver.fromIssuerUrl(issuerUrl, getHttpClient(), wellKnownMetadataPath);
    }

    static String parseParameterString(Map<String, String> params, String name) {
        String s = params.get(name);
        if (StringUtils.isEmpty(s)) {
            throw new IllegalArgumentException("Required configuration parameter: " + name);
        }
        return s;
    }

    static URL parseParameterUrl(Map<String, String> params, String name) {
        String s = params.get(name);
        if (StringUtils.isEmpty(s)) {
            throw new IllegalArgumentException("Required configuration parameter: " + name);
        }
        try {
            return new URL(s);
        } catch (MalformedURLException e) {
            throw new IllegalArgumentException("Malformed configuration parameter: " + name);
        }
    }

    static Duration parseParameterDuration(Map<String, String> params, String name) {
        String value = params.get(name);
        if (StringUtils.isNotBlank(value)) {
            try {
                return Duration.parse(value);
            } catch (DateTimeParseException e) {
                throw new IllegalArgumentException("Malformed configuration parameter: " + name, e);
            }
        }
        return null;
    }

    @Override
    public void close() throws Exception {
        if (sslRefreshScheduler != null) {
            sslRefreshScheduler.shutdownNow();
        }
        if (httpClient != null) {
            httpClient.close();
        }
        if (sslFactory != null) {
            sslFactory.close();
        }
    }
}
