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
package org.apache.pulsar.broker.namespace;

import static com.google.common.base.Preconditions.checkArgument;
import static java.lang.String.format;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.commons.lang3.StringUtils.isNotBlank;
import static org.apache.pulsar.client.api.PulsarClientException.FailedFeatureCheck.SupportsGetPartitionedMetadataWithoutAutoCreation;
import static org.apache.pulsar.common.naming.NamespaceName.SYSTEM_NAMESPACE;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.BoundType;
import com.google.common.collect.Range;
import com.google.common.hash.HashFunction;
import com.google.common.hash.Hashing;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.metrics.DoubleHistogram;
import io.prometheus.metrics.core.metrics.Counter;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HexFormat;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import lombok.CustomLog;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.ListUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.mutable.MutableBoolean;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.loadbalance.LeaderElectionService;
import org.apache.pulsar.broker.loadbalance.LoadManager;
import org.apache.pulsar.broker.loadbalance.extensions.ExtensibleLoadManagerImpl;
import org.apache.pulsar.broker.loadbalance.extensions.manager.RedirectManagerForLoadManagerMigration;
import org.apache.pulsar.broker.lookup.LookupResult;
import org.apache.pulsar.broker.resources.NamespaceResources;
import org.apache.pulsar.broker.service.BrokerServiceException.MetadataSessionLostException;
import org.apache.pulsar.broker.service.BrokerServiceException.ServiceUnitNotReadyException;
import org.apache.pulsar.broker.service.Topic;
import org.apache.pulsar.broker.service.nonpersistent.NonPersistentTopic;
import org.apache.pulsar.broker.stats.prometheus.metrics.Summary;
import org.apache.pulsar.broker.web.PulsarWebResource;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.ClientBuilder;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.SizeUnit;
import org.apache.pulsar.client.impl.ClientBuilderImpl;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.internal.PropertiesUtils;
import org.apache.pulsar.common.api.proto.CommandGetTopicsOfNamespace.Mode;
import org.apache.pulsar.common.lookup.GetTopicsResult;
import org.apache.pulsar.common.lookup.data.LookupData;
import org.apache.pulsar.common.naming.BundleSplitOption;
import org.apache.pulsar.common.naming.FlowOrQpsEquallyDivideBundleSplitAlgorithm;
import org.apache.pulsar.common.naming.FlowOrQpsEquallyDivideBundleSplitOption;
import org.apache.pulsar.common.naming.NamedEntity;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.naming.NamespaceBundleFactory;
import org.apache.pulsar.common.naming.NamespaceBundleSplitAlgorithm;
import org.apache.pulsar.common.naming.NamespaceBundles;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.ServiceUnitId;
import org.apache.pulsar.common.naming.TopicDomain;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.NamespaceIsolationPolicy;
import org.apache.pulsar.common.policies.data.BrokerAssignment;
import org.apache.pulsar.common.policies.data.ClusterDataImpl;
import org.apache.pulsar.common.policies.data.LocalPolicies;
import org.apache.pulsar.common.policies.data.NamespaceOwnershipStatus;
import org.apache.pulsar.common.policies.data.Policies;
import org.apache.pulsar.common.policies.data.stats.TopicStatsImpl;
import org.apache.pulsar.common.policies.impl.NamespaceIsolationPolicies;
import org.apache.pulsar.common.stats.MetricsUtil;
import org.apache.pulsar.common.topics.TopicList;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.api.MetadataCache;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.opentelemetry.annotations.PulsarDeprecatedMetric;
import org.apache.pulsar.policies.data.loadbalancer.LocalBrokerData;
import org.jspecify.annotations.Nullable;

/**
 * The <code>NamespaceService</code> provides resource ownership lookup as well as resource ownership claiming services
 * for the <code>PulsarService</code>.
 * <p/>
 * The <code>PulsarService</code> relies on this service for resource ownership operations.
 * <p/>
 * The focus of this phase is to bring up the system and be able to iterate and improve the services effectively.
 * <p/>
 *
 * @see org.apache.pulsar.broker.PulsarService
 */
@CustomLog
public class NamespaceService implements AutoCloseable {
    /** A lookup raced with an unload while the old owner was still registered. */
    public static final class BundleUnloadingException extends IllegalStateException {
        private BundleUnloadingException(NamespaceBundle bundle) {
            super("Namespace bundle " + bundle + " is being unloaded");
        }
    }

    private final ServiceConfiguration config;
    private final AtomicReference<LoadManager> loadManager;
    private final PulsarService pulsar;
    // Not final so that tests in this package can install a spy through setOwnershipCache(); volatile keeps
    // the safe-publication guarantee that the final field used to provide, since this is read from the
    // lookup path on many threads.
    private volatile OwnershipCache ownershipCache;
    private final MetadataCache<LocalBrokerData> localBrokerDataCache;
    private final NamespaceBundleFactory bundleFactory;
    private final String host;

    public static final int BUNDLE_SPLIT_RETRY_LIMIT = 7;
    public static final String SLA_NAMESPACE_PROPERTY = "sla-monitor";
    private static final HashFunction BUNDLE_HASH_FUNCTION = Hashing.crc32();
    private static final Range<Long> FULL_BUNDLE_HASH_RANGE =
            Range.closed(NamespaceBundles.FULL_LOWER_BOUND, NamespaceBundles.FULL_UPPER_BOUND);
    private static final int MAX_PARTITION_INDEX_DIGITS = 10;
    private static final Pattern LEGACY_BROKER_ID = Pattern.compile("[^:]+:\\d+");
    private static final String ESCAPED_BROKER_ID_PREFIX = "broker-id=";
    private static final String BROKER_ID_NAMESPACE_PATTERN =
            "(" + LEGACY_BROKER_ID.pattern() + "|" + ESCAPED_BROKER_ID_PREFIX + "((?:[0-9a-f]{2})+))";
    private static final String HEARTBEAT_NAMESPACE_PREFIX = "pulsar/";
    private static final String SLA_NAMESPACE_PREFIX = SLA_NAMESPACE_PROPERTY + "/";
    public static final Pattern HEARTBEAT_NAMESPACE_PATTERN =
            Pattern.compile(HEARTBEAT_NAMESPACE_PREFIX + BROKER_ID_NAMESPACE_PATTERN);
    public static final Pattern SLA_NAMESPACE_PATTERN =
            Pattern.compile(SLA_NAMESPACE_PREFIX + BROKER_ID_NAMESPACE_PATTERN);
    public static final String HEARTBEAT_NAMESPACE_FMT = HEARTBEAT_NAMESPACE_PREFIX + "%s";
    public static final String SLA_NAMESPACE_FMT = SLA_NAMESPACE_PREFIX + "%s";

    private final Map<ClusterDataImpl, PulsarClientImpl> namespaceClients = new ConcurrentHashMap<>();

    private final List<NamespaceBundleOwnershipListener> bundleOwnershipListeners;

    private final List<NamespaceBundleSplitListener> bundleSplitListeners;

    private final RedirectManagerForLoadManagerMigration redirectManagerForLoadManagerMigration;

    public static final String LOOKUP_REQUEST_DURATION_METRIC_NAME = "pulsar.broker.request.topic.lookup.duration";

    private static final AttributeKey<String> PULSAR_LOOKUP_RESPONSE_ATTRIBUTE =
            AttributeKey.stringKey("pulsar.lookup.response");
    public static final Attributes PULSAR_LOOKUP_RESPONSE_BROKER_ATTRIBUTES = Attributes.builder()
            .put(PULSAR_LOOKUP_RESPONSE_ATTRIBUTE, "broker")
            .build();
    public static final Attributes PULSAR_LOOKUP_RESPONSE_REDIRECT_ATTRIBUTES = Attributes.builder()
            .put(PULSAR_LOOKUP_RESPONSE_ATTRIBUTE, "redirect")
            .build();
    public static final Attributes PULSAR_LOOKUP_RESPONSE_FAILURE_ATTRIBUTES = Attributes.builder()
            .put(PULSAR_LOOKUP_RESPONSE_ATTRIBUTE, "failure")
            .build();

    // Nothing exports exemplars, so the counters skip the sampling that 1.x counters do by default.
    @PulsarDeprecatedMetric(newMetricName = LOOKUP_REQUEST_DURATION_METRIC_NAME)
    private static final Counter lookupRedirects = Counter.builder()
            .name("pulsar_broker_lookup_redirects").help("-").withoutExemplars().register();

    @PulsarDeprecatedMetric(newMetricName = LOOKUP_REQUEST_DURATION_METRIC_NAME)
    private static final Counter lookupFailures = Counter.builder()
            .name("pulsar_broker_lookup_failures").help("-").withoutExemplars().register();

    @PulsarDeprecatedMetric(newMetricName = LOOKUP_REQUEST_DURATION_METRIC_NAME)
    private static final Counter lookupAnswers = Counter.builder()
            .name("pulsar_broker_lookup_answers").help("-").withoutExemplars().register();

    @PulsarDeprecatedMetric(newMetricName = LOOKUP_REQUEST_DURATION_METRIC_NAME)
    private static final Summary lookupLatency = Summary.build("pulsar_broker_lookup", "-")
            .quantile(0.50)
            .quantile(0.99)
            .quantile(0.999)
            .quantile(1.0)
            .register();
    private final DoubleHistogram lookupLatencyHistogram;

    private ConcurrentHashMap<String, CompletableFuture<List<String>>> inProgressQueryUserTopics =
            new ConcurrentHashMap<>();

    /**
     * Default constructor.
     */
    public NamespaceService(PulsarService pulsar) {
        this.pulsar = pulsar;
        this.host = pulsar.getAdvertisedAddress();
        this.config = pulsar.getConfiguration();
        this.loadManager = pulsar.getLoadManager();
        this.bundleFactory = new NamespaceBundleFactory(pulsar, BUNDLE_HASH_FUNCTION);
        this.ownershipCache = new OwnershipCache(pulsar, this);
        this.bundleOwnershipListeners = new CopyOnWriteArrayList<>();
        this.bundleSplitListeners = new CopyOnWriteArrayList<>();
        this.localBrokerDataCache = pulsar.getLocalMetadataStore().getMetadataCache(LocalBrokerData.class);
        this.redirectManagerForLoadManagerMigration = new RedirectManagerForLoadManagerMigration(pulsar);

        this.lookupLatencyHistogram = pulsar.getOpenTelemetry().getMeter()
                .histogramBuilder(LOOKUP_REQUEST_DURATION_METRIC_NAME)
                .setDescription("The duration of topic lookup requests (either binary or HTTP)")
                .setUnit("s")
                .build();
    }

    public void initialize() {
        if (!getOwnershipCache().refreshSelfOwnerInfo()) {
            throw new RuntimeException("Failed to refresh self owner info.");
        }
    }

    public CompletableFuture<Optional<LookupResult>> getBrokerServiceUrlAsync(TopicName topic, LookupOptions options) {
        long startTime = System.nanoTime();

        CompletableFuture<Optional<LookupResult>> future = getBundleAsync(topic)
                .thenCompose(bundle -> {
                    // Do redirection if the cluster is in rollback or deploying.
                    return redirectIfLoadBalancerOnBrokerIsNotExpected(bundle, options).thenCompose(
                            optResult -> {
                        if (optResult.isPresent()) {
                            log.info()
                                    .attr("brokerId", pulsar.getBrokerId())
                                    .attr("redirect", optResult.get())
                                    .attr("topic", topic)
                                    .log("Redirect lookup request");
                            return CompletableFuture.completedFuture(optResult);
                        }
                        if (ExtensibleLoadManagerImpl.isLoadManagerExtensionEnabled(pulsar)) {
                            return loadManager.get().findBrokerServiceUrl(Optional.of(topic), bundle, options);
                        } else {
                            // TODO: Add unit tests cover it.
                            return findBrokerServiceUrl(bundle, options);
                        }
                    });
                });

        future.whenComplete((lookupResult, throwable) -> {
            var latencyNs = System.nanoTime() - startTime;
            lookupLatency.observe(latencyNs, TimeUnit.NANOSECONDS);
            Attributes attributes;
            if (throwable == null) {
                if (lookupResult.isPresent()) {
                    if (lookupResult.get().isRedirect()) {
                        lookupRedirects.inc();
                        attributes = PULSAR_LOOKUP_RESPONSE_REDIRECT_ATTRIBUTES;
                    } else {
                        lookupAnswers.inc();
                        attributes = PULSAR_LOOKUP_RESPONSE_BROKER_ATTRIBUTES;
                    }
                } else {
                    // No lookup result, default to reporting as failure.
                    attributes = PULSAR_LOOKUP_RESPONSE_FAILURE_ATTRIBUTES;
                }
            } else {
                lookupFailures.inc();
                attributes = PULSAR_LOOKUP_RESPONSE_FAILURE_ATTRIBUTES;
            }
            lookupLatencyHistogram.record(MetricsUtil.convertToSeconds(latencyNs, TimeUnit.NANOSECONDS), attributes);
        });

        return future;
    }

    private CompletableFuture<Optional<LookupResult>> redirectIfLoadBalancerOnBrokerIsNotExpected(
            ServiceUnitId bundle, LookupOptions options) {
        if (isSLAOrHeartbeatNamespace(bundle.getNamespaceObject().toString())) {
            return CompletableFuture.completedFuture(Optional.empty());
        }
        return redirectManagerForLoadManagerMigration.redirectIfLoadBalancerOnBrokerIsNotExpected(options);
    }

    public CompletableFuture<NamespaceBundle> getBundleAsync(TopicName topic) {
        return bundleFactory.getBundlesAsync(topic.getNamespaceObject())
                .thenApply(bundles -> bundles.findBundle(topic));
    }

    public Optional<NamespaceBundle> getBundleIfPresent(TopicName topicName) {
        Optional<NamespaceBundles> bundles = bundleFactory.getBundlesIfPresent(topicName.getNamespaceObject());
        return bundles.map(b -> b.findBundle(topicName));
    }

    /**
     * Stops serving the bundle of a topic whose ledger another broker fenced after this broker lost its metadata
     * session, which shows that the other broker took the bundle over. See
     * {@link OwnershipCache#handleOwnershipTakenOver(TopicName)}. The extensible load manager tracks the ownerships
     * in its own service unit state channel, which this doesn't apply to.
     */
    public void handleOwnershipTakenOver(TopicName topicName) {
        if (ExtensibleLoadManagerImpl.isLoadManagerExtensionEnabled(pulsar)) {
            return;
        }
        ownershipCache.handleOwnershipTakenOver(topicName).exceptionally(e -> {
            log.warn().attr("topic", topicName).exception(e)
                    .log("Failed to stop serving the bundle that another broker took over");
            return null;
        });
    }

    /** A loaded fenced topic must verify its legacy namespace lock before it can be loaded again. */
    public void requireFreshOwnershipBeforeReadmission(TopicName topicName) {
        if (!ExtensibleLoadManagerImpl.isLoadManagerExtensionEnabled(pulsar)) {
            ownershipCache.requireFreshOwnershipBeforeReadmission(topicName);
        }
    }

    public Supplier<CompletableFuture<Boolean>> newTopicOwnershipChecker(TopicName topicName) {
        if (ExtensibleLoadManagerImpl.isLoadManagerExtensionEnabled(pulsar)) {
            return () -> checkTopicOwnership(topicName);
        }
        return ownershipCache.newTopicOwnershipChecker(topicName);
    }

    public NamespaceBundle getBundle(TopicName topicName) {
        return bundleFactory.getBundles(topicName.getNamespaceObject()).findBundle(topicName);
    }

    public int getBundleCount(NamespaceName namespace) throws Exception {
        return bundleFactory.getBundles(namespace).size();
    }

    private NamespaceBundle getFullBundle(NamespaceName fqnn) throws Exception {
        return bundleFactory.getFullBundle(fqnn);
    }

    private CompletableFuture<NamespaceBundle> getFullBundleAsync(NamespaceName fqnn) {
        return bundleFactory.getFullBundleAsync(fqnn);
    }

    /**
     * Return the URL of the broker who's owning a particular service unit in asynchronous way.
     * <p>
     * If the service unit is not owned, return a CompletableFuture with empty optional.
     */
    public CompletableFuture<Optional<LookupResult>> getLookupResultForWebRequestAsync(ServiceUnitId suName,
                                                                                       LookupOptions options) {
        if (suName instanceof TopicName name) {
            log.debug()
                    .attr("topic", name)
                    .attr("options", options)
                    .log("Getting web service URL of topic: - options");
            return getBundleAsync(name)
                    .thenCompose(namespaceBundle ->
                            internalGetLookupResultForWebRequestAsync(name, namespaceBundle, options));
        }

        if (suName instanceof NamespaceName namespaceName) {
            return getFullBundleAsync(namespaceName)
                    .thenCompose(namespaceBundle ->
                            internalGetLookupResultForWebRequestAsync(null, namespaceBundle, options));
        }

        if (suName instanceof NamespaceBundle namespaceBundle) {
            return internalGetLookupResultForWebRequestAsync(null, namespaceBundle, options);
        }

        throw new IllegalArgumentException("Unrecognized class of NamespaceBundle: " + suName.getClass().getName());
    }

    /**
     * Return the LookupResult of the broker that owns a particular service unit.
     *
     * <p>The returned LookupResult will not necessarily point to the broker that currently owns the service unit.
     * When the cluster contains multiple brokers with different load manager implementations (e.g. during a
     * load-manager migration), the LookupResult may point to a broker running the expected load manager, so the
     * caller redirects the request to a broker that can handle it.
     *
     * <p>If the service unit is not owned, return an empty optional.
     */
    public Optional<LookupResult> getLookupResultForWebRequest(ServiceUnitId suName, LookupOptions options)
            throws Exception {
        return getLookupResultForWebRequestAsync(suName, options)
                .get(pulsar.getConfiguration().getMetadataStoreOperationTimeoutSeconds(), SECONDS);
    }

    private CompletableFuture<Optional<LookupResult>> internalGetLookupResultForWebRequestAsync(
            @Nullable ServiceUnitId topic, NamespaceBundle bundle, LookupOptions options) {
        return redirectIfLoadBalancerOnBrokerIsNotExpected(bundle, options).thenCompose(optResult -> {
            if (optResult.isPresent()) {
                log.info()
                        .attr("brokerId", pulsar.getBrokerId())
                        .attr("redirect", optResult.get())
                        .attr("topic", topic)
                        .log("Redirect lookup request");
                return CompletableFuture.completedFuture(optResult);
            }
            CompletableFuture<Optional<LookupResult>> future =
                    ExtensibleLoadManagerImpl.isLoadManagerExtensionEnabled(pulsar)
                    ? loadManager.get().findBrokerServiceUrl(Optional.ofNullable(topic), bundle, options) :
                    findBrokerServiceUrl(bundle, options);
            return future;
        });
    }

    /**
     * Register all the bootstrap name spaces including the heartbeat namespace.
     *
     * @throws PulsarServerException if an unexpected error occurs
     */
    public void registerBootstrapNamespaces() throws PulsarServerException {
        String brokerId = pulsar.getBrokerId();
        // ensure that we own the heartbeat namespace
        if (registerNamespace(getHeartbeatNamespace(brokerId, config), true)) {
            log.info()
                    .attr("namespace", getHeartbeatNamespace(brokerId, config))
                    .log("added heartbeat namespace name in local cache");
        }

        // we may not need strict ownership checking for bootstrap names for now
        for (String namespace : config.getBootstrapNamespaces()) {
            if (registerNamespace(NamespaceName.get(namespace), false)) {
                log.info().attr("namespace", namespace).log("added bootstrap namespace name in local cache");
            }
        }
    }

    /**
     * Tries to register a namespace to this instance.
     *
     * @param nsname namespace name
     * @param ensureOwned sets the behavior when the namespace is already owned by another broker.
     *                    If this flag is set to true, then the method will throw an exception.
     *                    If this flag is set to false, then the method will return false.
     * @return true if the namespace was successfully registered, false otherwise
     * @throws PulsarServerException if an error occurs when registering the namespace
     */
    @SuppressWarnings("deprecation")
    public boolean registerNamespace(NamespaceName nsname, boolean ensureOwned) throws PulsarServerException {
        try {
            // all pre-registered namespace is assumed to have bundles disabled
            NamespaceBundle nsFullBundle = bundleFactory.getFullBundle(nsname);
            // v2 namespace will always use full bundle object
            final NamespaceEphemeralData otherData;
            if (ExtensibleLoadManagerImpl.isLoadManagerExtensionEnabled(pulsar)) {
                ExtensibleLoadManagerImpl loadManager = ExtensibleLoadManagerImpl.get(this.loadManager.get());
                otherData = loadManager.tryAcquiringOwnership(nsFullBundle).get();
            } else {
                otherData = ownershipCache.tryAcquiringOwnership(nsFullBundle).get();
            }

            if (StringUtils.equals(pulsar.getBrokerServiceUrl(), otherData.getNativeUrl())
                || StringUtils.equals(pulsar.getBrokerServiceUrlTls(), otherData.getNativeUrlTls())) {
                if (nsFullBundle != null) {
                    // preload heartbeat namespace
                    pulsar.loadNamespaceTopics(nsFullBundle);
                }
                return true;
            }

            String msg = String.format("namespace already owned by other broker : ns=%s expected=%s actual=%s",
                    nsname,
                    StringUtils.defaultString(pulsar.getBrokerServiceUrl(), pulsar.getBrokerServiceUrlTls()),
                    StringUtils.defaultString(otherData.getNativeUrl(), otherData.getNativeUrlTls()));

            // ignore if not be owned for now
            if (!ensureOwned) {
                log.info(msg);
                return false;
            }

            // should not happen
            throw new IllegalStateException(msg);
        } catch (Exception e) {
            log.error().exception(e).log("Failed to register namespace bundle ownership");
            throw new PulsarServerException(e);
        }
    }

    // The two maps keep authoritative and non-authoritative lookups separate. The key contains every
    // remaining option that affects the lookup result or its side effects.
    private final Map<LookupRequestKey, CompletableFuture<Optional<LookupResult>>>
            findingBundlesAuthoritative = new ConcurrentHashMap<>();
    private final Map<LookupRequestKey, CompletableFuture<Optional<LookupResult>>>
            findingBundlesNotAuthoritative = new ConcurrentHashMap<>();

    /**
     * Key for coalescing lookup requests handled by this lookup path.
     *
     * <p>Lookup properties are intentionally excluded because this lookup path does not consume them.
     */
    private record LookupRequestKey(NamespaceBundle bundle, boolean readOnly, boolean loadTopicsInBundle,
                                    String advertisedListenerName, String webServiceAdvertisedListenerName) {
        private static LookupRequestKey from(NamespaceBundle bundle, LookupOptions options) {
            return new LookupRequestKey(bundle, options.isReadOnly(), options.isLoadTopicsInBundle(),
                    options.hasAdvertisedListenerName() ? options.getAdvertisedListenerName() : null,
                    options.hasWebServiceAdvertisedListenerName()
                            ? options.getWebServiceAdvertisedListenerName() : null);
        }
    }

    /**
     * Main internal method to lookup and setup ownership of service unit to a broker.
     *
     * @param bundle the namespace bundle
     * @param options the lookup options
     * @return the lookup result
     */
    private CompletableFuture<Optional<LookupResult>> findBrokerServiceUrl(
            NamespaceBundle bundle, LookupOptions options) {
        log.debug()
                .attr("bundle", bundle)
                .attr("options", options)
                .log("findBrokerServiceUrl");
        Map<LookupRequestKey, CompletableFuture<Optional<LookupResult>>> targetMap;
        if (options.isAuthoritative()) {
            targetMap = findingBundlesAuthoritative;
        } else {
            targetMap = findingBundlesNotAuthoritative;
        }
        LookupRequestKey lookupRequestKey = LookupRequestKey.from(bundle, options);

        AtomicBoolean started = new AtomicBoolean();
        CompletableFuture<Optional<LookupResult>> lookup = targetMap.computeIfAbsent(lookupRequestKey, (k) -> {
            started.set(true);
            CompletableFuture<Optional<LookupResult>> future = new CompletableFuture<>();

            // First check if we or someone else already owns the bundle
            getOwnershipCache().getOwnerAsync(bundle).thenAccept(nsData -> {
                if (nsData.isEmpty()) {
                    // No one owns this bundle

                    if (options.isReadOnly()) {
                        // Do not attempt to acquire ownership
                        future.complete(Optional.empty());
                    } else {
                        // Now, no one owns the namespace yet. Hence, we will try to dynamically assign it
                        pulsar.getExecutor().execute(() -> searchForCandidateBroker(bundle, future, options));
                    }
                } else if (nsData.get().isDisabled()) {
                    future.completeExceptionally(new BundleUnloadingException(bundle));
                } else {
                    log.debug().attr("bundle", bundle).attr("owner", nsData)
                            .log("Namespace bundle already owned");
                    resolveBrokerServiceLookupResult(options, nsData.get(), future);
                }
            }).exceptionally(exception -> {
                if (FutureUtil.unwrapCompletionException(exception) instanceof MetadataSessionLostException) {
                    // the client retries the lookup
                    log.debug().attr("bundle", bundle).exceptionMessage(exception)
                            .log("Failed to check owner for bundle");
                } else {
                    log.warn()
                            .attr("bundle", bundle)
                            .exception(exception)
                            .log("Failed to check owner for bundle");
                }
                future.completeExceptionally(exception);
                return null;
            });

            future.whenComplete((r, t) -> pulsar.getExecutor().execute(
                () -> targetMap.remove(lookupRequestKey, future)
            ));

            return future;
        });
        if (!started.get() && !lookup.isDone() && pulsar.isMetadataSessionLost()) {
            // Another lookup of the bundle is still in progress while the session is lost: it may be waiting for the
            // metadata store, such as for acquiring the bundle, which this can't tell from a lookup that is only
            // choosing a broker to redirect to. Fail rather than risk waiting behind it: the client looks the topic
            // up again, possibly at another broker.
            return FutureUtil.failedFuture(new MetadataSessionLostException("Namespace bundle " + bundle
                    + " is being looked up while this broker's metadata session is lost"));
        }
        return lookup;
    }

    /**
     * Check if this is Heartbeat or SLAMonitor namespace and return the broker id.
     *
     * @param serviceUnit the service unit
     * @param isBrokerActive the function to check if the broker is active
     * @return the broker id
     */
    public CompletableFuture<String> getHeartbeatOrSLAMonitorBrokerId(
            ServiceUnitId serviceUnit, Function<String, CompletableFuture<Boolean>> isBrokerActive) {
        String candidateBroker = NamespaceService.checkHeartbeatNamespace(serviceUnit);
        if (candidateBroker != null) {
            return CompletableFuture.completedFuture(candidateBroker);
        }
        candidateBroker = NamespaceService.getSLAMonitorBrokerName(serviceUnit);
        if (candidateBroker != null) {
            // Check if the broker is available
            final String finalCandidateBroker = candidateBroker;
            return isBrokerActive.apply(candidateBroker).thenApply(isActive -> {
                if (isActive) {
                    return finalCandidateBroker;
                } else {
                    return null;
                }
            });
        }
        return CompletableFuture.completedFuture(null);
    }

    // package-private for tests
    static void resolveBrokerServiceLookupResult(LookupOptions options, NamespaceEphemeralData nsData,
                                                 CompletableFuture<Optional<LookupResult>> future) {
        LookupResult result = LookupResult.create(nsData, options);

        // fail the lookup if advertised listener name is provided and does not match
        if (options.hasAdvertisedListenerName()
                && !Objects.equals(result.getBrokerServiceListenerName(), options.getAdvertisedListenerName())) {
            future.completeExceptionally(
                    new PulsarServerException("The broker '" + result.getLookupData().getBrokerId() + "' does not "
                            + "have '" + options.getAdvertisedListenerName() + "' listener configured."));
            return;
        }

        // Tolerate a missing web service listener on the target broker — during a rolling cluster
        // upgrade, older brokers may not have published the listener yet. Fall back to the default
        // web service URL (the broker's primary HTTP/HTTPS) in that case; toRedirectUri picks it up
        // because httpUrl/httpUrlTls were left at the broker's defaults by LookupResult.create.
        if (options.hasWebServiceAdvertisedListenerName()
                && !Objects.equals(result.getWebServiceListenerName(), options.getWebServiceAdvertisedListenerName())) {
            log.warn()
                    .attr("brokerId", result.getLookupData().getBrokerId())
                    .attr("webServiceListenerName", options.getWebServiceAdvertisedListenerName())
                    .log("Target broker has no matching web service listener; redirecting to its default URL.");
        }

        future.complete(Optional.of(result));
    }

    private void searchForCandidateBroker(NamespaceBundle bundle,
                                          CompletableFuture<Optional<LookupResult>> lookupFuture,
                                          LookupOptions options) {
        LeaderElectionService les = pulsar.getLeaderElectionService();
        if (les == null) {
            log.warn()
                    .attr("namespaceBundle", bundle)
                    .log("The leader election has not yet been completed! NamespaceBundle");
            lookupFuture.completeExceptionally(
                    new IllegalStateException("The leader election has not yet been completed!"));
            return;
        }

        selectCandidateBroker(bundle, options, les)
                .thenAcceptAsync(selection -> {
                    if (selection.isEmpty()) {
                        log.warn()
                                .attr("namespaceBundle", bundle)
                                .log("Load manager didn't return any available broker. Returning empty result to"
                                        + " lookup. NamespaceBundle");
                        lookupFuture.complete(Optional.empty());
                        return;
                    }
                    acquireOwnershipOrRedirect(bundle, options, selection.get(), lookupFuture);
                }, pulsar.getExecutor())
                .exceptionally(e -> {
                    log.warn()
                            .attr("acquire", bundle)
                            .exception(e)
                            .log("Error when searching for candidate broker to acquire");
                    lookupFuture.completeExceptionally(FutureUtil.unwrapCompletionException(e));
                    return null;
                });
    }

    /** The broker selected for a bundle assignment, and whether the redirect to it is authoritative. */
    private record CandidateBrokerSelection(String candidateBroker, boolean authoritativeRedirect) { }

    private CompletableFuture<Optional<CandidateBrokerSelection>> selectCandidateBroker(
            NamespaceBundle bundle, LookupOptions options, LeaderElectionService les) {
        boolean authoritativeRedirect = les.isLeader();

        // check if this is Heartbeat or SLAMonitor namespace
        return getHeartbeatOrSLAMonitorBrokerId(bundle, cb ->
                CompletableFuture.completedFuture(isBrokerActive(cb)))
                .thenComposeAsync(heartbeatOrSlaBroker -> {
                    if (heartbeatOrSlaBroker != null) {
                        return completedSelection(heartbeatOrSlaBroker, authoritativeRedirect);
                    }
                    if (options.isAuthoritative()) {
                        // leader broker already assigned the current broker as owner
                        return completedSelection(pulsar.getBrokerId(), authoritativeRedirect);
                    }
                    LoadManager loadManager = this.loadManager.get();
                    if (!loadManager.isCentralized() || les.isLeader()) {
                        return selectLeastLoadedBroker(bundle);
                    }
                    // The load manager decision belongs to the leader: read the leader
                    // authoritatively (waits for an in-progress election to settle) instead of
                    // acting on a possibly-empty snapshot during a leadership handoff.
                    return les.readCurrentLeader().thenComposeAsync(currentLeader -> {
                        boolean leaderBrokerActive = currentLeader.isPresent()
                                && isBrokerActive(currentLeader.get().getBrokerId());
                        if (leaderBrokerActive) {
                            // forward to leader broker to make assignment
                            return completedSelection(currentLeader.get().getBrokerId(), authoritativeRedirect);
                        }
                        // If leader is not active, fallback to pick the least loaded from current broker loadmanager
                        if (currentLeader.isEmpty()) {
                            log.warn()
                                    .attr("namespaceBundle", bundle)
                                    .log("Leader broker info unavailable."
                                            + " Using decentralized load"
                                            + " manager decisions");
                        } else {
                            log.warn()
                                    .attr("broker", currentLeader.get())
                                    .attr("namespaceBundle", bundle)
                                    .log("The current leader broker isn't active. Handling load manager"
                                            + " decisions in a decentralized way. NamespaceBundle");
                        }
                        return selectLeastLoadedBroker(bundle);
                    }, pulsar.getExecutor());
                }, pulsar.getExecutor());
    }

    private static CompletableFuture<Optional<CandidateBrokerSelection>> completedSelection(
            String candidateBroker, boolean authoritativeRedirect) {
        return CompletableFuture.completedFuture(
                Optional.of(new CandidateBrokerSelection(candidateBroker, authoritativeRedirect)));
    }

    // The decentralized decision is authoritative: this broker picked the owner itself.
    private CompletableFuture<Optional<CandidateBrokerSelection>> selectLeastLoadedBroker(NamespaceBundle bundle) {
        return getLeastLoadedFromLoadManager(bundle).thenApply(availableBroker ->
                availableBroker.map(broker -> new CandidateBrokerSelection(broker, true)));
    }

    private void acquireOwnershipOrRedirect(NamespaceBundle bundle, LookupOptions options,
                                            CandidateBrokerSelection selection,
                                            CompletableFuture<Optional<LookupResult>> lookupFuture) {
        final String candidateBroker = selection.candidateBroker();
        final boolean authoritativeRedirect = selection.authoritativeRedirect();
        try {
            Objects.requireNonNull(candidateBroker);

            if (candidateBroker.equals(pulsar.getBrokerId())) {
                // Load manager decided that the local broker should try to become the owner
                ownershipCache.tryAcquiringOwnership(bundle).thenAccept(ownerInfo -> {
                    if (ownerInfo.isDisabled()) {
                            log.debug().attr("bundle", bundle).log("Namespace bundle is currently being unloaded");
                                                lookupFuture.completeExceptionally(new IllegalStateException(
                                String.format("Namespace bundle %s is currently being unloaded", bundle)));
                    } else {
                        // Found owner for the namespace bundle

                        if (options.isLoadTopicsInBundle()) {
                            // Schedule the task to preload topics
                            pulsar.loadNamespaceTopics(bundle);
                        }

                        resolveBrokerServiceLookupResult(options, ownerInfo, lookupFuture);
                    }
                }).exceptionally(exception -> {
                    if (FutureUtil.unwrapCompletionException(exception) instanceof MetadataSessionLostException) {
                        // the client retries the lookup
                        log.debug()
                                .attr("bundle", bundle)
                                .exceptionMessage(exception)
                                .log("Failed to acquire ownership for namespace bundle");
                    } else {
                        log.warn()
                                .attr("bundle", bundle)
                                .exceptionMessage(exception)
                                .log("Failed to acquire ownership for namespace bundle");
                    }
                    lookupFuture.completeExceptionally(new PulsarServerException(
                            "Failed to acquire ownership for namespace bundle " + bundle, exception));
                    return null;
                });

            } else {
                // Load managed decider some other broker should try to acquire ownership
                log.debug()
                        .attr("broker", candidateBroker)
                        .attr("bundle", bundle)
                        .log("Redirecting to broker to acquire ownership of bundle");
                // Now setting the redirect url
                createLookupResult(candidateBroker, authoritativeRedirect, options)
                        .thenAccept(lookupResult -> lookupFuture.complete(Optional.of(lookupResult)))
                        .exceptionally(ex -> {
                            lookupFuture.completeExceptionally(ex);
                            return null;
                        });
            }
        } catch (Exception e) {
            log.warn()
                    .attr("bundle", bundle)
                    .exception(e)
                    .log("Error in trying to acquire namespace bundle ownership");
            lookupFuture.completeExceptionally(e);
        }
    }

    public CompletableFuture<LookupResult> createLookupResult(String candidateBroker, boolean authoritativeRedirect,
                                                                 LookupOptions options) {

        CompletableFuture<LookupResult> lookupFuture = new CompletableFuture<>();
        try {
            checkArgument(StringUtils.isNotBlank(candidateBroker), "Lookup broker can't be null %s", candidateBroker);
            String path = LoadManager.LOADBALANCE_BROKERS_ROOT + "/" + candidateBroker;

            localBrokerDataCache.get(path).thenAccept(reportData -> {
                if (reportData.isPresent()) {
                    LookupResult lookupResult =
                            LookupResult.create(reportData.get(), options, authoritativeRedirect);
                    lookupFuture.complete(lookupResult);
                } else {
                    lookupFuture.completeExceptionally(new MetadataStoreException.NotFoundException(path));
                }
            }).exceptionally(ex -> {
                lookupFuture.completeExceptionally(ex);
                return null;
            });
        } catch (Exception e) {
            lookupFuture.completeExceptionally(e);
        }
        return lookupFuture;
    }

    public boolean isBrokerActive(String candidateBroker) {
        Set<String> availableBrokers = getAvailableBrokers();
        if (availableBrokers.contains(candidateBroker)) {
            log.debug().attr("broker", candidateBroker).log("Broker is available");
            return true;
        } else {
            log.warn()
                    .attr("broker", candidateBroker)
                    .attr("availableBrokers", String.join(",", availableBrokers))
                    .log("Broker couldn't be found in available brokers");
            return false;
        }
    }

    private Set<String> getAvailableBrokers() {
        try {
            return loadManager.get().getAvailableBrokers();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * Helper function to encapsulate the logic to invoke between old and new load manager.
     *
     * @param serviceUnit the service unit
     * @return the least loaded brokerId
     */
    private CompletableFuture<Optional<String>> getLeastLoadedFromLoadManager(ServiceUnitId serviceUnit) {
        return loadManager.get().getLeastLoadedAsync(serviceUnit).thenApply(leastLoadedBroker -> {
            if (leastLoadedBroker.isEmpty()) {
                log.warn().attr("serviceUnit", serviceUnit).log("No broker is available");
                return Optional.empty();
            }

            String leastLoadedBrokerId = leastLoadedBroker.get().getResourceId();
            log.debug()
                    .attr("brokerId", pulsar.getBrokerId())
                    .attr("leastLoadedBrokerId", leastLoadedBrokerId)
                    .log("redirecting to the least loaded broker");
            return Optional.of(leastLoadedBrokerId);
        });
    }

    public CompletableFuture<Void> unloadNamespaceBundle(NamespaceBundle bundle) {
        return unloadNamespaceBundle(bundle, Optional.empty());
    }

    public CompletableFuture<Void> unloadNamespaceBundle(NamespaceBundle bundle, Optional<String> destinationBroker) {

        // unload namespace bundle
        return unloadNamespaceBundle(bundle, destinationBroker,
                config.getNamespaceBundleUnloadingTimeoutMs(), TimeUnit.MILLISECONDS);
    }

    public CompletableFuture<Void> unloadNamespaceBundle(NamespaceBundle bundle,
                                                         Optional<String> destinationBroker,
                                                         long timeout,
                                                         TimeUnit timeoutUnit) {
        return unloadNamespaceBundle(bundle, destinationBroker, timeout, timeoutUnit, true);
    }

    public CompletableFuture<Void> unloadNamespaceBundle(NamespaceBundle bundle,
                                                         long timeout,
                                                         TimeUnit timeoutUnit) {
        return unloadNamespaceBundle(bundle, Optional.empty(), timeout, timeoutUnit, true);
    }

    public CompletableFuture<Void> unloadNamespaceBundle(NamespaceBundle bundle,
                                                         long timeout,
                                                         TimeUnit timeoutUnit,
                                                         boolean closeWithoutWaitingClientDisconnect) {
        return unloadNamespaceBundle(bundle, Optional.empty(), timeout,
                timeoutUnit, closeWithoutWaitingClientDisconnect);
    }

    public CompletableFuture<Void> unloadNamespaceBundle(NamespaceBundle bundle,
                                                         Optional<String> destinationBroker,
                                                         long timeout,
                                                         TimeUnit timeoutUnit,
                                                         boolean closeWithoutWaitingClientDisconnect) {
        if (ExtensibleLoadManagerImpl.isLoadManagerExtensionEnabled(pulsar)) {
            return ExtensibleLoadManagerImpl.get(loadManager.get())
                    .unloadNamespaceBundleAsync(bundle, destinationBroker, false, timeout, timeoutUnit);
        }
        // unload namespace bundle
        OwnedBundle ob = ownershipCache.getOwnedBundle(bundle);
        if (ob == null) {
            return FutureUtil.failedFuture(new IllegalStateException("Bundle " + bundle + " is not currently owned"));
        } else {
            return ob.handleUnloadRequest(pulsar, timeout, timeoutUnit, closeWithoutWaitingClientDisconnect);
        }
    }

    public CompletableFuture<Boolean> isNamespaceBundleOwned(NamespaceBundle bundle) {
        if (ExtensibleLoadManagerImpl.isLoadManagerExtensionEnabled(pulsar)) {
            ExtensibleLoadManagerImpl extensibleLoadManager = ExtensibleLoadManagerImpl.get(loadManager.get());
            return extensibleLoadManager.getOwnershipAsync(Optional.empty(), bundle)
                    .thenApply(Optional::isPresent);
        }
        return pulsar.getLocalMetadataStore().exists(ServiceUnitUtils.path(bundle));
    }

    @SuppressWarnings("deprecation")
    public CompletableFuture<Map<String, NamespaceOwnershipStatus>> getOwnedNameSpacesStatusAsync() {
       return pulsar.getPulsarResources().getNamespaceResources().getIsolationPolicies()
               .getIsolationDataPoliciesAsync(pulsar.getConfiguration().getClusterName())
               .thenApply(nsIsolationPoliciesOpt -> nsIsolationPoliciesOpt.orElseGet(NamespaceIsolationPolicies::new))
               .thenCompose(namespaceIsolationPolicies -> {
                   if (ExtensibleLoadManagerImpl.isLoadManagerExtensionEnabled(pulsar)) {
                       ExtensibleLoadManagerImpl extensibleLoadManager =
                               ExtensibleLoadManagerImpl.get(loadManager.get());
                       return extensibleLoadManager.getOwnedServiceUnitsAsync()
                               .thenApply(OwnedServiceUnits -> OwnedServiceUnits.stream()
                                       .collect(Collectors.toMap(NamespaceBundle::toString,
                                               bundle -> getNamespaceOwnershipStatus(true,
                                                       namespaceIsolationPolicies.getPolicyByNamespace(
                                                               bundle.getNamespaceObject())))));
                   }
                    Collection<CompletableFuture<OwnedBundle>> futures =
                            ownershipCache.getOwnedBundlesAsync().values();
                    return FutureUtil.waitForAll(futures)
                            .thenApply(__ -> futures.stream()
                                    .map(CompletableFuture::join)
                                    .collect(Collectors.toMap(bundle -> bundle.getNamespaceBundle().toString(),
                                            bundle -> getNamespaceOwnershipStatus(bundle.isActive(),
                                                    namespaceIsolationPolicies.getPolicyByNamespace(
                                                            bundle.getNamespaceBundle().getNamespaceObject()))
                                    ))
                            );
                });
    }

    private NamespaceOwnershipStatus getNamespaceOwnershipStatus(boolean isActive,
            NamespaceIsolationPolicy nsIsolationPolicy) {
        NamespaceOwnershipStatus nsOwnedStatus = new NamespaceOwnershipStatus(BrokerAssignment.shared, false,
                isActive);
        if (nsIsolationPolicy == null) {
            // no matching policy found, this namespace must be an uncontrolled one and using shared broker
            return nsOwnedStatus;
        }
        // found corresponding policy, set the status to controlled
        nsOwnedStatus.is_controlled = true;
        if (nsIsolationPolicy.isPrimaryBroker(pulsar.getAdvertisedAddress())
                || nsIsolationPolicy.isPrimaryBrokerId(pulsar.getBrokerId())) {
            nsOwnedStatus.broker_assignment = BrokerAssignment.primary;
        } else if (nsIsolationPolicy.isSecondaryBroker(pulsar.getAdvertisedAddress())
                || nsIsolationPolicy.isSecondaryBrokerId(pulsar.getBrokerId())) {
            nsOwnedStatus.broker_assignment = BrokerAssignment.secondary;
        }

        return nsOwnedStatus;
    }

    public boolean isNamespaceBundleDisabled(NamespaceBundle bundle) throws Exception {
        try {
            // Does ZooKeeper say that the namespace is disabled?
            CompletableFuture<Optional<NamespaceEphemeralData>> nsDataFuture = ownershipCache.getOwnerAsync(bundle);
            if (nsDataFuture != null) {
                Optional<NamespaceEphemeralData> nsData = nsDataFuture.getNow(null);
                if (nsData != null && nsData.isPresent()) {
                    return nsData.get().isDisabled();
                } else {
                    return false;
                }
            } else {
                // if namespace is not owned, it is not considered disabled
                return false;
            }
        } catch (Exception e) {
            log.warn()
                    .attr("unit", bundle)

                    .exception(e)
                    .log("Exception in getting ownership info for service unit");
        }

        return false;
    }

    /**
     * 1. split the given bundle into two bundles 2. assign ownership of both the bundles to current broker 3. update
     * policies with newly created bundles into LocalZK 4. disable original bundle and refresh the cache.
     * <p>
     * It will call splitAndOwnBundleOnceAndRetry to do the real retry work, which will retry "retryTimes".
     *
     * @param bundle the bundle to split
     * @param unload whether to unload the new split bundles
     * @param splitAlgorithm the algorithm to split the bundle
     * @param boundaries the boundaries to split the bundle
     * @return a future that will complete when the bundle is split and owned
     */
    public CompletableFuture<Void> splitAndOwnBundle(NamespaceBundle bundle, boolean unload,
                                                     NamespaceBundleSplitAlgorithm splitAlgorithm,
                                                     List<Long> boundaries) {
        if (ExtensibleLoadManagerImpl.isLoadManagerExtensionEnabled(pulsar)) {
            return ExtensibleLoadManagerImpl.get(loadManager.get())
                    .splitNamespaceBundleAsync(bundle, splitAlgorithm, boundaries);
        }
        final CompletableFuture<Void> unloadFuture = new CompletableFuture<>();
        final AtomicInteger counter = new AtomicInteger(BUNDLE_SPLIT_RETRY_LIMIT);
        splitAndOwnBundleOnceAndRetry(bundle, unload, counter, unloadFuture, splitAlgorithm, boundaries);

        return unloadFuture;
    }

    void splitAndOwnBundleOnceAndRetry(NamespaceBundle bundle,
                                       boolean unload,
                                       AtomicInteger counter,
                                       CompletableFuture<Void> completionFuture,
                                       NamespaceBundleSplitAlgorithm splitAlgorithm,
                                       List<Long> boundaries) {
        BundleSplitOption bundleSplitOption = getBundleSplitOption(bundle, boundaries, config, splitAlgorithm);

        splitAlgorithm.getSplitBoundary(bundleSplitOption).whenComplete((splitBoundaries, ex) -> {
            CompletableFuture<List<NamespaceBundle>> updateFuture = new CompletableFuture<>();
            if (ex == null) {
                if (splitBoundaries == null || splitBoundaries.size() == 0) {
                    log.info()
                            .attr("namespaceObject", bundle.getNamespaceObject().toString())
                            .attr("boundaries", boundaries)
                            .attr("bundle", bundle.getBundleRange())
                            .log("No valid boundary found to split bundle");
                    completionFuture.complete(null);
                    return;
                }
                try {
                    bundleFactory.splitBundles(bundle, splitBoundaries.size() + 1, splitBoundaries)
                            .thenAccept(splitBundles -> {
                                // Split and updateNamespaceBundles. Update may fail because of concurrent write to
                                // Zookeeper.
                                if (splitBundles == null) {
                                    String msg = format("bundle %s not found under namespace", bundle.toString());
                                    log.warn(msg);
                                    updateFuture.completeExceptionally(new ServiceUnitNotReadyException(msg));
                                    return;
                                }

                                Objects.requireNonNull(splitBundles.getLeft());
                                Objects.requireNonNull(splitBundles.getRight());
                                checkArgument(splitBundles.getRight().size() == splitBoundaries.size() + 1,
                                        "bundle has to be split in " + (splitBoundaries.size() + 1) + " bundles");
                                NamespaceName nsname = bundle.getNamespaceObject();
                                    log.debug()
                                            .attr("namespace", nsname.toString())
                                            .attr("bundleRange", bundle.getBundleRange())
                                            .attr("counter", counter.get())
                                            .attr("bundles", splitBundles.getRight())
                                            .log("splitAndOwnBundleOnce");
                                                                try {
                                    // take ownership of newly split bundles
                                    for (NamespaceBundle sBundle : splitBundles.getRight()) {
                                        Objects.requireNonNull(ownershipCache.tryAcquiringOwnership(sBundle));
                                    }
                                    updateNamespaceBundles(nsname, splitBundles.getLeft()).thenCompose(__ ->
                                        updateNamespaceBundlesForPolicies(nsname, splitBundles.getLeft()))
                                            .thenRun(() -> {
                                                bundleFactory.invalidateBundleCache(bundle.getNamespaceObject());
                                                updateFuture.complete(splitBundles.getRight());
                                    }).exceptionally(ex1 -> {
                                        String msg = format("failed to update namespace policies [%s], "
                                                        + "NamespaceBundle: %s due to %s",
                                                nsname.toString(), bundle.getBundleRange(), ex1.getMessage());
                                        log.warn(msg);
                                        updateFuture.completeExceptionally(ex1);
                                        return null;
                                    });
                                } catch (Exception e) {
                                    String msg = format(
                                            "failed to acquire ownership of split bundle for namespace [%s], %s",
                                            nsname.toString(), e.getMessage());
                                    log.warn().exception(e).log(msg);
                                    updateFuture.completeExceptionally(e);
                                }
                            }).exceptionally(splitException -> {
                                updateFuture.completeExceptionally(splitException);
                                return null;
                            });
                } catch (Exception e) {
                    updateFuture.completeExceptionally(e);
                }
            } else {
                updateFuture.completeExceptionally(ex);
            }

            // If success updateNamespaceBundles, then do invalidateBundleCache and unload.
            // Else retry splitAndOwnBundleOnceAndRetry.
            // Consume the update failure when a retry is scheduled. A whenComplete stage would retain
            // that failure and incorrectly fail completionFuture in the dispatch-failure handler below.
            updateFuture.handleAsync((r, t) -> {
                if (t != null) {
                    Throwable cause = FutureUtil.unwrapCompletionException(t);
                    // retry several times on BadVersion
                    if ((cause instanceof MetadataStoreException.BadVersionException)
                            && (counter.decrementAndGet() >= 0)) {
                        pulsar.getExecutor().schedule(() -> {
                            try {
                                pulsar.getOrderedExecutor().execute(() -> splitAndOwnBundleOnceAndRetry(
                                        bundle, unload, counter, completionFuture, splitAlgorithm, boundaries));
                            } catch (RejectedExecutionException retryException) {
                                completionFuture.completeExceptionally(new ServiceUnitNotReadyException(
                                        "Failed to dispatch namespace bundle split retry for " + bundle,
                                        retryException));
                            }
                        }, 100, MILLISECONDS);
                    } else if (cause instanceof IllegalArgumentException) {
                        completionFuture.completeExceptionally(cause);
                    } else {
                        // Retry enough, or meet other exception
                        String msg2 = format(" %s not success update nsBundles, counter %d, reason %s",
                            bundle.toString(), counter.get(), cause.getMessage());
                        log.warn(msg2);
                        completionFuture.completeExceptionally(new ServiceUnitNotReadyException(msg2, cause));
                    }
                    return null;
                }

                // success updateNamespaceBundles
                // disable old bundle in memory
                getOwnershipCache().updateBundleState(bundle, false)
                        .thenCompose(__ -> {
                            // update bundled_topic cache for load-report-generation
                            pulsar.getBrokerService().refreshTopicToStatsMaps(bundle);
                            loadManager.get().setLoadReportForceUpdateFlag();
                            // Release old bundle from ownership cache. Compose on the returned future instead of
                            // discarding it, so a delayed or failed release is observed here rather than letting
                            // completionFuture complete while the release may still be in flight; a release
                            // failure is logged and does not fail the split, which has already succeeded.
                            // The wait is bounded: the release is queued behind any in-flight acquire of the same
                            // bundle, and an acquire stuck on an unreachable metadata store has no timeout of its
                            // own, so an unbounded wait here could hold the split's completion hostage. On timeout
                            // the release keeps running in the background and the split completes.
                            CompletableFuture<Void> release =
                                    pulsar.getNamespaceService().getOwnershipCache().removeOwnership(bundle);
                            CompletableFuture<Void> boundedRelease = new CompletableFuture<>();
                            release.whenComplete((released, releaseEx) -> {
                                if (releaseEx != null) {
                                    boundedRelease.completeExceptionally(releaseEx);
                                } else {
                                    boundedRelease.complete(released);
                                }
                            });
                            FutureUtil.addTimeoutHandling(boundedRelease,
                                    Duration.ofSeconds(config.getMetadataStoreOperationTimeoutSeconds()),
                                    pulsar.getExecutor(),
                                    () -> FutureUtil.createTimeoutException(
                                            "Timed out waiting for the ownership of the old bundle " + bundle
                                                    + " to be released after split",
                                            NamespaceService.class, "splitAndOwnBundleOnceAndRetry"));
                            return boundedRelease.exceptionally(ex1 -> {
                                log.warn()
                                        .attr("bundle", bundle.toString())
                                        .exception(ex1)
                                        .log("Failed to release ownership of the old bundle after split");
                                return null;
                            });
                        })
                        .thenRun(() -> {
                            completionFuture.complete(null);
                            if (unload) {
                                // Unload new split bundles, in background. This will not
                                // affect the split operation which is already safely completed
                                r.forEach(this::unloadNamespaceBundle);
                            }
                            onNamespaceBundleSplit(bundle);
                        })
                        .exceptionally(e -> {
                            String msg1 = format(
                                    "failed to disable bundle %s under namespace [%s] with error %s",
                                    bundle.getNamespaceObject().toString(), bundle, e.getMessage());
                            log.warn().exception(e).log(msg1);
                            completionFuture.completeExceptionally(new ServiceUnitNotReadyException(msg1));
                            return null;
                        });
                return null;
            }, pulsar.getOrderedExecutor()).exceptionally(processException -> {
                completionFuture.completeExceptionally(new ServiceUnitNotReadyException(
                        "Failed to process namespace bundle split completion for " + bundle,
                        FutureUtil.unwrapCompletionException(processException)));
                return null;
            });
        });
    }

    /**
     * Get the split boundary's.
     *
     * @param bundle The bundle to split.
     * @param boundaries The specified positions,
     *                   use for {@link org.apache.pulsar.common.naming.SpecifiedPositionsBundleSplitAlgorithm}.
     * @return A pair, left is target namespace bundle, right is split bundles.
     */
    public CompletableFuture<Pair<NamespaceBundles, List<NamespaceBundle>>> getSplitBoundary(
            NamespaceBundle bundle, NamespaceBundleSplitAlgorithm nsBundleSplitAlgorithm, List<Long> boundaries) {
        CompletableFuture<List<Long>> splitBoundary = getSplitBoundary(bundle, boundaries, nsBundleSplitAlgorithm);
        return splitBoundary.thenCompose(splitBoundaries -> {
                    if (splitBoundaries == null || splitBoundaries.size() == 0) {
                        log.info()
                                .attr("namespaceObject", bundle.getNamespaceObject().toString())
                                .attr("boundaries", boundaries)
                                .attr("bundle", bundle.getBundleRange())
                                .log("No valid boundary found to split bundle");
                        return CompletableFuture.completedFuture(null);
                    }
                    return pulsar.getNamespaceService().getNamespaceBundleFactory()
                            .splitBundles(bundle, splitBoundaries.size() + 1, splitBoundaries);
                });
    }

    public CompletableFuture<List<Long>> getSplitBoundary(
            NamespaceBundle bundle, List<Long> boundaries, NamespaceBundleSplitAlgorithm nsBundleSplitAlgorithm) {
        BundleSplitOption bundleSplitOption = getBundleSplitOption(bundle, boundaries, config, nsBundleSplitAlgorithm);
        return nsBundleSplitAlgorithm.getSplitBoundary(bundleSplitOption);
    }

    private BundleSplitOption getBundleSplitOption(NamespaceBundle bundle,
                                                   List<Long> boundaries,
                                                   ServiceConfiguration config,
                                                   NamespaceBundleSplitAlgorithm splitAlgorithm) {
        BundleSplitOption bundleSplitOption;
        if (splitAlgorithm instanceof FlowOrQpsEquallyDivideBundleSplitAlgorithm) {
            Map<String, TopicStatsImpl> topicStatsMap =  pulsar.getBrokerService().getTopicStats(bundle);
            bundleSplitOption = new FlowOrQpsEquallyDivideBundleSplitOption(this, bundle, boundaries,
                    topicStatsMap,
                    config.getLoadBalancerNamespaceBundleMaxMsgRate(),
                    config.getLoadBalancerNamespaceBundleMaxBandwidthMbytes(),
                    config.getFlowOrQpsDifferenceThresholdPercentage());
        } else {
            bundleSplitOption = new BundleSplitOption(this, bundle, boundaries);
        }
        return bundleSplitOption;
    }

    public NamespaceBundleSplitAlgorithm getNamespaceBundleSplitAlgorithmByName(String algorithmName) {
        NamespaceBundleSplitAlgorithm algorithm = NamespaceBundleSplitAlgorithm.of(algorithmName);
        if (algorithm == null) {
            algorithm = NamespaceBundleSplitAlgorithm.of(pulsar.getConfig().getDefaultNamespaceBundleSplitAlgorithm());
        }
        if (algorithm == null) {
            algorithm = NamespaceBundleSplitAlgorithm.RANGE_EQUALLY_DIVIDE_ALGO;
        }
        return algorithm;
    }

    /**
     * Update new bundle-range to admin/policies/namespace.
     * Update may fail because of concurrent write to Zookeeper.
     *
     * @param nsname the namespace name
     * @param nsBundles the new namespace bundles
     */
    public CompletableFuture<Void> updateNamespaceBundlesForPolicies(NamespaceName nsname,
                                                                      NamespaceBundles nsBundles) {
        if (nsname == null) {
            return FutureUtil.failedFuture(new NullPointerException("Expected NamespaceName should not be null"));
        }
        if (nsBundles == null) {
            return FutureUtil.failedFuture(new NullPointerException("Expected NamespaceBundles should not be null"));
        }

        return pulsar.getPulsarResources().getNamespaceResources().getPoliciesAsync(nsname).thenCompose(policies -> {
            if (policies.isPresent()) {
                return pulsar.getPulsarResources().getNamespaceResources().setPoliciesAsync(nsname, oldPolicies -> {
                    oldPolicies.bundles = nsBundles.getBundlesData();
                    return oldPolicies;
                });
            } else {
                log.error().attr("namespace", nsname).log("Policies of namespace is not exist!");
                Policies newPolicies = new Policies();
                newPolicies.bundles = nsBundles.getBundlesData();
                return pulsar.getPulsarResources().getNamespaceResources().createPoliciesAsync(nsname, newPolicies);
            }
        });
    }

    /**
     * Update new bundle-range to LocalZk (create a new node if not present).
     * Update may fail because of concurrent write to Zookeeper.
     *
     * @param nsname the namespace name
     * @param nsBundles the new namespace bundles
     */
    public CompletableFuture<Void> updateNamespaceBundles(NamespaceName nsname, NamespaceBundles nsBundles) {
        if (nsname == null) {
            return FutureUtil.failedFuture(new NullPointerException("Expected NamespaceName should not be null"));
        }
        if (nsBundles == null) {
            return FutureUtil.failedFuture(new NullPointerException("Expected NamespaceBundles should not be null"));
        }

        LocalPolicies localPolicies = nsBundles.toLocalPolicies();

        return pulsar.getPulsarResources().getLocalPolicies()
                .setLocalPoliciesWithVersion(nsname, localPolicies, nsBundles.getVersion());
    }

    @VisibleForTesting
    void setOwnershipCache(OwnershipCache ownershipCache) {
        this.ownershipCache = ownershipCache;
    }

    public OwnershipCache getOwnershipCache() {
        return ownershipCache;
    }

    @SuppressWarnings("deprecation")
    public Set<NamespaceBundle> getOwnedServiceUnits() {
        if (ExtensibleLoadManagerImpl.isLoadManagerExtensionEnabled(pulsar)) {
            ExtensibleLoadManagerImpl extensibleLoadManager = ExtensibleLoadManagerImpl.get(loadManager.get());
            try {
                return extensibleLoadManager.getOwnedServiceUnitsAsync()
                        .get(config.getMetadataStoreOperationTimeoutSeconds(), TimeUnit.SECONDS);
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }
        return ownershipCache.getOwnedBundles().values().stream().map(OwnedBundle::getNamespaceBundle)
                .collect(Collectors.toSet());
    }

    public boolean isServiceUnitOwned(ServiceUnitId suName) throws Exception {
        return isServiceUnitOwnedAsync(suName).get(config.getMetadataStoreOperationTimeoutSeconds(), TimeUnit.SECONDS);
    }

    public CompletableFuture<Boolean> isServiceUnitOwnedAsync(ServiceUnitId suName) {
        if (suName instanceof TopicName) {
            return isTopicOwnedAsync((TopicName) suName);
        }

        if (suName instanceof NamespaceName) {
            return isNamespaceOwnedAsync((NamespaceName) suName);
        }

        if (suName instanceof NamespaceBundle) {
            if (ExtensibleLoadManagerImpl.isLoadManagerExtensionEnabled(pulsar)) {
                return loadManager.get().checkOwnershipAsync(Optional.empty(), suName);
            }
            // TODO: Add unit tests cover it.
            return CompletableFuture.completedFuture(
                    ownershipCache.isNamespaceBundleOwned((NamespaceBundle) suName));
        }

        return FutureUtil.failedFuture(
                new IllegalArgumentException("Invalid class of NamespaceBundle: " + suName.getClass().getName()));
    }

    private CompletableFuture<Boolean> isNamespaceOwnedAsync(NamespaceName fqnn) {
        // TODO: Add unit tests cover it.
        if (ExtensibleLoadManagerImpl.isLoadManagerExtensionEnabled(pulsar)) {
            return getFullBundleAsync(fqnn)
                    .thenCompose(bundle -> loadManager.get().checkOwnershipAsync(Optional.empty(), bundle));
        }
        return getFullBundleAsync(fqnn)
                .thenApply(bundle -> ownershipCache.getOwnedBundle(bundle) != null);
    }

    private CompletableFuture<Boolean> isTopicOwnedAsync(TopicName topic) {
        // TODO: Add unit tests cover it.
        if (ExtensibleLoadManagerImpl.isLoadManagerExtensionEnabled(pulsar)) {
            return getBundleAsync(topic)
                    .thenCompose(bundle -> loadManager.get().checkOwnershipAsync(Optional.of(topic), bundle));
        }
        return getBundleAsync(topic).thenApply(ownershipCache::isNamespaceBundleOwned);
    }

    public CompletableFuture<Boolean> checkTopicOwnership(TopicName topicName) {
        return getBundleAsync(topicName).thenCompose(bundle -> checkBundleOwnership(topicName, bundle));
    }

    public CompletableFuture<Boolean> checkBundleOwnership(TopicName topicName, NamespaceBundle bundle) {
        if (ExtensibleLoadManagerImpl.isLoadManagerExtensionEnabled(pulsar)) {
            // TODO: Add unit tests cover it.
            return loadManager.get().checkOwnershipAsync(Optional.of(topicName), bundle);
        } else {
            return ownershipCache.checkOwnershipAsync(topicName, bundle);
        }
    }

    public CompletableFuture<Void> removeOwnedServiceUnitAsync(NamespaceBundle nsBundle) {
        CompletableFuture<Void> future;
        if (ExtensibleLoadManagerImpl.isLoadManagerExtensionEnabled(pulsar)) {
            ExtensibleLoadManagerImpl extensibleLoadManager = ExtensibleLoadManagerImpl.get(loadManager.get());
            future = extensibleLoadManager.unloadNamespaceBundleAsync(
                    nsBundle, Optional.empty(), true,
                    pulsar.getConfig().getNamespaceBundleUnloadingTimeoutMs(), TimeUnit.MILLISECONDS);
        } else {
            future = ownershipCache.removeOwnership(nsBundle);
        }
        return future.thenRun(() -> bundleFactory.invalidateBundleCache(nsBundle.getNamespaceObject()));
    }

    public void onNamespaceBundleOwned(NamespaceBundle bundle) {
        for (NamespaceBundleOwnershipListener bundleOwnedListener : bundleOwnershipListeners) {
            notifyNamespaceBundleOwnershipListener(bundle, bundleOwnedListener);
        }
    }

    public void onNamespaceBundleUnload(NamespaceBundle bundle) {
        for (NamespaceBundleOwnershipListener bundleOwnedListener : bundleOwnershipListeners) {
            try {
                if (bundleOwnedListener.test(bundle)) {
                    bundleOwnedListener.unLoad(bundle);
                }
            } catch (Throwable t) {
                log.error().attr("bundle", bundle).exception(t).log("Call bundle ownership listener error");
            }
        }
    }

    public void onNamespaceBundleSplit(NamespaceBundle bundle) {
        for (NamespaceBundleSplitListener bundleSplitListener : bundleSplitListeners) {
            try {
                if (bundleSplitListener.test(bundle)) {
                    bundleSplitListener.onSplit(bundle);
                }
            } catch (Throwable t) {
                log.error()
                        .attr("bundle", bundle)
                        .attr("listener", bundleSplitListener)
                        .exception(t)
                        .log("Call bundle split listener error");
            }
        }
    }

    public void addNamespaceBundleOwnershipListener(NamespaceBundleOwnershipListener... listeners) {
        Objects.requireNonNull(listeners);
        for (NamespaceBundleOwnershipListener listener : listeners) {
            if (listener != null) {
                bundleOwnershipListeners.add(listener);
            }
        }
        pulsar.runWhenReadyForIncomingRequests(() -> {
            try {
                getOwnedServiceUnits().forEach(bundle -> notifyNamespaceBundleOwnershipListener(bundle, listeners));
            } catch (Exception e) {
                log.error().exception(e).log("Failed to notify namespace bundle ownership listener");
            }
        });
    }

    public void addNamespaceBundleSplitListener(NamespaceBundleSplitListener... listeners) {
        Objects.requireNonNull(listeners);
        for (NamespaceBundleSplitListener listener : listeners) {
            if (listener != null) {
                bundleSplitListeners.add(listener);
            }
        }
    }

    private void notifyNamespaceBundleOwnershipListener(NamespaceBundle bundle,
                    NamespaceBundleOwnershipListener... listeners) {
        if (listeners != null) {
            for (NamespaceBundleOwnershipListener listener : listeners) {
                try {
                    if (listener.test(bundle)) {
                        listener.onLoad(bundle);
                    }
                } catch (Throwable t) {
                    log.error().attr("bundle", bundle).exception(t).log("Call bundle ownership listener error");
                }
            }
        }
    }

    public NamespaceBundleFactory getNamespaceBundleFactory() {
        return bundleFactory;
    }

    public ServiceUnitId getServiceUnitId(TopicName topicName) throws Exception {
        return getBundle(topicName);
    }

    public CompletableFuture<List<String>> getFullListOfTopics(NamespaceName namespaceName) {
        return getListOfPersistentTopics(namespaceName)
                .thenCombine(getListOfNonPersistentTopics(namespaceName),
                        ListUtils::union);
    }

    public CompletableFuture<List<String>> getFullListOfPartitionedTopic(NamespaceName namespaceName) {
        NamespaceResources.PartitionedTopicResources partitionedTopicResources =
                pulsar.getPulsarResources().getNamespaceResources().getPartitionedTopicResources();
        return partitionedTopicResources.listPartitionedTopicsAsync(namespaceName, TopicDomain.persistent)
                .thenCombine(partitionedTopicResources
                                .listPartitionedTopicsAsync(namespaceName, TopicDomain.non_persistent),
                        ListUtils::union);
    }

    public CompletableFuture<List<String>> getOwnedTopicListForNamespaceBundle(NamespaceBundle bundle) {
        NamespaceName namespace = bundle.getNamespaceObject();
        if (!usesDefaultBundleEnumeration(bundle)) {
            return mergeEnumeratedTopics(bundle, getFullListOfTopics(namespace), () -> getAllPartitions(namespace));
        }
        CompletableFuture<List<String>> topics = getListOfPersistentTopics(namespace)
                .thenCombine(getListOfNonPersistentTopics(namespace), (persistent, nonPersistent) ->
                        collectTopicsInBundle(bundle, Stream.concat(persistent.stream(), nonPersistent.stream())));
        CompletableFuture<LinkedHashSet<String>> partitions =
                collectPartitions(namespace, TopicDomain.persistent, bundle, new LinkedHashSet<>())
                        .thenCombine(collectPartitions(namespace, TopicDomain.non_persistent, bundle,
                                        new ArrayList<>()),
                                (persistent, nonPersistent) -> {
                                    persistent.addAll(nonPersistent);
                                    return persistent;
                                });
        return topics.thenCombine(partitions, NamespaceService::mergeTopicsAndPartitions);
    }

    public CompletableFuture<List<String>> getOwnedPersistentTopicListForNamespaceBundle(NamespaceBundle bundle) {
        NamespaceName namespace = bundle.getNamespaceObject();
        if (!usesDefaultBundleEnumeration(bundle)) {
            return mergeEnumeratedTopics(bundle, getListOfPersistentTopics(namespace),
                    () -> getPartitions(namespace, TopicDomain.persistent));
        }
        return getListOfPersistentTopics(namespace)
                .thenApply(topics -> collectTopicsInBundle(bundle, topics.stream()))
                .thenCombine(collectPartitions(namespace, TopicDomain.persistent, bundle, new LinkedHashSet<>()),
                        NamespaceService::mergeTopicsAndPartitions);
    }

    private boolean usesDefaultBundleEnumeration(NamespaceBundle bundle) {
        // Custom services may override the enumeration methods, and custom bundles may override includes().
        return getClass() == NamespaceService.class && bundle.getClass() == NamespaceBundle.class
                && bundle.getNamespaceBundleFactory() == bundleFactory;
    }

    private static CompletableFuture<List<String>> mergeEnumeratedTopics(NamespaceBundle bundle,
            CompletableFuture<List<String>> topics, Supplier<CompletableFuture<List<String>>> partitions) {
        CompletableFuture<List<String>> bundleTopics = topics
                .thenApply(list -> collectTopicsInBundle(bundle, list.stream()));
        CompletableFuture<LinkedHashSet<String>> bundlePartitions = partitions.get().thenApply(list -> list.stream()
                .filter(partition -> bundle.includes(TopicName.get(partition)))
                .collect(Collectors.toCollection(LinkedHashSet::new)));
        return bundleTopics.thenCombine(bundlePartitions, NamespaceService::mergeTopicsAndPartitions);
    }

    private static List<String> collectTopicsInBundle(NamespaceBundle bundle, Stream<String> topics) {
        return topics.filter(topic -> bundle.includes(TopicName.get(topic)))
                .collect(Collectors.toCollection(ArrayList::new));
    }

    private static List<String> mergeTopicsAndPartitions(List<String> topics, Set<String> partitions) {
        if (partitions.isEmpty()) {
            return topics;
        }
        for (String topic : topics) {
            if (partitions.remove(topic) && partitions.isEmpty()) {
                return topics;
            }
        }
        topics.addAll(partitions);
        return topics;
    }

    /***
     * Checks whether the topic exists( partitioned or non-partitioned ).
     */
    public CompletableFuture<TopicExistsInfo> checkTopicExistsAsync(TopicName topic) {
        return checkTopicExists(topic);
    }

    /**
     * Checks whether the topic exists( partitioned or non-partitioned ).
     *
     * @deprecated This method uses a misleading synchronous name for an asynchronous operation.
     *             Use {@link #checkTopicExistsAsync(TopicName topic)} instead.
     *
     * @see #checkTopicExistsAsync(TopicName topic)
     */
    @Deprecated
    public CompletableFuture<TopicExistsInfo> checkTopicExists(TopicName topic) {
        // Exclude the heartbeat topic.
        if (isHeartbeatNamespace(topic)) {
            return CompletableFuture.completedFuture(TopicExistsInfo.newNonPartitionedTopicExists());
        }
        // For non-persistent/persistent partitioned topic, which has metadata.
        return pulsar.getBrokerService().fetchPartitionedTopicMetadataAsync(
                        topic.isPartitioned() ? TopicName.get(topic.getPartitionedTopicName()) : topic)
                .thenCompose(metadata -> {
                    // When the topic has metadata:
                    // - The topic name is non-partitioned, which means that the topic exists.
                    // - The topic name is partitioned, please check the specific partition.
                    if (metadata.partitions > 0) {
                        if (!topic.isPartitioned()) {
                            return CompletableFuture.completedFuture(
                                    TopicExistsInfo.newPartitionedTopicExists(metadata.partitions));
                        }
                        if (!topic.isPersistent()) {
                            // A non-persistent partitioned topic contains only metadata.
                            // Since no actual partitions are created, there's no need to check under /managed-ledgers.
                            return CompletableFuture.completedFuture(topic.getPartitionIndex() < metadata.partitions
                                    ? TopicExistsInfo.newNonPartitionedTopicExists()
                                    : TopicExistsInfo.newTopicNotExists());
                        }
                    }
                    return checkNonPartitionedTopicExists(topic).thenApply(
                            b -> b ? TopicExistsInfo.newNonPartitionedTopicExists() :
                                    TopicExistsInfo.newTopicNotExists());
                });
    }

    /***
     * Check non-partitioned topic exists.
     */
    public CompletableFuture<Boolean> checkNonPartitionedTopicExists(TopicName topic) {
        if (topic.isPersistent()) {
            return pulsar.getPulsarResources().getTopicResources().persistentTopicExists(topic);
        } else {
            return checkNonPersistentNonPartitionedTopicExists(topic.toString());
        }
    }

    /**
     * Regarding non-persistent topic, we do not know whether it exists or not. Redirect the request to the ownership
     * broker of this topic. HTTP API has implemented the mechanism that redirect to ownership broker, so just call
     * HTTP API here.
     */
    public CompletableFuture<Boolean> checkNonPersistentNonPartitionedTopicExists(String topic) {
        TopicName topicName = TopicName.get(topic);
        // "non-partitioned & non-persistent" topics only exist on the cache of the owner broker.
        return checkTopicOwnership(TopicName.get(topic)).thenCompose(isOwned -> {
            // The current broker is the owner.
            if (isOwned) {
               CompletableFuture<Optional<Topic>> nonPersistentTopicFuture = pulsar.getBrokerService()
                       .getTopics().get(topic);
               if (nonPersistentTopicFuture != null) {
                   return nonPersistentTopicFuture.thenApply(Optional::isPresent);
               } else {
                   return CompletableFuture.completedFuture(false);
               }
            }

            // Forward to the owner broker.
            PulsarClientImpl pulsarClient;
            try {
                pulsarClient = (PulsarClientImpl) pulsar.getClient();
            } catch (Exception ex) {
                // This error will never occur.
                log.error()
                        .attr("topic", topic)
                        .exception(ex)
                        .log("Failed to get partition metadata due to create internal admin client fails");
                return FutureUtil.failedFuture(ex);
            }
            LookupOptions lookupOptions = LookupOptions.builder().readOnly(false).authoritative(true).build();
            return getBrokerServiceUrlAsync(TopicName.get(topic), lookupOptions)
                .thenCompose(lookupResult -> {
                    if (!lookupResult.isPresent()) {
                        log.error()
                                .attr("topic", topic)
                                .log("Failed to get partition metadata due can not find the owner broker");
                        return FutureUtil.failedFuture(new ServiceUnitNotReadyException(
                                "No broker was available to own " + topicName));
                    }
                    LookupData lookupData = lookupResult.get().getLookupData();
                    String brokerUrl;
                    if (pulsar.getConfiguration().isBrokerClientTlsEnabled()
                            && StringUtils.isNotEmpty(lookupData.getBrokerUrlTls())) {
                        brokerUrl = lookupData.getBrokerUrlTls();
                    } else {
                        brokerUrl = lookupData.getBrokerUrl();
                    }
                    return pulsarClient.getLookup(brokerUrl)
                        .getPartitionedTopicMetadata(topicName, false)
                        .thenApply(metadata -> true)
                        .exceptionallyCompose(ex -> {
                            Throwable actEx = FutureUtil.unwrapCompletionException(ex);
                            if (actEx instanceof PulsarClientException.NotFoundException
                                    || actEx instanceof PulsarClientException.TopicDoesNotExistException
                                    || actEx instanceof PulsarAdminException.NotFoundException) {
                                return CompletableFuture.completedFuture(false);
                            } else if (actEx instanceof PulsarClientException.FeatureNotSupportedException fe){
                                if (fe.getFailedFeatureCheck() == SupportsGetPartitionedMetadataWithoutAutoCreation) {
                                    // Since the feature PIP-344 isn't supported, restore the behavior to previous
                                    // behavior before https://github.com/apache/pulsar/pull/22838 changes.
                                    log.info()
                                            .attr("topic", topic)
                                            .log("Topic existence check used"
                                                    + " pre-PIP-344 behavior:"
                                                    + " broker lacks support for"
                                                    + " get_partitioned_metadata"
                                                    + "_without_auto_creation");
                                    return CompletableFuture.completedFuture(false);
                                } else {
                                    log.error()
                                            .attr("topic", topic)
                                            .exception(ex)
                                            .log("Failed to get partition metadata");
                                    return CompletableFuture.failedFuture(ex);
                                }
                            } else {
                                log.error().attr("topic", topic).exception(ex).log("Failed to get partition metadata");
                                return CompletableFuture.failedFuture(ex);
                            }
                        });
            });
        });
    }

    public CompletableFuture<List<String>> getListOfTopics(NamespaceName namespaceName, Mode mode) {
        switch (mode) {
            case ALL:
                return getFullListOfTopics(namespaceName);
            case NON_PERSISTENT:
                return getListOfNonPersistentTopics(namespaceName);
            case PERSISTENT:
            default:
                return getListOfPersistentTopics(namespaceName);
        }
    }

    public CompletableFuture<List<String>> getListOfTopicsByProperties(NamespaceName namespaceName, Mode mode,
                                                                       Map<String, String> properties) {
       return pulsar.getPulsarResourcesExtended().listTopicOfNamespace(namespaceName, mode, properties);
    }

    public CompletableFuture<List<String>> getListOfUserTopicsByProperties(NamespaceName namespaceName, Mode mode,
                                                                           Map<String, String> properties) {
        return getListOfUserTopicsInternal(cacheKeyWithProperties(namespaceName, mode, properties),
            () -> getListOfTopicsByProperties(namespaceName, mode, properties));
    }

    public CompletableFuture<List<String>> getListOfUserTopics(NamespaceName namespaceName, Mode mode) {
        return getListOfUserTopicsInternal(cacheKeyWithProperties(namespaceName, mode, null),
            () -> getListOfTopics(namespaceName, mode));
    }

    private CompletableFuture<List<String>> getListOfUserTopicsInternal(
        String key,
        Supplier<CompletableFuture<List<String>>> topicsSupplier) {
        final MutableBoolean initializedByCurrentThread = new MutableBoolean();
        CompletableFuture<List<String>> queryRes = inProgressQueryUserTopics.computeIfAbsent(key, k -> {
            initializedByCurrentThread.setTrue();
            return topicsSupplier.get().thenApplyAsync(TopicList::filterSystemTopic, pulsar.getExecutor());
        });
        if (initializedByCurrentThread.booleanValue()) {
            queryRes.whenComplete((ignore, ex) -> {
                inProgressQueryUserTopics.remove(key, queryRes);
            });
        }
        return queryRes;
    }

    private String cacheKeyWithProperties(NamespaceName namespaceName, Mode mode,
                                          @Nullable Map<String, String> properties) {
        StringBuilder sb = new StringBuilder();
        sb.append(mode).append("://").append(namespaceName);
        if (properties != null && !properties.isEmpty()) {
            Set<String> keys = new TreeSet<>(properties.keySet());
            for (String key : keys) {
                sb.append("|").append(key).append("=").append(properties.get(key));
            }
        }
        return sb.toString();
    }

    public CompletableFuture<List<String>> getAllPartitions(NamespaceName namespaceName) {
        return getPartitions(namespaceName, TopicDomain.persistent)
                .thenCombine(getPartitions(namespaceName, TopicDomain.non_persistent),
                        ListUtils::union);
    }

    public CompletableFuture<List<String>> getPartitions(NamespaceName namespaceName, TopicDomain topicDomain) {
        return collectPartitions(namespaceName, topicDomain, null, new ArrayList<>())
                .thenApply(Collections::synchronizedList);
    }

    private <T extends Collection<String>> CompletableFuture<T> collectPartitions(
            NamespaceName namespaceName, TopicDomain topicDomain, @Nullable NamespaceBundle bundle, T result) {
        log.debug()
                .attr("now", namespaceName)
                .attr("topicDomain", topicDomain)
                .log("Getting children from partitioned-topics now: -");
        return pulsar.getPulsarResources().getNamespaceResources().getPartitionedTopicResources()
                .listPartitionedTopicsAsync(namespaceName, topicDomain)
                .thenCompose(topics -> {
                    if (CollectionUtils.isEmpty(topics)) {
                        return CompletableFuture.completedFuture(result);
                    }
                    List<CompletableFuture<Void>> appends = new ArrayList<>(topics.size());
                    for (String topic : topics) {
                        TopicName topicName = TopicName.get(topic);
                        appends.add(pulsar.getBrokerService().fetchPartitionedTopicMetadataAsync(topicName)
                                .thenAccept(meta -> {
                                    List<String> partitions = expandPartitions(topicName, meta.partitions, bundle);
                                    if (!partitions.isEmpty()) {
                                        synchronized (result) {
                                            result.addAll(partitions);
                                        }
                                    }
                                }));
                    }
                    return FutureUtil.waitForAll(appends).thenApply(__ -> result);
                });
    }

    private static List<String> expandPartitions(TopicName topicName, int count, @Nullable NamespaceBundle bundle) {
        TopicDomain domain = topicName.getDomain();
        // Only standard CRC32 bundles are passed during partition expansion.
        if (count > 1 && bundle != null && !topicName.isPartitioned()
                && (domain == TopicDomain.persistent || domain == TopicDomain.non_persistent)) {
            if (!bundle.getNamespaceObject().equals(topicName.getNamespaceObject())) {
                return List.of();
            }
            return expandPartitionsInRange(topicName.toString(), count, bundle.getKeyRange());
        }
        List<String> partitions = null;
        for (int i = 0; i < count; i++) {
            TopicName partition = topicName.getPartition(i);
            if (bundle == null || bundle.includes(partition)) {
                if (partitions == null) {
                    partitions = new ArrayList<>();
                }
                partitions.add(partition.toString());
            }
        }
        return partitions == null ? List.of() : partitions;
    }

    private static List<String> expandPartitionsInRange(String topic, int count, Range<Long> range) {
        if (FULL_BUNDLE_HASH_RANGE.equals(range) && BUNDLE_HASH_FUNCTION.bits() == Integer.SIZE) {
            List<String> partitions = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                partitions.add(TopicName.getTopicPartitionNameString(topic, i));
            }
            return partitions;
        }

        // NamespaceBundle ranges have an inclusive lower bound and an inclusive upper bound only at 0xffffffff.
        long lowerInclusive = range.lowerEndpoint();
        long upperExclusive = range.upperEndpoint() + (range.upperBoundType() == BoundType.CLOSED ? 1 : 0);
        byte[] prefix = (topic + TopicName.PARTITIONED_TOPIC_SUFFIX).getBytes(UTF_8);
        byte[] partitionName = Arrays.copyOf(prefix, prefix.length + MAX_PARTITION_INDEX_DIGITS);
        int digits = 1;
        long nextPowerOfTen = 10;
        List<String> partitions = null;
        for (int i = 0; i < count; i++) {
            if (i == nextPowerOfTen) {
                digits++;
                nextPowerOfTen *= 10;
            }
            int length = prefix.length + digits;
            int value = i;
            for (int position = length - 1; position >= prefix.length; position--) {
                partitionName[position] = (byte) ('0' + value % 10);
                value /= 10;
            }
            long hash = BUNDLE_HASH_FUNCTION.hashBytes(partitionName, 0, length).padToLong();
            if (hash >= lowerInclusive && hash < upperExclusive) {
                if (partitions == null) {
                    partitions = new ArrayList<>();
                }
                partitions.add(TopicName.getTopicPartitionNameString(topic, i));
            }
        }
        return partitions == null ? List.of() : partitions;
    }

    /***
     * List persistent topics names under a namespace, the topic name contains the partition suffix.
     */
    public CompletableFuture<List<String>> getListOfPersistentTopics(NamespaceName namespaceName) {
        return pulsar.getPulsarResources().getTopicResources().listPersistentTopicsAsync(namespaceName);
    }

    public CompletableFuture<List<String>> getListOfNonPersistentTopics(NamespaceName namespaceName) {

        return PulsarWebResource.checkLocalOrGetPeerReplicationCluster(pulsar, namespaceName, true)
                .thenCompose(peerClusterData -> {
                    // if peer-cluster-data is present it means namespace is owned by that peer-cluster and request
                    // should redirect to the peer-cluster
                    if (peerClusterData != null) {
                        return getNonPersistentTopicsFromPeerCluster(peerClusterData, namespaceName);
                    } else {
                        // Non-persistent topics don't have managed ledgers. So we have to retrieve them from local
                        // cache.
                        List<String> topics = new ArrayList<>();
                        synchronized (pulsar.getBrokerService().getMultiLayerTopicsMap()) {
                            if (pulsar.getBrokerService().getMultiLayerTopicsMap()
                                    .containsKey(namespaceName.toString())) {
                                pulsar.getBrokerService().getMultiLayerTopicsMap().get(namespaceName.toString())
                                        .forEach((__, bundle) -> bundle.forEach((topicName, topic) -> {
                                            if (topic instanceof NonPersistentTopic
                                                    && ((NonPersistentTopic) topic).isActive()) {
                                                topics.add(topicName);
                                            }
                                        }));
                            }
                        }

                        topics.sort(null);
                        return CompletableFuture.completedFuture(topics);
                    }
                });
    }

    private CompletableFuture<List<String>> getNonPersistentTopicsFromPeerCluster(ClusterDataImpl peerClusterData,
                                                                                  NamespaceName namespace) {
        PulsarClientImpl client = getNamespaceClient(peerClusterData);
        return client.getLookup().getTopicsUnderNamespace(namespace, Mode.NON_PERSISTENT, null, null)
                .thenApply(GetTopicsResult::getTopics);
    }

    /**
     * The peer-cluster lookup client used to list a peer cluster's non-persistent topics. Only the service URL
     * comes from the cluster entry: the TLS configuration is broker-level throughout — the material from the
     * broker's own {@code brokerClient*} settings here, and the {@code PulsarTlsFactory} from the broker-level
     * {@code brokerClientTlsFactoryClassName} via {@link PulsarService#createClientImpl}, since nothing sets
     * {@code tlsFactoryClassName} on this configuration. So {@code ClusterData.brokerClientTls*} does not reach
     * this leg — as in 4.x, where it read the broker-level {@code brokerClientSslFactoryPlugin} rather than the
     * per-cluster one. The two legs the per-cluster fields do drive (replication and the cross-cluster admin)
     * build their configuration from {@code ClusterData} in {@code BrokerService}.
     *
     * @param cluster the peer cluster to reach
     * @return the shared client for that cluster
     */
    @SuppressWarnings("deprecation")
    public PulsarClientImpl getNamespaceClient(ClusterDataImpl cluster) {
        PulsarClientImpl client = namespaceClients.get(cluster);
        if (client != null) {
            return client;
        }

        return namespaceClients.computeIfAbsent(cluster, key -> {
            try {
                ClientBuilder clientBuilder = PulsarClient.builder()
                        .memoryLimit(0, SizeUnit.BYTES)
                        .enableTcpNoDelay(false)
                        .statsInterval(0, TimeUnit.SECONDS);

                // Apply all arbitrary configuration. This must be called before setting any fields annotated as
                // @Secret on the ClientConfigurationData object because of the way they are serialized.
                // See https://github.com/apache/pulsar/issues/8509 for more information.
                clientBuilder.loadConf(PropertiesUtils.filterAndMapProperties(config.getProperties(), "brokerClient_"));

                // Disabled auto release useless connection.
                clientBuilder.connectionMaxIdleSeconds(-1);

                if (pulsar.getConfiguration().isAuthenticationEnabled()) {
                    clientBuilder.authentication(pulsar.getConfiguration().getBrokerClientAuthenticationPlugin(),
                        pulsar.getConfiguration().getBrokerClientAuthenticationParameters());
                }

                if (pulsar.getConfiguration().isTlsEnabled()) {
                    clientBuilder
                        .serviceUrl(isNotBlank(cluster.getBrokerServiceUrlTls())
                            ? cluster.getBrokerServiceUrlTls() : cluster.getServiceUrlTls())
                        .enableTls(true)
                        .tlsTrustCertsFilePath(pulsar.getConfiguration().getBrokerClientTrustCertsFilePath())
                        .allowTlsInsecureConnection(pulsar.getConfiguration().isTlsAllowInsecureConnection())
                        .enableTlsHostnameVerification(pulsar.getConfiguration().isTlsHostnameVerificationEnabled());
                    // PIP-478: this peer-cluster lookup client is an outbound leg like the others, so it
                    // carries the same three broker-client provider pins. Only the engine axis has a builder
                    // setter; the other two are written onto the underlying configuration, as
                    // BrokerService.configTlsSettings does. Set only when configured, so the brokerClient_*
                    // loadConf escape hatch applied above is not clobbered.
                    ServiceConfiguration brokerConf = pulsar.getConfiguration();
                    if (isNotBlank(brokerConf.getBrokerClientSslProvider())) {
                        clientBuilder.sslProvider(brokerConf.getBrokerClientSslProvider());
                    }
                    ClientConfigurationData peerConf =
                            ((ClientBuilderImpl) clientBuilder).getClientConfigurationData();
                    if (isNotBlank(brokerConf.getBrokerClientJsseProvider())) {
                        peerConf.setJsseProvider(brokerConf.getBrokerClientJsseProvider());
                    }
                    if (isNotBlank(brokerConf.getBrokerClientJcaProvider())) {
                        peerConf.setJcaProvider(brokerConf.getBrokerClientJcaProvider());
                    }
                } else {
                    clientBuilder.serviceUrl(isNotBlank(cluster.getBrokerServiceUrl())
                        ? cluster.getBrokerServiceUrl() : cluster.getServiceUrl());
                }

                // Share all the IO threads across broker and client connections
                ClientConfigurationData conf = ((ClientBuilderImpl) clientBuilder).getClientConfigurationData();
                return pulsar.createClientImpl(conf);
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });
    }

    public CompletableFuture<Optional<NamespaceEphemeralData>> getOwnerAsync(NamespaceBundle bundle) {
        if (ExtensibleLoadManagerImpl.isLoadManagerExtensionEnabled(pulsar)) {
            ExtensibleLoadManagerImpl extensibleLoadManager = ExtensibleLoadManagerImpl.get(loadManager.get());
            return extensibleLoadManager.getOwnershipWithLookupDataAsync(bundle)
                    .thenCompose(lookupData -> lookupData
                        .map(brokerLookupData ->
                            CompletableFuture.completedFuture(Optional.of(brokerLookupData.toNamespaceEphemeralData())))
                        .orElseGet(() -> CompletableFuture.completedFuture(Optional.empty())));
        }
        return ownershipCache.getOwnerAsync(bundle);
    }

    public boolean checkOwnershipPresent(NamespaceBundle bundle) throws Exception {
        return checkOwnershipPresentAsync(bundle).get(pulsar.getConfiguration()
                        .getMetadataStoreOperationTimeoutSeconds(), SECONDS);
    }

    public CompletableFuture<Boolean> checkOwnershipPresentAsync(NamespaceBundle bundle) {
        if (ExtensibleLoadManagerImpl.isLoadManagerExtensionEnabled(pulsar)) {
            ExtensibleLoadManagerImpl extensibleLoadManager = ExtensibleLoadManagerImpl.get(loadManager.get());
            return extensibleLoadManager.getOwnershipAsync(Optional.empty(), bundle)
                    .thenApply(Optional::isPresent);
        }
        return getOwnerAsync(bundle).thenApply(Optional::isPresent);
    }

    public void unloadSLANamespace() throws Exception {
        NamespaceName namespaceName = getSLAMonitorNamespace(pulsar.getBrokerId(), config);

        log.info().attr("namespace", namespaceName).log("Checking owner for SLA namespace");

        NamespaceBundle nsFullBundle = getFullBundle(namespaceName);
        if (!checkOwnershipPresent(nsFullBundle)) {
            // No one owns the namespace so no point trying to unload it
            // Next lookup will assign the bundle to this broker.
            return;
        }

        log.info().attr("namespace", namespaceName).log("Trying to unload SLA namespace");
        PulsarAdmin adminClient = pulsar.getAdminClient();
        adminClient.namespaces().unload(namespaceName.toString());
        log.info().attr("namespace", namespaceName).log("Namespace unloaded successfully");
    }

    public static NamespaceName getHeartbeatNamespace(String lookupBroker, ServiceConfiguration config) {
        return NamespaceName.get(String.format(HEARTBEAT_NAMESPACE_FMT, encodeBrokerIdForNamespace(lookupBroker)));
    }

    public static NamespaceName getSLAMonitorNamespace(String lookupBroker, ServiceConfiguration config) {
        return NamespaceName.get(String.format(SLA_NAMESPACE_FMT, encodeBrokerIdForNamespace(lookupBroker)));
    }

    private static String encodeBrokerIdForNamespace(String brokerId) {
        // Preserve only the namespace form recognized by the original heartbeat/SLA matchers.
        if (NamedEntity.isAllowed(brokerId) && LEGACY_BROKER_ID.matcher(brokerId).matches()) {
            return brokerId;
        }
        // Escape opaque ids using namespace-safe characters. The prefix distinguishes them from legacy names.
        return ESCAPED_BROKER_ID_PREFIX + HexFormat.of().formatHex(brokerId.getBytes(UTF_8));
    }

    private static String decodeBrokerIdFromNamespace(Matcher matcher) {
        String escapedBrokerId = matcher.group(2);
        return escapedBrokerId == null ? matcher.group(1)
                : new String(HexFormat.of().parseHex(escapedBrokerId), UTF_8);
    }

    public static String checkHeartbeatNamespace(ServiceUnitId ns) {
        Matcher m = HEARTBEAT_NAMESPACE_PATTERN.matcher(ns.getNamespaceObject().toString());
        if (m.matches()) {
            log.debug()
                    .attr("namespace", ns.getNamespaceObject().toString())
                    .log("Heartbeat namespace matched the lookup namespace");
            return decodeBrokerIdFromNamespace(m);
        } else {
            return null;
        }
    }

    public static String getSLAMonitorBrokerName(ServiceUnitId ns) {
        Matcher m = SLA_NAMESPACE_PATTERN.matcher(ns.getNamespaceObject().toString());
        if (m.matches()) {
            return decodeBrokerIdFromNamespace(m);
        } else {
            return null;
        }
    }

    public static boolean isSystemServiceNamespace(String namespace) {
        return SYSTEM_NAMESPACE.toString().equals(namespace) || isSLAOrHeartbeatNamespace(namespace);
    }

    /**
     * used for filtering bundles in special namespace.
     * @param namespace the namespace name
     * @return True if namespace is HEARTBEAT_NAMESPACE or SLA_NAMESPACE
     */
    public static boolean isSLAOrHeartbeatNamespace(String namespace) {
        // Avoid allocating regex matchers for ordinary namespaces on the lookup path.
        if (namespace.startsWith(HEARTBEAT_NAMESPACE_PREFIX)) {
            return HEARTBEAT_NAMESPACE_PATTERN.matcher(namespace).matches();
        }
        return namespace.startsWith(SLA_NAMESPACE_PREFIX) && SLA_NAMESPACE_PATTERN.matcher(namespace).matches();
    }

    public static boolean isHeartbeatNamespace(ServiceUnitId ns) {
        String namespace = ns.getNamespaceObject().toString();
        return HEARTBEAT_NAMESPACE_PATTERN.matcher(namespace).matches();
    }

    public boolean registerSLANamespace() throws PulsarServerException {
        String brokerId = pulsar.getBrokerId();
        boolean isNameSpaceRegistered = registerNamespace(getSLAMonitorNamespace(brokerId, config), false);
        if (isNameSpaceRegistered) {
            log.debug()
                    .attr("namespace", getSLAMonitorNamespace(brokerId, config))
                    .log("Added SLA Monitoring namespace name in local cache");
        } else {
            log.debug()
                    .attr("namespace", getSLAMonitorNamespace(brokerId, config))
                    .log("SLA Monitoring not owned by the broker");
        }
        return isNameSpaceRegistered;
    }

    @Override
    public void close() {
        ownershipCache.clearFencedTopicReadmissions();
        namespaceClients.forEach((cluster, client) -> {
            try {
                client.shutdown();
            } catch (PulsarClientException e) {
                log.warn()
                        .attr("cluster", cluster)
                        .exception(e)
                        .log("Error shutting down namespace client for cluster");
            }
        });
        bundleFactory.close();
    }
}
