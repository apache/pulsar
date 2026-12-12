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
package org.apache.pulsar.bookie.rackawareness;

import com.google.common.annotations.VisibleForTesting;
import java.lang.reflect.Field;
import java.net.InetAddress;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.function.Consumer;
import lombok.CustomLog;
import org.apache.bookkeeper.client.DefaultBookieAddressResolver;
import org.apache.bookkeeper.client.ITopologyAwareEnsemblePlacementPolicy;
import org.apache.bookkeeper.client.RackChangeNotifier;
import org.apache.bookkeeper.discover.RegistrationClient;
import org.apache.bookkeeper.meta.exceptions.Code;
import org.apache.bookkeeper.meta.exceptions.MetadataException;
import org.apache.bookkeeper.net.AbstractDNSToSwitchMapping;
import org.apache.bookkeeper.net.BookieId;
import org.apache.bookkeeper.net.BookieNode;
import org.apache.bookkeeper.net.BookieSocketAddress;
import org.apache.bookkeeper.proto.BookieAddressResolver;
import org.apache.bookkeeper.versioning.Versioned;
import org.apache.commons.configuration2.Configuration;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.common.policies.data.BookieInfo;
import org.apache.pulsar.common.policies.data.BookiesRackConfiguration;
import org.apache.pulsar.metadata.api.MetadataCache;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Notification;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.metadata.bookkeeper.AbstractMetadataDriver;

/**
 * It provides the mapping of bookies to its rack from zookeeper.
 *
 * <p>When the configuration doesn't pass a metadata store with {@link #METADATA_STORE_INSTANCE}, the mapping creates
 * one from the configured {@code metadataServiceUri} or {@code zkServers}. It owns that store and closes it in
 * {@link #close()}; a store that was passed in is left to its owner.
 */
@CustomLog
public class BookieRackAffinityMapping extends AbstractDNSToSwitchMapping
        implements RackChangeNotifier, AutoCloseable {

    public static final String BOOKIE_INFO_ROOT_PATH = "/bookies";
    public static final String METADATA_STORE_INSTANCE = "METADATA_STORE_INSTANCE";
    /**
     * The configuration property of a {@code Consumer<Runnable>} that receives the callback that unregisters the
     * listener of the metadata store passed with {@link #METADATA_STORE_INSTANCE}. The factory that created the
     * BookKeeper client runs it when the factory is closed, since the BookKeeper client doesn't close its DNS
     * resolver.
     */
    public static final String METADATA_STORE_LISTENER_CLEANUP = "METADATA_STORE_LISTENER_CLEANUP";

    // BookKeeper's AbstractConfiguration#getZkTimeout default.
    private static final int DEFAULT_ZK_TIMEOUT_MILLIS = 10_000;

    private MetadataCache<BookiesRackConfiguration> bookieMappingCache = null;
    private volatile ITopologyAwareEnsemblePlacementPolicy<BookieNode> rackawarePolicy = null;
    private List<BookieId> bookieAddressListLastTime = new ArrayList<>();

    private BookiesRackConfiguration racksWithHost = new BookiesRackConfiguration();
    private Map<String, BookieInfo> bookieInfoMap = new HashMap<>();
    private Runnable cancelListener;
    // The metadata store this mapping created itself, which it closes in close(); null when the store was passed in
    private MetadataStore ownedStore;
    private RegistrationClient watchedRegistrationClient;
    private RegistrationClient.RegistrationListener writableBookiesListener;

    /**
     * Whether the configuration passes in the metadata store to use, which then belongs to its creator. Otherwise
     * {@link #getMetadataStore(Configuration)} creates a new one, which the caller owns and has to close.
     */
    static boolean isMetadataStoreProvided(Configuration conf) {
        return conf.getProperty(METADATA_STORE_INSTANCE) != null;
    }

    static MetadataStore getMetadataStore(Configuration conf) throws MetadataException {
        MetadataStore store;
        Object storeProperty = conf.getProperty(METADATA_STORE_INSTANCE);
        if (storeProperty != null) {
            if (!(storeProperty instanceof MetadataStore)) {
                throw new RuntimeException(METADATA_STORE_INSTANCE + " is not an instance of MetadataStore");
            }
            store = (MetadataStore) storeProperty;
        } else {
            String metadataServiceUri = ConfigurationStringUtil.castToString(conf.getProperty("metadataServiceUri"));
            if (StringUtils.isNotBlank(metadataServiceUri)) {
                // A configuration may set only the URI, with sessionTimeoutMillis in its query string; BookKeeper's
                // own default applies then.
                int zkTimeout = conf.getInt("zkTimeout", DEFAULT_ZK_TIMEOUT_MILLIS);
                // Parsed as the BookKeeper metadata drivers parse it, so that MetadataStoreConfig parameters in the
                // query string, such as configFilePath, configure the store rather than end up in its URL.
                store = AbstractMetadataDriver.createMetadataStore(metadataServiceUri, zkTimeout);
            } else {
                String zkServers = ConfigurationStringUtil.castToString(conf.getProperty("zkServers"));
                if (StringUtils.isBlank(zkServers)) {
                    String errorMsg = String.format("Neither %s configuration set in the BK client configuration nor "
                            + "metadataServiceUri/zkServers set in bk server configuration", METADATA_STORE_INSTANCE);
                    throw new RuntimeException(errorMsg);
                }
                try {
                    int zkTimeout = Integer.parseInt((String) conf.getProperty("zkTimeout"));
                    store = MetadataStoreExtended.create(zkServers,
                            MetadataStoreConfig.builder()
                                    .metadataStoreName(MetadataStoreConfig.METADATA_STORE)
                                    .sessionTimeoutMillis(zkTimeout)
                                    .build());
                } catch (MetadataStoreException e) {
                    throw new MetadataException(Code.METADATA_SERVICE_ERROR, e);
                }
            }
        }
        return store;
    }

    @Override
    @SuppressWarnings("unchecked")
    public synchronized void setConf(Configuration conf) {
        super.setConf(conf);
        MetadataStore store;
        try {
            store = getMetadataStore(conf);
        } catch (MetadataException e) {
            throw new RuntimeException(METADATA_STORE_INSTANCE + " failed to init BookieId list: " + e.getMessage(), e);
        }

        // A mapping that is configured again releases what the previous configuration set up.
        close();
        if (!isMetadataStoreProvided(conf)) {
            ownedStore = store;
        }

        boolean initialized = false;
        try {
            bookieMappingCache = store.getMetadataCache(BookiesRackConfiguration.class);
            cancelListener = store.registerCancellableListener(this::handleUpdates);
            if (conf.getProperty(METADATA_STORE_LISTENER_CLEANUP) instanceof Consumer<?> listenerCleanup) {
                ((Consumer<Runnable>) listenerCleanup).accept(cancelListener);
            }

            var racksWithHost = bookieMappingCache.get(BOOKIE_INFO_ROOT_PATH)
                    .thenApply(optRes -> optRes.orElseGet(BookiesRackConfiguration::new))
                    .get();

            for (var bookieMapping : racksWithHost.values()) {
                for (String address : bookieMapping.keySet()) {
                    bookieAddressListLastTime.add(BookieId.parse(address));
                }
                log.debug()
                        .attr("bookieAddressListLastTime", bookieAddressListLastTime)
                        .log("BookieRackAffinityMapping init, bookieAddressListLastTime");
            }
            updateRacksWithHost(racksWithHost);
            watchAvailableBookies();
            initialized = true;
        } catch (ExecutionException | InterruptedException e) {
            log.error().exception(e).log("Failed to update rack info");
            throw new RuntimeException(e);
        } finally {
            if (!initialized) {
                // The placement policy drops a mapping whose configuration fails, so nothing would close it later.
                // Any failure releases what this call set up, including unchecked ones such as a malformed bookie
                // address in the rack configuration.
                close();
                bookieAddressListLastTime.clear();
            }
        }
    }

    /**
     * Stop listening for rack and bookie changes, and close the metadata store if this mapping created it. The
     * mapping can't be used to resolve racks again until it is configured again.
     */
    @Override
    public synchronized void close() {
        if (cancelListener != null) {
            cancelListener.run();
            cancelListener = null;
        }
        if (watchedRegistrationClient != null) {
            watchedRegistrationClient.unwatchWritableBookies(writableBookiesListener);
            watchedRegistrationClient = null;
            writableBookiesListener = null;
        }
        MetadataStore store = ownedStore;
        ownedStore = null;
        if (store != null) {
            try {
                store.close();
            } catch (Exception e) {
                log.warn().exception(e).log("Failed to close the metadata store of the bookie rack affinity mapping");
            }
        }
    }

    private void watchAvailableBookies() {
        BookieAddressResolver bookieAddressResolver = getBookieAddressResolver();
        if (bookieAddressResolver instanceof DefaultBookieAddressResolver) {
            try {
                Field field = DefaultBookieAddressResolver.class.getDeclaredField("registrationClient");
                field.setAccessible(true);
                RegistrationClient registrationClient = (RegistrationClient) field.get(bookieAddressResolver);
                RegistrationClient.RegistrationListener listener = this::onWritableBookiesChanged;
                registrationClient.watchWritableBookies(listener);
                watchedRegistrationClient = registrationClient;
                writableBookiesListener = listener;
            } catch (NoSuchFieldException | IllegalAccessException e) {
                log.error().exception(e).log("Failed watch available bookies");
            }
        }
    }

    @VisibleForTesting
    synchronized MetadataStore getOwnedStore() {
        return ownedStore;
    }

    private void onWritableBookiesChanged(Versioned<Set<BookieId>> writableBookies) {
        bookieMappingCache.get(BOOKIE_INFO_ROOT_PATH)
                .thenApply(optRes -> optRes.orElseGet(BookiesRackConfiguration::new))
                .thenApply(this::processRackUpdate)
                .exceptionally(ex -> {
                    log.error().exception(ex).log("Failed to update rack info");
                    return null;
                });
    }

    private Void processRackUpdate(BookiesRackConfiguration racks) {
        ArrayList<BookieId> bookieIdSet;
        synchronized (this) {
            updateRacksWithHost(racks);
            bookieIdSet = new ArrayList<>(bookieAddressListLastTime);
        }
        // Notify ensemble placement policy after rack info is updated to ensure consistent state.
        rackChangeListenerCallback(bookieIdSet);
        return null;
    }

    private synchronized void updateRacksWithHost(BookiesRackConfiguration racks) {
        // In config z-node, the bookies are added in the `ip:port` notation, while BK will ask
        // for just the IP/hostname when trying to get the rack for a bookie.
        // To work around this issue, we insert in the map the bookie ip/hostname with same rack-info
        BookiesRackConfiguration newRacksWithHost = new BookiesRackConfiguration();
        Map<String, BookieInfo> newBookieInfoMap = new HashMap<>();
        racks.forEach((group, bookies) ->
                bookies.forEach((addr, bi) -> {
                    try {
                        BookieId bookieId = BookieId.parse(addr);
                        BookieAddressResolver addressResolver = getBookieAddressResolver();
                        if (addressResolver == null) {
                            log.warn("Bookie address resolver not yet initialized, skipping resolution");
                        } else {
                            BookieSocketAddress bsa = addressResolver.resolve(bookieId);
                            newRacksWithHost.updateBookie(group, bsa.toString(), bi);

                            String hostname = bsa.getSocketAddress().getHostName();
                            newBookieInfoMap.put(hostname, bi);

                            InetAddress address = bsa.getSocketAddress().getAddress();
                            if (null != address) {
                                String hostIp = address.getHostAddress();
                                if (null != hostIp) {
                                    newBookieInfoMap.put(hostIp, bi);
                                }
                            } else {
                                log.info().attr("address", addr).log("Network address for is unresolvable yet");
                            }
                        }
                    } catch (BookieAddressResolver.BookieIdNotResolvedException e) {
                        log.info()
                                .attr("address", addr)
                                .exceptionMessage(e)
                                .log("Network address is unresolvable yet");
                    }
                })
        );
        racksWithHost = newRacksWithHost;
        bookieInfoMap = newBookieInfoMap;
    }

    @Override
    public synchronized List<String> resolve(List<String> bookieAddressList) {
        List<String> racks = new ArrayList<>(bookieAddressList.size());
        for (String bookieAddress : bookieAddressList) {
            racks.add(getRack(bookieAddress));
        }
        return racks;
    }

    private String getRack(String bookieAddress) {
        BookieInfo bi = bookieInfoMap.get(bookieAddress);
        if (bi == null) {
            bi = racksWithHost.getBookie(bookieAddress).orElse(null);
        }

        if (bi != null
                && !StringUtils.isEmpty(bi.getRack())
                && !bi.getRack().trim().equals("/")) {
            String rack = bi.getRack();
            if (!rack.startsWith("/")) {
                rack = "/" + rack;
            }
            return rack;
        } else {
            // since different placement policy will have different default rack,
            // don't be smart here and just return null
            return null;
        }
    }

    @Override
    public String toString() {
        return "zk based bookie rack affinity mapping";
    }

    @Override
    public void reloadCachedMappings() {
        // no-op
    }

    private void handleUpdates(Notification n) {
        if (!n.getPath().equals(BOOKIE_INFO_ROOT_PATH)) {
            return;
        }

        bookieMappingCache.get(BOOKIE_INFO_ROOT_PATH)
                .thenAccept(optVal -> {
                    Set<BookieId> bookieIdSet = new HashSet<>();
                    synchronized (this) {
                        log.info()
                                .attr("updated", optVal)
                                .log("Bookie rack info updated to . Notifying rackaware policy");
                        this.updateRacksWithHost(optVal.orElseGet(BookiesRackConfiguration::new));
                        List<BookieId> bookieAddressList = new ArrayList<>();
                        for (Map<String, BookieInfo> bookieMapping : optVal.map(Map::values).orElse(
                                Collections.emptyList())) {
                            for (String addr : bookieMapping.keySet()) {
                                bookieAddressList.add(BookieId.parse(addr));
                            }
                        }
                        log.debug()
                                .attr("update", bookieAddressListLastTime)
                                .attr("bookieAddressList", bookieAddressList)
                                .log("Bookies with rack update from to");
                        bookieIdSet.addAll(bookieAddressList);
                        bookieIdSet.addAll(bookieAddressListLastTime);
                        bookieAddressListLastTime = bookieAddressList;
                    }
                    rackChangeListenerCallback(bookieIdSet);
                });
    }

    private void rackChangeListenerCallback(Collection<BookieId> bookieIdSet) {
        if (rackawarePolicy != null) {
            rackawarePolicy.onBookieRackChange(new ArrayList<>(bookieIdSet));
        }
    }

    @Override
    public void registerRackChangeListener(ITopologyAwareEnsemblePlacementPolicy<BookieNode> rackawarePolicy) {
        this.rackawarePolicy = rackawarePolicy;
    }
}
