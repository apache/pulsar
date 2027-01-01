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

package org.apache.pulsar.broker.loadbalance.extensions.channel;

import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitState.StorageType.MetadataStore;
import com.google.common.annotations.VisibleForTesting;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;
import lombok.CustomLog;
import lombok.NonNull;
import org.apache.pulsar.broker.MetadataSessionExpiredPolicy;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.MetadataStoreTableView;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.metadata.tableview.impl.MetadataStoreTableViewImpl;

@CustomLog
public class ServiceUnitStateMetadataStoreTableViewImpl extends ServiceUnitStateTableViewBase {
    public static final String PATH_PREFIX = "/service_unit_state";
    private static final String VALID_PATH_REG_EX = "^\\/service_unit_state\\/.*\\/0x[0-9a-fA-F]{8}_0x[0-9a-fA-F]{8}$";
    private static final Pattern VALID_PATH_PATTERN;

    static {
        try {
            VALID_PATH_PATTERN = Pattern.compile(VALID_PATH_REG_EX);
        } catch (PatternSyntaxException error) {
            log.error().attr("expression", VALID_PATH_REG_EX).exception(error).log("Invalid regular expression");
            throw new IllegalArgumentException(error);
        }
    }
    private ServiceUnitStateDataConflictResolver conflictResolver;
    private volatile MetadataStoreTableView<ServiceUnitStateData> tableview;

    @Override
    public void start(PulsarService pulsar,
                      BiConsumer<String, ServiceUnitStateData> tailItemListener,
                      BiConsumer<String, ServiceUnitStateData> existingItemListener,
                      BiConsumer<String, ServiceUnitStateData> outdatedItemListeners)
            throws MetadataStoreException {
        init(pulsar);
        conflictResolver = new ServiceUnitStateDataConflictResolver();
        conflictResolver.setStorageType(MetadataStore);
        if (!(pulsar.getLocalMetadataStore() instanceof MetadataStoreExtended)
            && !MetadataSessionExpiredPolicy.shutdown.equals(pulsar.getConfig().getZookeeperSessionExpiredPolicy())) {
            String errorMsg = String.format("Your current metadata store [%s] does not support the registration of "
                    + "session event listeners. Please set \"zookeeperSessionExpiredPolicy\" to \"shutdown\";"
                    + " otherwise, you will encounter the issue that messages lost because of conflicted topic loading",
                    pulsar.getLocalMetadataStore().getClass().getName());
            log.warn(errorMsg);
        }
        tableview = new MetadataStoreTableViewImpl<>(ServiceUnitStateData.class,
                pulsar.getBrokerId(),
                pulsar.getLocalMetadataStore(),
                PATH_PREFIX,
                this::resolveConflict,
                this::validateServiceUnitPath,
                List.of(this::updateOwnedServiceUnits, tailItemListener),
                List.of(this::updateOwnedServiceUnits, existingItemListener),
                List.of(this::invalidateOwnedServiceUnits, outdatedItemListeners),
                true,
                TimeUnit.SECONDS.toMillis(pulsar.getConfiguration().getMetadataStoreOperationTimeoutSeconds()),
                t -> handleTableViewShutDownEvent(t)
        );
        tableview.start();

    }

    protected void handleTableViewShutDownEvent(Throwable throwable) {
        log.error("The component of load-balance, which named metadata store table view has shutdown. This Broker can"
                + " not work anymore, start tp shutdow,");
        pulsar.shutdownNow();
    }

    protected boolean resolveConflict(ServiceUnitStateData prev, ServiceUnitStateData cur) {
        return !conflictResolver.shouldKeepLeft(prev, cur);
    }


    protected boolean validateServiceUnitPath(String path) {
        try {
            var matcher = VALID_PATH_PATTERN.matcher(path);
            return matcher.matches();
        } catch (Exception e) {
            return false;
        }
    }


    @VisibleForTesting
    void setTableView(MetadataStoreTableView<ServiceUnitStateData> tableview) {
        this.tableview = tableview;
    }

    @Override
    public void close() throws IOException {
        var view = this.tableview;
        if (view != null) {
            view.close();
            this.tableview = null;
            log.info("Successfully closed the channel tableview.");
        }
    }

    @Override
    public ServiceUnitStateData get(String key) {
        var view = this.tableview;
        if (view == null) {
            throw new IllegalStateException(INVALID_STATE_ERROR_MSG);
        }
        return view.get(key);
    }

    @Override
    public CompletableFuture<ServiceUnitStateData> getLatestAsync(String key, Duration timeout) {
        if (tableview == null) {
            return CompletableFuture.failedFuture(new IllegalStateException(INVALID_STATE_ERROR_MSG));
        }
        // Reads the store, because the tableview and its cache only change with the store's notifications.
        var store = pulsar.getLocalMetadataStore();
        String path = PATH_PREFIX + "/" + key;
        return store.sync(path)
                .thenCompose(__ -> store.get(path))
                .thenApply(result -> result.map(this::deserialize).orElse(null))
                .orTimeout(timeout.toMillis(), TimeUnit.MILLISECONDS);
    }

    private ServiceUnitStateData deserialize(GetResult result) {
        try {
            return ObjectMapperFactory.getMapper().reader().readValue(result.getValue(), ServiceUnitStateData.class);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public CompletableFuture<Void> put(String key, @NonNull ServiceUnitStateData value) {
        var view = this.tableview;
        if (view == null) {
            return CompletableFuture.failedFuture(new IllegalStateException(INVALID_STATE_ERROR_MSG));
        }
        return view.put(key, value).exceptionally(e -> {
            if (e.getCause() instanceof MetadataStoreTableView.ConflictException) {
                return null;
            }
            throw FutureUtil.wrapToCompletionException(e);
        });
    }

    @Override
    public void flush(long waitDurationInMillis) {
        // no-op
    }

    @Override
    public boolean isMetadataStoreBased() {
        return true;
    }

    @Override
    public CompletableFuture<Void> delete(String key) {
        var view = this.tableview;
        if (view == null) {
            return CompletableFuture.failedFuture(new IllegalStateException(INVALID_STATE_ERROR_MSG));
        }
        return view.delete(key).exceptionally(e -> {
            if (e.getCause() instanceof MetadataStoreException.NotFoundException) {
                return null;
            }
            throw FutureUtil.wrapToCompletionException(e);
        });
    }

    @Override
    public Set<Map.Entry<String, ServiceUnitStateData>> entrySet() {
        var view = this.tableview;
        if (view == null) {
            throw new IllegalStateException(INVALID_STATE_ERROR_MSG);
        }
        return view.entrySet();
    }
}
