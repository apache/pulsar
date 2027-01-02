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
package org.apache.pulsar.broker.service.scalable;

import java.util.function.Consumer;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Notification;
import org.apache.pulsar.metadata.api.extended.SessionEvent;
import org.apache.pulsar.metadata.impl.LocalMemoryMetadataStore;

/**
 * An in-memory store whose listeners miss the notifications of the changes made while it is disconnected, as
 * with ZooKeeper. The changes themselves still go through, as if another broker made them.
 */
class DisconnectableMetadataStore extends LocalMemoryMetadataStore {

    private volatile boolean disconnected;

    DisconnectableMetadataStore() throws MetadataStoreException {
        super("memory:local", MetadataStoreConfig.builder().build());
    }

    @Override
    public Runnable registerCancellableListener(Consumer<Notification> listener) {
        return super.registerCancellableListener(notification -> {
            if (!disconnected) {
                listener.accept(notification);
            }
        });
    }

    /** Register a listener that also gets what the others miss. */
    Runnable registerObserver(Consumer<Notification> observer) {
        return super.registerCancellableListener(observer);
    }

    void disconnect() {
        disconnected = true;
        receivedSessionEvent(SessionEvent.ConnectionLost);
    }

    void reconnect(SessionEvent reconnection) {
        disconnected = false;
        receivedSessionEvent(reconnection);
    }
}
