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
package org.apache.pulsar.broker.service;

import java.util.List;
import java.util.function.BooleanSupplier;
import org.apache.bookkeeper.mledger.Position;

/**
 * A {@link RedeliveryTracker} whose tracking can be switched on and off while it is in use, for example when
 * {@code subscriptionRedeliveryTrackerEnabled} is changed through the dynamic configuration.
 *
 * <p>While tracking is disabled no redelivery is counted and every count reads as 0. Removals and
 * {@link #clear()} are always applied to the underlying tracker so that entries recorded before tracking was
 * disabled are released when the messages are acknowledged.
 */
public class SwitchableRedeliveryTracker implements RedeliveryTracker {

    private final RedeliveryTracker delegate;
    private final BooleanSupplier enabled;

    public SwitchableRedeliveryTracker(RedeliveryTracker delegate, BooleanSupplier enabled) {
        this.delegate = delegate;
        this.enabled = enabled;
    }

    @Override
    public int incrementAndGetRedeliveryCount(Position position) {
        return enabled.getAsBoolean() ? delegate.incrementAndGetRedeliveryCount(position) : 0;
    }

    @Override
    public int getRedeliveryCount(long ledgerId, long entryId) {
        return enabled.getAsBoolean() ? delegate.getRedeliveryCount(ledgerId, entryId) : 0;
    }

    @Override
    public void remove(Position position) {
        delegate.remove(position);
    }

    @Override
    public void removeBatch(List<Position> positions) {
        delegate.removeBatch(positions);
    }

    @Override
    public void clear() {
        delegate.clear();
    }
}
