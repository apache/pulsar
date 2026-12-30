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
package org.apache.bookkeeper.mledger.impl;

import org.apache.bookkeeper.mledger.Position;

public final class ImmutablePositionImpl implements Position {
    private final long ledgerId;
    private final long entryId;
    private final boolean acknowledgedLedgerBoundary;

    public ImmutablePositionImpl(long ledgerId, long entryId) {
        this(ledgerId, entryId, false);
    }

    ImmutablePositionImpl(long ledgerId, long entryId, boolean acknowledgedLedgerBoundary) {
        this.acknowledgedLedgerBoundary = acknowledgedLedgerBoundary;
        this.ledgerId = ledgerId;
        this.entryId = entryId;
    }

    public ImmutablePositionImpl(Position other) {
        this(other.getLedgerId(), other.getEntryId(), other.isAcknowledgedLedgerBoundary());
    }

    @Override
    public boolean isAcknowledgedLedgerBoundary() {
        return acknowledgedLedgerBoundary;
    }

    public long getLedgerId() {
        return ledgerId;
    }

    public long getEntryId() {
        return entryId;
    }

    /**
     * String representation of virtual cursor - LedgerId:EntryId.
     */
    @Override
    public String toString() {
        return ledgerId + ":" + entryId;
    }

    @Override
    public int hashCode() {
        return hashCodeForPosition();
    }

    @Override
    public boolean equals(Object obj) {
        return obj instanceof Position && compareTo((Position) obj) == 0;
    }
}
