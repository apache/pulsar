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

import java.util.Iterator;
import java.util.List;
import java.util.stream.StreamSupport;
import org.apache.bookkeeper.client.api.LedgerEntries;
import org.apache.bookkeeper.client.api.LedgerEntry;

/** A test storage response exposing a prefix of an owned BookKeeper batch, including an empty prefix. */
final class PrefixLedgerEntries implements LedgerEntries {
    private final LedgerEntries original;
    private final List<LedgerEntry> entries;
    private final Runnable onClose;

    PrefixLedgerEntries(LedgerEntries original, int count, Runnable onClose) {
        this.original = original;
        this.entries = StreamSupport.stream(original.spliterator(), false).limit(count).toList();
        this.onClose = onClose;
    }

    @Override
    public LedgerEntry getEntry(long entryId) {
        for (LedgerEntry entry : entries) {
            if (entry.getEntryId() == entryId) {
                return entry;
            }
        }
        throw new IndexOutOfBoundsException("Entry " + entryId + " is outside this response");
    }

    @Override
    public Iterator<LedgerEntry> iterator() {
        return entries.iterator();
    }

    @Override
    public void close() {
        try {
            original.close();
        } finally {
            onClose.run();
        }
    }
}
