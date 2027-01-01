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

import static org.apache.bookkeeper.mledger.util.ManagedLedgerTestUtil.defaultConfig;
import static org.assertj.core.api.Assertions.assertThat;
import java.util.List;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class ManagedLedgerBatchReadTest extends MockedBookKeeperTestCase {
    @DataProvider
    public Object[] readCounts() {
        return new Object[]{1, 2};
    }

    @Test(dataProvider = "readCounts", timeOut = 30000)
    public void testMockBookKeeperReadDelay(int count) throws Exception {
        factory.getEntryCacheManager().updateCacheSizeAndThreshold(0);
        ManagedLedgerConfig config = defaultConfig();
        @Cleanup
        ManagedLedger ledger = factory.open("read-delay", config);
        ManagedCursor cursor = ledger.openCursor("cursor");
        ledger.addEntry(new byte[]{1});
        ledger.addEntry(new byte[]{2});

        long delayMillis = 250;
        bkc.setDefaultReadEntriesDelayMillis(delayMillis);
        long start = System.nanoTime();
        List<Entry> entries = cursor.readEntries(count);
        try {
            long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            assertThat(entries).hasSize(count);
            assertThat(elapsedMillis).as("Mock BookKeeper read delay in ms (count=%d)", count)
                    .isGreaterThanOrEqualTo(delayMillis);
        } finally {
            entries.forEach(Entry::release);
        }
    }
}
