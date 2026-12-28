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
package org.apache.pulsar.common.policies.data;

import static org.assertj.core.api.Assertions.assertThat;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.pulsar.common.policies.data.TransactionInBufferStats.TransactionStatus;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class TransactionInBufferStatsTest {

    @DataProvider
    public Object[][] partitionStatusCases() {
        return new Object[][] {
                // All queries use ledger 7, the ledger of the caller's known message.
                {"Ready", 7L, "7:2", false, TransactionStatus.ONGOING},
                {"Ready", 7L, null, false, TransactionStatus.COMMITTED},
                {"Ready", 6L, null, true, TransactionStatus.ABORTED},
                {"Ready", 8L, null, false, TransactionStatus.EXPIRED_OR_TRUNCATED},
                {"Ready", 8L, null, true, TransactionStatus.EXPIRED_OR_TRUNCATED},
                {"Ready", null, "7:2", false, TransactionStatus.EXPIRED_OR_TRUNCATED},
                {"Ready", null, null, true, TransactionStatus.EXPIRED_OR_TRUNCATED},
                {"Ready", null, null, false, TransactionStatus.EXPIRED_OR_TRUNCATED},
                {"None", null, null, false, TransactionStatus.BUFFER_INITIALIZING},
                {"Initializing", 8L, null, false, TransactionStatus.BUFFER_INITIALIZING},
                {"FirstSnapshotting", 7L, null, false, TransactionStatus.BUFFER_INITIALIZING},
                {"Close", 7L, null, true, TransactionStatus.BUFFER_CLOSED},
                {"ClosedAndCleared", 7L, null, false, TransactionStatus.BUFFER_CLOSED},
                {"NoSnapshot", 7L, null, false, TransactionStatus.UNKNOWN},
                {"NoSnapshot", 8L, null, false, TransactionStatus.EXPIRED_OR_TRUNCATED},
                {"NoSnapshot", null, null, false, TransactionStatus.EXPIRED_OR_TRUNCATED},
                {"Unrecognized", 7L, null, false, TransactionStatus.UNKNOWN},
                {null, null, null, false, TransactionStatus.BROKER_UNSUPPORTED},
                {null, null, null, true, TransactionStatus.BROKER_UNSUPPORTED}
        };
    }

    @Test(dataProvider = "partitionStatusCases")
    public void testTransactionStatus(String state, Long firstLedgerId, String startPosition, boolean aborted,
                                      TransactionStatus expected) {
        TransactionInBufferStats stats = new TransactionInBufferStats();
        stats.tbState = state;
        stats.firstLedgerId = firstLedgerId;
        stats.startPosition = startPosition;
        stats.aborted = aborted;
        assertThat(stats.getTransactionStatus(7)).isEqualTo(expected);
    }

    @DataProvider
    public Object[][] negativeLedgerIdCases() {
        return new Object[][] {{null, null}, {"Initializing", 7L}, {"Ready", null}, {"Ready", 7L}};
    }

    @Test(dataProvider = "negativeLedgerIdCases", expectedExceptions = IllegalArgumentException.class)
    public void testRejectsNegativeMessageLedgerId(String state, Long firstLedgerId) {
        TransactionInBufferStats stats = new TransactionInBufferStats();
        stats.tbState = state;
        stats.firstLedgerId = firstLedgerId;
        stats.getTransactionStatus(-1);
    }

    @Test
    public void testZeroMessageLedgerId() {
        TransactionInBufferStats stats = new TransactionInBufferStats();
        stats.tbState = "Ready";
        stats.firstLedgerId = 0L;
        assertThat(stats.getTransactionStatus(0)).isEqualTo(TransactionStatus.COMMITTED);
    }

    @Test
    public void testTransactionStatusIsIgnoredInJson() throws Exception {
        ObjectMapper mapper = ObjectMapperFactory.getMapper().getObjectMapper();
        TransactionInBufferStats stats = mapper.readerFor(TransactionInBufferStats.class)
                .with(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                .readValue("{\"tbState\":\"Ready\",\"firstLedgerId\":7,\"aborted\":true,"
                        + "\"transactionStatus\":\"COMMITTED\"}");
        assertThat(stats.getTransactionStatus(7)).isEqualTo(TransactionStatus.ABORTED);
        assertThat(mapper.valueToTree(stats).has("transactionStatus")).isFalse();
    }
}
