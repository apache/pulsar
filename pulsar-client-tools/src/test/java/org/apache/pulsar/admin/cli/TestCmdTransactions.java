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
package org.apache.pulsar.admin.cli;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.PrintWriter;
import java.io.StringWriter;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.Transactions;
import org.apache.pulsar.common.stats.PositionInPendingAckStats;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class TestCmdTransactions {

    private static final ObjectMapper MAPPER = ObjectMapperFactory.create();

    private Transactions transactions;
    private CmdTransactions cmdTransactions;
    private StringWriter output;

    @BeforeMethod
    public void setup() {
        PulsarAdmin pulsarAdmin = mock(PulsarAdmin.class);
        transactions = mock(Transactions.class);
        when(pulsarAdmin.transactions()).thenReturn(transactions);
        cmdTransactions = new CmdTransactions(() -> pulsarAdmin);
        output = new StringWriter();
        cmdTransactions.getCommander().setOut(new PrintWriter(output, true));
    }

    @Test
    public void testPositionStatsInPendingAckPrintsStatsWithBatchIndex() throws Exception {
        String topic = "persistent://public/default/test";
        String subName = "sub";
        long ledgerId = 1L;
        long entryId = 2L;
        int batchIndex = 1;
        PositionInPendingAckStats expected = new PositionInPendingAckStats(PositionInPendingAckStats.State.PendingAck);
        when(transactions.getPositionStatsInPendingAck(topic, subName, ledgerId, entryId, batchIndex))
                .thenReturn(expected);

        assertTrue(cmdTransactions.run(new String[] {
                "position-stats-in-pending-ack",
                "-t", topic,
                "-s", subName,
                "-l", String.valueOf(ledgerId),
                "-e", String.valueOf(entryId),
                "-b", String.valueOf(batchIndex)
        }));

        verify(transactions).getPositionStatsInPendingAck(topic, subName, ledgerId, entryId, batchIndex);
        PositionInPendingAckStats actual = MAPPER.readValue(output.toString(), PositionInPendingAckStats.class);
        assertEquals(actual, expected);
    }

    @Test
    public void testPositionStatsInPendingAckPrintsStatsWithoutBatchIndex() throws Exception {
        String topic = "persistent://public/default/test";
        String subName = "sub";
        long ledgerId = 1L;
        long entryId = 2L;
        PositionInPendingAckStats expected = new PositionInPendingAckStats(PositionInPendingAckStats.State.MarkDelete);
        when(transactions.getPositionStatsInPendingAck(topic, subName, ledgerId, entryId, null))
                .thenReturn(expected);

        assertTrue(cmdTransactions.run(new String[] {
                "position-stats-in-pending-ack",
                "-t", topic,
                "-s", subName,
                "-l", String.valueOf(ledgerId),
                "-e", String.valueOf(entryId)
        }));

        verify(transactions).getPositionStatsInPendingAck(topic, subName, ledgerId, entryId, null);
        PositionInPendingAckStats actual = MAPPER.readValue(output.toString(), PositionInPendingAckStats.class);
        assertEquals(actual, expected);
    }
}
