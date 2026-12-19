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
package org.apache.pulsar.testclient;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import org.apache.pulsar.proxy.socket.client.PerformanceClient;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;
import picocli.CommandLine;

public class TestDurationConverterTest {

    private static final String MAX_DURATION = String.valueOf((Long.MAX_VALUE / 2) / 1_000_000_000L);
    // Overflows 'testTime * 1000' (negative delay in PerformanceReader) and 'testTime * 1e9' (saturated deadline)
    private static final String TOO_LARGE_DURATION = "9223372036854776";

    @DataProvider(name = "commands")
    public Object[][] commands() {
        return new Object[][]{
                {"reader", new PerformanceReader(), new String[]{"my-topic"}},
                {"producer", new PerformanceProducer(), new String[]{"my-topic"}},
                {"consumer", new PerformanceConsumer(), new String[]{"my-topic"}},
                {"transaction", new PerformanceTransaction(), new String[]{"--topics-c", "c", "--topics-p", "p"}},
                {"managed-ledger", new ManagedLedgerWriter(), new String[]{}},
                {"websocket-producer", new PerformanceClient(), new String[]{"ws://localhost:8080/ws/v2/producer/x"}},
        };
    }

    private static long parseTestTime(Object command, String[] positional, String testDuration) throws Exception {
        String[] args = new String[positional.length + 2];
        args[0] = "--test-duration";
        args[1] = testDuration;
        System.arraycopy(positional, 0, args, 2, positional.length);
        new CommandLine(command).parseArgs(args);
        return (long) command.getClass().getField("testTime").get(command);
    }

    @Test(dataProvider = "commands")
    public void testRejectsDurationThatOverflowsDeadline(String name, Object command, String[] positional) {
        CommandLine.ParameterException e = expectThrows(CommandLine.ParameterException.class,
                () -> parseTestTime(command, positional, TOO_LARGE_DURATION));
        assertTrue(e.getMessage().contains("--test-duration"), name + ": " + e.getMessage());
        assertTrue(e.getMessage().contains(MAX_DURATION), name + ": " + e.getMessage());
    }

    @Test(dataProvider = "commands")
    public void testAcceptsDurationsThatFit(String name, Object command, String[] positional) throws Exception {
        long maxSeconds = parseTestTime(command, positional, MAX_DURATION);
        assertEquals(maxSeconds, Long.parseLong(MAX_DURATION), name);
        // the deadline 'System.nanoTime() + testTime * 1e9' must not overflow for any realistic nanoTime() value
        assertTrue(Long.MAX_VALUE / 2 + (long) (maxSeconds * 1e9) > 0, name);
        assertEquals(parseTestTime(command, positional, "60"), 60L, name);
        // <= 0 means "run until stopped"
        assertEquals(parseTestTime(command, positional, "0"), 0L, name);
        assertEquals(parseTestTime(command, positional, "-1"), -1L, name);
    }

    @Test
    public void testRejectsNonNumericDuration() {
        CommandLine.ParameterException e = expectThrows(CommandLine.ParameterException.class,
                () -> parseTestTime(new PerformanceReader(), new String[]{"my-topic"}, "abc"));
        assertTrue(e.getMessage().contains("--test-duration"), e.getMessage());
    }
}
