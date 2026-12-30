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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import java.time.Clock;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.persistent.PersistentMessageExpiryMonitor;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Test class to demonstrate bugs in PersistentMessageExpiryMonitor using mocks.
 */
public class PersistentMessageExpiryMonitorMockTest {

    private PersistentTopic mockTopic;
    private ManagedCursor mockCursor;
    private ManagedLedger mockManagedLedger;
    private BrokerService mockBrokerService;

    @BeforeMethod
    public void setup() {
        mockTopic = mock(PersistentTopic.class);
        mockCursor = mock(ManagedCursor.class);
        mockManagedLedger = mock(ManagedLedger.class);
        mockBrokerService = mock(BrokerService.class);

        when(mockBrokerService.getClock()).thenReturn(Clock.systemUTC());
        when(mockTopic.getName()).thenReturn("test-topic");
        when(mockTopic.getBrokerService()).thenReturn(mockBrokerService);
        when(mockCursor.getName()).thenReturn("test-cursor");
        when(mockCursor.getManagedLedger()).thenReturn(mockManagedLedger);

        PulsarService mockPulsarService = mock(PulsarService.class);
        ServiceConfiguration config = new ServiceConfiguration();
        when(mockBrokerService.pulsar()).thenReturn(mockPulsarService);
        when(mockPulsarService.getConfig()).thenReturn(config);
    }

    @DataProvider
    public Object[][] ttlBoundary() {
        return new Object[][] {{0, false}, {1, true}};
    }

    @Test(dataProvider = "ttlBoundary")
    public void testLedgerAndEntryExpireAtTheSameCutoff(int millisPastTtl, boolean expired) throws Exception {
        int ttlSeconds = 1;
        long timestamp = 10_000;
        Clock clock = mock(Clock.class);
        when(clock.millis()).thenReturn(timestamp + TimeUnit.SECONDS.toMillis(ttlSeconds) + millisPastTtl);
        when(mockBrokerService.getClock()).thenReturn(clock);

        Position before = PositionFactory.create(2, -1);
        Position last = PositionFactory.create(2, 0);
        when(mockCursor.getMarkDeletedPosition()).thenReturn(before);
        when(mockManagedLedger.getNextValidPosition(before)).thenReturn(last);
        when(mockManagedLedger.getLastConfirmedEntry()).thenReturn(last);
        NavigableMap<Long, ManagedLedgerInfo.LedgerInfo> ledgers = new TreeMap<>();
        ledgers.put(2L, new ManagedLedgerInfo.LedgerInfo().setLedgerId(2).setEntries(1).setTimestamp(timestamp));
        when(mockManagedLedger.getLedgersInfo()).thenReturn(ledgers);
        Entry entry = mock(Entry.class);
        when(entry.getEntryTimestamp()).thenReturn(timestamp);
        doAnswer(call -> {
            Predicate<Entry> matches = call.getArgument(1);
            assertEquals(matches.test(entry), expired);
            AsyncCallbacks.FindEntryCallback callback = call.getArgument(4);
            callback.findEntryComplete(null, call.getArgument(5));
            return null;
        }).when(mockCursor).asyncFindNewestMatching(any(), any(), any(), any(), any(), any(), anyBoolean());

        PersistentMessageExpiryMonitor monitor = new PersistentMessageExpiryMonitor(mockTopic, "sub", mockCursor, null);
        assertTrue(monitor.expireMessages(ttlSeconds));
        verify(entry).getEntryTimestamp();
        verify(mockCursor, times(expired ? 1 : 0)).asyncMarkDelete(eq(last), isNull(), any(), any());
        verify(clock).millis();
    }

    @Test
    public void testExpireByPositionRejectsOverlappingChecks() {
        ManagedLedgerImpl ledger = mock(ManagedLedgerImpl.class);
        Position first = PositionFactory.create(2, 0);
        Position last = PositionFactory.create(2, 1);
        when(mockCursor.getManagedLedger()).thenReturn(ledger);
        when(mockCursor.getMarkDeletedPosition()).thenReturn(PositionFactory.create(2, -1));
        when(ledger.getOptionalLedgerInfo(2L))
                .thenReturn(Optional.of(new ManagedLedgerInfo.LedgerInfo().setLedgerId(2).setEntries(0)));
        when(ledger.getLastConfirmedEntry()).thenReturn(last);
        when(mockTopic.getLastPosition()).thenReturn(last);
        PersistentMessageExpiryMonitor monitor = new PersistentMessageExpiryMonitor(mockTopic, "sub", mockCursor, null);

        assertThat(monitor.expireMessages(first)).isTrue();
        ArgumentCaptor<AsyncCallbacks.MarkDeleteCallback> callback = ArgumentCaptor.captor();
        ArgumentCaptor<Object> context = ArgumentCaptor.captor();
        verify(mockCursor).asyncMarkDelete(eq(first), isNull(), callback.capture(), context.capture());

        // The cursor has advanced in memory, but the first mark-delete is still pending.
        when(mockCursor.getMarkDeletedPosition()).thenReturn(first);
        assertThat(monitor.expireMessages(last)).as("overlapping position expiry").isFalse();
        assertThat(monitor.expireMessages(first)).as("already marked position").isFalse();
        assertThat(monitor.expireMessages(1)).as("overlapping TTL expiry").isFalse();

        callback.getValue().markDeleteComplete(context.getValue());
        assertThat(monitor.expireMessages(last)).isTrue();
        verify(mockCursor).asyncMarkDelete(eq(last), isNull(), callback.capture(), context.capture());
        callback.getValue().markDeleteFailed(new ManagedLedgerException("Failed to persist position"),
                context.getValue());
        assertThat(monitor.isExpirationCheckInProgress()).isFalse();
    }

    /**
     * Ensure that mark delete short circuit resets expirationCheckInProgress flag.
     */
    @Test
    public void testExpireMessagesWithMarkDeleteShortCircuitResetsExpirationCheckInProgressFlag() throws Exception {
        // Setup: Create a scenario where mark delete position is already ahead
        Position markDeletedPosition = PositionFactory.create(2, 100);
        Position positionToExpire = PositionFactory.create(2, 50);  // Earlier than markDeletedPosition

        when(mockCursor.getMarkDeletedPosition()).thenReturn(markDeletedPosition);
        when(mockCursor.getManagedLedger()).thenReturn(mockManagedLedger);

        // Mock the asyncFindNewestMatching call to return positionToExpire
        doAnswer(invocation -> {
            AsyncCallbacks.FindEntryCallback callback = invocation.getArgument(4);
            Object ctx = invocation.getArgument(5);
            callback.findEntryComplete(positionToExpire, ctx);
            return null;
        }).when(mockCursor).asyncFindNewestMatching(
                any(ManagedCursor.FindPositionConstraint.class),
                any(),  // Predicate<Entry>
                any(),  // startPosition
                any(),  // endPosition
                any(AsyncCallbacks.FindEntryCallback.class),
                any(),  // ctx
                anyBoolean()  // isFindFromLedger
        );

        // Setup ledger info with expired ledger
        NavigableMap<Long, ManagedLedgerInfo.LedgerInfo> ledgerInfo = new TreeMap<>();
        ManagedLedgerInfo.LedgerInfo expiredLedger =
            new ManagedLedgerInfo.LedgerInfo()
                .setLedgerId(2)
                .setEntries(60)
                .setTimestamp(System.currentTimeMillis() - TimeUnit.SECONDS.toMillis(10));  // 10 seconds old
        ledgerInfo.put(2L, expiredLedger);

        when(mockManagedLedger.getLedgersInfo()).thenReturn(ledgerInfo);
        when(mockManagedLedger.getLastConfirmedEntry()).thenReturn(PositionFactory.create(2, 200));

        PersistentMessageExpiryMonitor monitor =
                new PersistentMessageExpiryMonitor(mockTopic, "test-subscription", mockCursor, null);

        // First call should return true
        boolean firstCallResult = monitor.expireMessages(5);
        assertTrue(firstCallResult, "First expireMessages call should return true");

        // Second call should return true since false would be returned if expirationCheckInProgress was not reset
        boolean secondCallResult = monitor.expireMessages(5);
        assertTrue(secondCallResult, "Second expireMessages call should also return true");

        // All subsequent calls will also return true
        boolean thirdCallResult = monitor.expireMessages(5);
        assertTrue(thirdCallResult, "Third expireMessages call should also return true");
    }
}
