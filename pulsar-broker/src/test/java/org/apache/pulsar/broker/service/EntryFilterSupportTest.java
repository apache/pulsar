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

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.service.plugin.EntryFilter;
import org.apache.pulsar.broker.service.plugin.EntryFilterProvider;
import org.awaitility.Awaitility;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class EntryFilterSupportTest {

    @Test(timeOut = 30000)
    public void testConcurrentRefreshesPublishTheNewestResolution() throws Exception {
        final EntryFilter brokerFilter = mock(EntryFilter.class);
        final EntryFilter topicFilter = mock(EntryFilter.class);
        final List<EntryFilter> brokerFilters = List.of(brokerFilter);
        final List<EntryFilter> topicFilters = List.of(topicFilter);

        final ServiceConfiguration conf = new ServiceConfiguration();
        conf.setAllowOverrideEntryFilters(true);
        final PulsarService pulsar = mock(PulsarService.class);
        when(pulsar.getConfiguration()).thenReturn(conf);
        final EntryFilterProvider provider = mock(EntryFilterProvider.class);
        when(provider.getBrokerEntryFilters()).thenReturn(brokerFilters);
        final BrokerService brokerService = mock(BrokerService.class);
        when(brokerService.pulsar()).thenReturn(pulsar);
        when(brokerService.getEntryFilterProvider()).thenReturn(provider);

        // The first read of the topic entry filters after the construction blocks, so that refresh A stays parked
        // between reading allowOverrideEntryFilters (true) and publishing its result.
        final AtomicInteger topicReads = new AtomicInteger();
        final CountDownLatch firstReadReached = new CountDownLatch(1);
        final CompletableFuture<Void> releaseFirstRead = new CompletableFuture<>();
        final Topic topic = mock(Topic.class);
        when(topic.getBrokerService()).thenReturn(brokerService);
        when(topic.getEntryFilters()).thenAnswer(invocation -> {
            if (topicReads.incrementAndGet() == 2) {
                firstReadReached.countDown();
                releaseFirstRead.get(20, TimeUnit.SECONDS);
            }
            return topicFilters;
        });
        final Subscription subscription = mock(Subscription.class);
        when(subscription.getTopic()).thenReturn(topic);

        final EntryFilterSupport support = new EntryFilterSupport(subscription);
        // The construction resolved the topic entry filters.
        assertSame(support.entryFilters, topicFilters);
        assertTrue(support.hasFilter);

        final Thread refreshA = new Thread(support::refreshEntryFilters);
        refreshA.start();
        assertTrue(firstReadReached.await(10, TimeUnit.SECONDS));

        // Refresh B starts after the configuration changed, and has to be the last one to publish.
        conf.setAllowOverrideEntryFilters(false);
        final Thread refreshB = new Thread(support::refreshEntryFilters);
        refreshB.start();
        Awaitility.await().until(() -> refreshB.getState() == Thread.State.BLOCKED
                || refreshB.getState() == Thread.State.TERMINATED);

        releaseFirstRead.complete(null);
        refreshA.join(10000);
        refreshB.join(10000);
        assertFalse(refreshA.isAlive());
        assertFalse(refreshB.isAlive());

        assertSame(support.entryFilters, brokerFilters);
        assertEquals(support.entryFilters.size(), 1);
        assertTrue(support.hasFilter);
    }
}
