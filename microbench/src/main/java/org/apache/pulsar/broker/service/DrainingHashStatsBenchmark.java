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

import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.common.api.proto.CommandSubscribe.SubType;
import org.apache.pulsar.common.policies.data.stats.ConsumerStatsImpl;
import org.apache.pulsar.common.policies.data.stats.SubscriptionStatsImpl;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(2)
@State(Scope.Thread)
public class DrainingHashStatsBenchmark {
    @Param({"0", "1024"})
    private int hashes;

    private Consumer consumer;
    private DrainingHashesTracker tracker;
    private SubscriptionStatsImpl subscriptionStats;

    @Setup
    public void setup() {
        Subscription subscription = mock(Subscription.class, RETURNS_DEEP_STUBS);
        when(subscription.getTopic().getBrokerService().getPulsar().getConfiguration())
                .thenReturn(new ServiceConfiguration());
        consumer = new Consumer(subscription, SubType.Key_Shared, "persistent://tenant/ns/topic", 1L, 0, "consumer",
                true, mock(TransportCnx.class), "benchmark", Map.of(), false, null, null, 0);
        tracker = new DrainingHashesTracker("benchmark", hash -> {});
        consumer.setDrainingHashesConsumerStatsUpdater(tracker::updateConsumerStats);
        for (int hash = 1; hash <= hashes; hash++) {
            tracker.addEntry(consumer, hash);
        }
        subscriptionStats = new SubscriptionStatsImpl();
    }

    @Benchmark
    public ConsumerStatsImpl fullConsumerStats() {
        return consumer.getStats();
    }

    @Benchmark
    public ConsumerStatsImpl scalarConsumerStats() {
        return consumer.getStatsWithoutDrainingHashes();
    }

    @Benchmark
    public SubscriptionStatsImpl subscriptionDrainingHashTotals() {
        subscriptionStats.drainingHashesCount = 0;
        subscriptionStats.drainingHashesUnackedMessages = 0;
        subscriptionStats.drainingHashesClearedTotal = 0;
        tracker.addToSubscriptionStats(consumer, subscriptionStats);
        return subscriptionStats;
    }
}
