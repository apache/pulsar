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
package org.apache.pulsar.client.impl;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import lombok.CustomLog;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.ConsumerStats;
import org.apache.pulsar.client.api.MultiTopicConsumerStats;
import org.apache.pulsar.client.api.ProducerStats;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;

@SuppressWarnings("deprecation")
@CustomLog
public class MultiTopicConsumerStatsRecorderImpl extends ConsumerStatsRecorderImpl implements MultiTopicConsumerStats {

    private static final long serialVersionUID = 1L;
    private Map<String, ConsumerStats> partitionStats = new ConcurrentHashMap<>();

    private PartitionedTopicProducerStatsRecorderImpl deadLetterStats = new PartitionedTopicProducerStatsRecorderImpl();
    private PartitionedTopicProducerStatsRecorderImpl retryLetterStats =
            new PartitionedTopicProducerStatsRecorderImpl();

    public MultiTopicConsumerStatsRecorderImpl() {
        super();
    }

    public MultiTopicConsumerStatsRecorderImpl(Consumer<?> consumer) {
        super(consumer);
    }

    public MultiTopicConsumerStatsRecorderImpl(PulsarClientImpl pulsarClient, ConsumerConfigurationData<?> conf,
            Consumer<?> consumer) {
        super(pulsarClient, conf, consumer);
    }

    public void updateCumulativeStats(String partition, ConsumerStats stats) {
        super.updateCumulativeStats(stats);
        partitionStats.put(partition, stats);
    }

    @Override
    public Map<String, ConsumerStats> getPartitionStats() {
        return partitionStats;
    }

    @Override
    public ProducerStats getDeadLetterProducerStats() {
        deadLetterStats.reset();
        // Sharing is on by default: every partition sub-consumer of the same subscription may hold
        // the *same* ProducerStats instance. Summing per partition would count one shared producer
        // once per child, so collapse duplicates by identity and count each only once.
        Set<ProducerStats> seen = ConcurrentHashMap.newKeySet();
        partitionStats.forEach((partition, consumerStats) -> {
            ProducerStats producerStats = consumerStats.getDeadLetterProducerStats();
            if (producerStats != null && seen.add(producerStats)) {
                deadLetterStats.updateCumulativeStats(partition, producerStats);
            }
        });
        return deadLetterStats;
    }

    @Override
    public ProducerStats getRetryLetterProducerStats() {
        retryLetterStats.reset();
        Set<ProducerStats> seen = ConcurrentHashMap.newKeySet();
        partitionStats.forEach((partition, consumerStats) -> {
            ProducerStats producerStats = consumerStats.getRetryLetterProducerStats();
            if (producerStats != null && seen.add(producerStats)) {
                retryLetterStats.updateCumulativeStats(partition, producerStats);
            }
        });
        return retryLetterStats;
    }
}
