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
package org.apache.pulsar.tests.performance.tools;

import java.nio.charset.StandardCharsets;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageRouter;
import org.apache.pulsar.client.api.TopicMetadata;
import org.apache.pulsar.common.scalable.HashRange;
import org.apache.pulsar.common.scalable.ScalableTopicHashing;

/**
 * Routes a key to the partition with the index of the segment that a scalable topic created with as many segments
 * routes it to: by the high 16 bits of the key's Murmur3 hash, whose space the segments divide into equal ranges, the
 * last of which takes the remainder.
 */
final class SegmentRangeRouter implements MessageRouter {
    private static final long serialVersionUID = 1L;

    @Override
    public int choosePartition(Message<?> message, TopicMetadata metadata) {
        return partition(message.getKey(), metadata.numPartitions());
    }

    static int partition(String key, int partitions) {
        int hash = ScalableTopicHashing.segmentHash(
                ScalableTopicHashing.murmur(key.getBytes(StandardCharsets.UTF_8)));
        return Math.min(hash / ((HashRange.MAX_HASH + 1) / partitions), partitions - 1);
    }
}
