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
package org.apache.pulsar.client.impl.v5;

import io.netty.channel.Channel;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.api.v5.PulsarClient;
import org.apache.pulsar.client.api.v5.V5ClientBaseTest;
import org.apache.pulsar.client.impl.ClientCnx;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.ScalableTopicMetadata;
import org.apache.pulsar.common.scalable.HashRange;
import org.apache.pulsar.common.scalable.SegmentTopicName;

/** Helpers of the tests of V5 sends whose segment is split or merged while they are pending. */
public abstract class V5ProducerDeduplicationTestBase extends V5ClientBaseTest {

    static List<Channel> connections(PulsarClient client) throws Exception {
        List<Channel> channels = new ArrayList<>();
        for (CompletableFuture<ClientCnx> cnx : ((PulsarClientV5) client).v4Client().getCnxPool().getConnections()) {
            channels.add(cnx.get(10, TimeUnit.SECONDS).ctx().channel());
        }
        return channels;
    }

    List<Long> activeSegmentIds(String topic) throws Exception {
        return admin.scalableTopics().getMetadata(topic).getSegments().values().stream()
                .filter(ScalableTopicMetadata.SegmentInfo::isActive)
                .map(ScalableTopicMetadata.SegmentInfo::getSegmentId)
                .sorted()
                .toList();
    }

    PersistentTopic segmentTopic(String topic, long segmentId) throws Exception {
        String name = SegmentTopicName.fromParent(TopicName.get(topic), hashRange(topic, segmentId), segmentId)
                .toString();
        return (PersistentTopic) getTopicReference(name).orElseThrow();
    }

    List<String> keysPerActiveSegment(String topic) throws Exception {
        List<String> keys = new ArrayList<>();
        for (long id : activeSegmentIds(topic)) {
            HashRange range = hashRange(topic, id);
            keys.add(IntStream.range(0, 10_000).mapToObj(i -> "key-" + i)
                    .filter(key -> range.contains(SegmentRouter.hash(key)))
                    .findFirst().orElseThrow());
        }
        return keys;
    }

    private HashRange hashRange(String topic, long segmentId) throws Exception {
        var range = admin.scalableTopics().getMetadata(topic).getSegments().get(segmentId).getHashRange();
        return HashRange.of(range.getStart(), range.getEnd());
    }

    boolean ownsHash(String topic, long segmentId, int hash) throws Exception {
        return hashRange(topic, segmentId).contains(hash);
    }
}
