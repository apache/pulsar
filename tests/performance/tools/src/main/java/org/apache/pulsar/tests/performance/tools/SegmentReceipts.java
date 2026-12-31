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

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.scalable.SegmentTopicName;

/**
 * The measured messages that an application received from each segment of scalable topics: how many, and when the first
 * and the last one arrived. Only each message's first receipt counts, so a redelivery doesn't move the last one. With a
 * split, the time from the last message of the old segment to the first one of a new one is how long a stream consumer
 * waited for the new one.
 */
final class SegmentReceipts {
    static final String FILE_NAME = "segment-receipts.csv";

    // Guarded by itself
    private static final class Segment {
        private long messages;
        private long firstEpochMs = Long.MAX_VALUE;
        private long lastEpochMs;
    }

    private final Map<String, Segment> segments = new ConcurrentHashMap<>();

    /** Records the first receipt of a message. */
    void received(String segmentTopic, long receivedEpochMs) {
        Segment segment = segments.computeIfAbsent(segmentTopic, ignored -> new Segment());
        synchronized (segment) {
            segment.messages++;
            segment.firstEpochMs = Math.min(segment.firstEpochMs, receivedEpochMs);
            segment.lastEpochMs = Math.max(segment.lastEpochMs, receivedEpochMs);
        }
    }

    /** Writes a line for each segment, in the order of the topics and the segment IDs. */
    void write(Path path) throws IOException {
        Map<String, Map<Long, Segment>> topics = new TreeMap<>();
        segments.forEach((name, segment) -> {
            TopicName topic = TopicName.get(name);
            topics.computeIfAbsent(SegmentTopicName.getParentTopicName(topic).toString(), ignored -> new TreeMap<>())
                    .put(SegmentTopicName.getSegmentId(topic), segment);
        });
        List<String> lines = new ArrayList<>(List.of(
                "topic,segmentId,messages,firstReceivedEpochMs,lastReceivedEpochMs"));
        topics.forEach((topic, ofTopic) -> ofTopic.forEach((segmentId, segment) -> {
            synchronized (segment) {
                lines.add(DeliveryGaps.Result.csv(topic) + "," + segmentId + "," + segment.messages + ","
                        + segment.firstEpochMs + "," + segment.lastEpochMs);
            }
        }));
        Files.write(path, lines);
    }
}
