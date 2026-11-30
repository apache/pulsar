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
package org.apache.pulsar.broker.delayed;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.withSettings;
import io.netty.util.Timer;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.pulsar.broker.service.persistent.AbstractPersistentDispatcherMultipleConsumers;
import org.openjdk.jol.info.ClassLayout;
import org.openjdk.jol.info.GraphLayout;

/**
 * Standalone retained-heap measurement, compiled separately with a user-supplied JOL jar.
 * Counts the tracker instance and its owned message maps/counters, excluding shared broker infrastructure.
 */
public class DelayedDeliveryTrackerMemoryUsage {
    public static void main(String[] args) {
        int messages = args.length == 0 ? 100_000 : Integer.parseInt(args[0]);
        System.out.println("implementation,layout,phase,pending,ownedHeapBytes,bitmapEstimateBytes,ownedObjects");
        for (String layout : new String[]{"dense", "sparse", "many-ledgers"}) {
            for (boolean indexed : new boolean[]{false, true}) {
                MutableClock clock = new MutableClock();
                Timer timer = mock(Timer.class, withSettings().stubOnly());
                AbstractPersistentDispatcherMultipleConsumers dispatcher =
                        mock(AbstractPersistentDispatcherMultipleConsumers.class, withSettings().stubOnly());
                try (AbstractInMemoryDelayedDeliveryTracker tracker = indexed
                        ? new IndexedInMemoryDelayedDeliveryTracker(dispatcher, timer, 1, clock, true, 0)
                        : new InMemoryDelayedDeliveryTracker(dispatcher, timer, 1, clock, true, 0)) {
                    for (int i = 0; i < messages; i++) {
                        // A 32-bit Roaring bitmap has at most 65,536 distinct containers per ledger.
                        long ledger = layout.equals("many-ledgers") ? i + 1L
                                : layout.equals("sparse") ? i / 50_000L + 1 : 1L;
                        long entry = layout.equals("many-ledgers") ? 0
                                : layout.equals("sparse") ? (i % 50_000L) * 65_536L : i;
                        if (!tracker.addMessage(ledger, entry, 100_000)) {
                            throw new IllegalStateException("Message was not delayed");
                        }
                    }
                    measure(tracker, indexed, layout, "pending");
                    tracker.onRewind(PositionFactory.create(messages + 2L, 0), PositionFactory.create(0, -1));
                    measure(tracker, indexed, layout, "rewind-0");
                    if (indexed) {
                        clock.now = 200_000;
                        int drained = 0;
                        for (int percent : new int[]{25, 50, 75, 100}) {
                            int target = messages * percent / 100;
                            int batch = target - drained;
                            if (tracker.getScheduledMessages(batch).size() != batch) {
                                throw new IllegalStateException("Unexpected drained message count");
                            }
                            drained = target;
                            measure(tracker, true, layout, "rewind-" + percent);
                        }
                        tracker.onReadPositionChanged(PositionFactory.create(messages + 2L, 0), false);
                        measure(tracker, true, layout, "caught-up");
                    }
                }
            }
        }
    }

    private static void measure(AbstractInMemoryDelayedDeliveryTracker tracker, boolean indexed,
                                String layout, String phase) {
        GraphLayout graph = GraphLayout.parseInstance(tracker.memoryUsageRoots());
        long bytes = ClassLayout.parseInstance(tracker).instanceSize() + graph.totalSize();
        System.out.printf("%s,%s,%s,%d,%d,%d,%d%n", indexed ? "indexed" : "default", layout, phase,
                tracker.getNumberOfDelayedMessages(), bytes, tracker.getBufferMemoryUsage(), graph.totalCount() + 1);
    }

    private static final class MutableClock extends Clock {
        private long now;

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return Instant.ofEpochMilli(now);
        }

        @Override
        public long millis() {
            return now;
        }
    }
}
