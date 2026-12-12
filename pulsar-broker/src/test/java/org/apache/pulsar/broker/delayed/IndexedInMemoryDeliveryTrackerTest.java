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

import static org.assertj.core.api.Assertions.assertThat;
import static org.testng.Assert.assertTrue;
import io.netty.util.Timer;
import java.time.Clock;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.pulsar.broker.service.persistent.AbstractPersistentDispatcherMultipleConsumers;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class IndexedInMemoryDeliveryTrackerTest extends InMemoryDeliveryTrackerTest {
    @Override
    protected AbstractInMemoryDelayedDeliveryTracker newTracker(
            AbstractPersistentDispatcherMultipleConsumers dispatcher, Timer timer, long tickTime, Clock clock,
            boolean strict, long lookahead) {
        return new IndexedInMemoryDelayedDeliveryTracker(dispatcher, timer, tickTime, clock, strict, lookahead);
    }

    @Test(dataProvider = "delayedTracker")
    public void testReplayedPositionsStayHiddenUntilRewindCompletes(IndexedInMemoryDelayedDeliveryTracker tracker) {
        try (tracker) {
            tracker.addMessage(1, 0, 10);
            tracker.addMessage(1, 1, 20);
            tracker.startRewind();
            clockTime.set(10);
            assertThat(tracker.getScheduledMessages(1)).containsExactly(PositionFactory.create(1, 0));
            assertThat(tracker.containsMessage(1, 0)).isTrue();
            assertThat(tracker.containsMessage(1, 1)).isTrue();
            assertThat(tracker.getNumberOfDelayedMessages()).isEqualTo(1);
            // A replay read must deliver the due message, not put it back in the delay queue.
            assertThat(tracker.addMessage(1, 0, 10)).isFalse();

            tracker.startRewind();
            assertThat(tracker.containsMessage(1, 0)).isFalse();
            assertThat(tracker.containsMessage(1, 1)).isTrue();
            clockTime.set(20);
            assertThat(tracker.getScheduledMessages(1)).containsExactly(PositionFactory.create(1, 1));
            assertThat(tracker.getNumberOfDelayedMessages()).isZero();
            assertThat(tracker.getBufferMemoryUsage()).isPositive();
            tracker.endRewind();
            assertThat(tracker.containsMessage(1, 1)).isFalse();
            assertThat(tracker.getBufferMemoryUsage()).isZero();
        }
    }

    @Test(dataProvider = "delayedTracker")
    public void testDrainedReplayPositionsArePrunedAndCleared(IndexedInMemoryDelayedDeliveryTracker tracker)
            throws Exception {
        try (tracker) {
            tracker.addMessage(1, 0, 10);
            tracker.addMessage(2, 0, 20);
            tracker.startRewind();
            // Disabling delayed delivery drains even future positions, respecting the replay batch limit.
            assertThat(tracker.drainAllMessages(1)).containsExactly(PositionFactory.create(1, 0));
            assertThat(tracker.getNumberOfDelayedMessages()).isEqualTo(1);
            assertThat(tracker.containsMessage(1, 0)).isTrue();
            assertThat(tracker.containsMessage(2, 0)).isTrue();
            tracker.removeMessagesUpTo(PositionFactory.create(1, -1));
            assertThat(tracker.containsMessage(1, 0)).isTrue();
            tracker.removeMessagesUpTo(PositionFactory.create(1, Long.MAX_VALUE));
            assertThat(tracker.containsMessage(1, 0)).isFalse();
            assertThat(tracker.drainAllMessages(1)).containsExactly(PositionFactory.create(2, 0));
            tracker.clear().get(5, TimeUnit.SECONDS);
            assertThat(tracker.containsMessage(2, 0)).isFalse();
            assertThat(tracker.getNumberOfDelayedMessages()).isZero();
            assertThat(tracker.getBufferMemoryUsage()).isZero();

            tracker.startRewind();
            tracker.addMessage(3, 0, 30);
            tracker.drainAllMessages(1);
        }
        assertThat(tracker.containsMessage(3, 0)).isFalse();
        assertThat(tracker.getBufferMemoryUsage()).isZero();
    }

    @Test(dataProvider = "delayedTracker")
    public void testMembershipAcrossDeliveryAndCleanup(IndexedInMemoryDelayedDeliveryTracker tracker) throws Exception {
        try (tracker) {
            assertTrue(tracker.addMessage(1, 0, 10));
            assertTrue(tracker.addMessage(1, 1, 10));
            assertTrue(tracker.addMessage(1, 2, 20));
            assertTrue(tracker.addMessage(2, 0, 20));
            // Re-indexing the same position must not keep a second copy in another delivery-time bucket.
            assertTrue(tracker.addMessage(1, 2, 30));
            assertThat(tracker.getNumberOfDelayedMessages()).isEqualTo(4);
            assertThat(tracker.containsMessage(1, 2)).isTrue();
            assertThat(tracker.containsMessage(2, 1)).isFalse();
            assertThat(tracker.containsMessage(3, 0)).isFalse();

            clockTime.set(10);
            assertThat(tracker.getScheduledMessages(1)).containsExactly(PositionFactory.create(1, 0));
            assertThat(tracker.containsMessage(1, 0)).isFalse();
            assertThat(tracker.containsMessage(1, 1)).isTrue();
            assertThat(tracker.getScheduledMessages(1)).containsExactly(PositionFactory.create(1, 1));
            assertThat(tracker.containsMessage(1, 2)).isTrue();

            clockTime.set(20);
            assertThat(tracker.getScheduledMessages(10))
                    .containsExactly(PositionFactory.create(1, 2), PositionFactory.create(2, 0));
            assertThat(tracker.containsMessage(1, 2)).isFalse();
            assertThat(tracker.containsMessage(2, 0)).isFalse();
            assertThat(tracker.getNumberOfDelayedMessages()).isZero();
            assertThat(tracker.getBufferMemoryUsage()).isZero();

            tracker.addMessage(3, 0, 30);
            tracker.clear().get(5, TimeUnit.SECONDS);
            assertThat(tracker.containsMessage(3, 0)).isFalse();
            assertThat(tracker.getBufferMemoryUsage()).isZero();
            tracker.addMessage(4, 0, 30);
        }
        assertThat(tracker.containsMessage(4, 0)).isFalse();
        assertThat(tracker.getNumberOfDelayedMessages()).isZero();
        assertThat(tracker.getBufferMemoryUsage()).isZero();
    }

    @Test(dataProvider = "delayedTracker")
    public void testRemoveAcknowledgedPositionsBeforeRewind(IndexedInMemoryDelayedDeliveryTracker tracker) {
        try (tracker) {
            tracker.addMessage(1, 0, 10);
            tracker.addMessage(1, 1, 20);
            tracker.addMessage(2, 0, 10);
            tracker.addMessage(2, 1, 20);
            tracker.addMessage(3, 0, 10);
            tracker.removeMessagesUpTo(PositionFactory.create(1, -1));
            assertThat(tracker.getNumberOfDelayedMessages()).isEqualTo(5);

            tracker.removeMessagesUpTo(PositionFactory.create(2, 0));
            assertThat(tracker.getNumberOfDelayedMessages()).isEqualTo(2);
            assertThat(tracker.containsMessage(1, 0)).isFalse();
            assertThat(tracker.containsMessage(1, 1)).isFalse();
            assertThat(tracker.containsMessage(2, 0)).isFalse();
            assertThat(tracker.containsMessage(2, 1)).isTrue();
            assertThat(tracker.containsMessage(3, 0)).isTrue();

            clockTime.set(10);
            assertThat(tracker.getScheduledMessages(10)).containsExactly(PositionFactory.create(3, 0));
            tracker.removeMessagesUpTo(PositionFactory.create(3, Long.MAX_VALUE));
            assertThat(tracker.containsMessage(2, 1)).isFalse();
            assertThat(tracker.getNumberOfDelayedMessages()).isZero();
            assertThat(tracker.getBufferMemoryUsage()).isZero();
        }
    }

}
