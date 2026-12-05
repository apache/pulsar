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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.service.persistent.AbstractPersistentDispatcherMultipleConsumers;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class IndexedInMemoryDelayedDeliveryTrackerFactoryTest {
    @DataProvider
    public Object[][] indexedFactory() {
        return new Object[][]{{false}, {true}};
    }

    @Test(dataProvider = "indexedFactory")
    public void testFactorySelectionAndCursorLifecycle(boolean indexed) throws Exception {
        ServiceConfiguration config = new ServiceConfiguration();
        assertThat(config.getDelayedDeliveryTrackerFactoryClassName())
                .isEqualTo(InMemoryDelayedDeliveryTrackerFactory.class.getName());
        if (indexed) {
            config.setDelayedDeliveryTrackerFactoryClassName(
                    IndexedInMemoryDelayedDeliveryTrackerFactory.class.getName());
        }
        config.setDelayedDeliveryAssumeOrderedDeliveryTimes(true);
        config.setDelayedDeliveryFixedDelayDetectionLookahead(1);
        PulsarService pulsar = mock(PulsarService.class);
        when(pulsar.getConfiguration()).thenReturn(config);
        when(pulsar.getConfig()).thenReturn(config);
        AbstractPersistentDispatcherMultipleConsumers dispatcher =
                mock(AbstractPersistentDispatcherMultipleConsumers.class);
        when(dispatcher.getTopic()).thenReturn(mock(PersistentTopic.class));
        when(dispatcher.getSubscription()).thenReturn(mock(PersistentSubscription.class));
        try (DelayedDeliveryTrackerFactory factory =
                     DelayedDeliveryTrackerLoader.loadDelayedDeliveryTrackerFactory(pulsar);
             DelayedDeliveryTracker tracker = factory.newTracker(dispatcher)) {
            assertThat(tracker).isExactlyInstanceOf(indexed
                    ? IndexedInMemoryDelayedDeliveryTracker.class : InMemoryDelayedDeliveryTracker.class);
            long deliveryTime = System.currentTimeMillis() + TimeUnit.HOURS.toMillis(1);
            assertThat(tracker.addMessage(1, 1, deliveryTime)).isTrue();
            assertThat(tracker.shouldPauseAllDeliveries()).isTrue();
            tracker.onRewind(PositionFactory.create(1, 10), PositionFactory.create(0, -1));
            if (indexed) {
                assertThat(tracker.getNumberOfDelayedMessages()).isEqualTo(1);
                assertThat(tracker.getReadSkipCondition().test(PositionFactory.create(1, 1))).isTrue();
                tracker.onReadPositionChanged(PositionFactory.create(1, 10), true);
                assertThat(tracker.shouldPauseAllDeliveries()).isFalse();
                tracker.onReadPositionChanged(PositionFactory.create(1, 10), false);
                assertThat(tracker.shouldPauseAllDeliveries()).isTrue();
                tracker.onDelayedDeliveryPolicyChanged(false);
                assertThat(tracker.shouldPauseAllDeliveries()).isFalse();
                assertThat(tracker.hasMessageAvailable()).isTrue();
                assertThat(tracker.getScheduledMessages(1)).containsExactly(PositionFactory.create(1, 1));
            } else {
                assertThat(tracker.getNumberOfDelayedMessages()).isZero();
                assertThat(tracker.getReadSkipCondition()).isNull();
            }
            tracker.onDelayedDeliveryPolicyChanged(true);
            assertThat(tracker.addMessage(1, 2, deliveryTime)).isTrue();
            tracker.onCursorReset();
            assertThat(tracker.getNumberOfDelayedMessages()).isZero();
            assertThat(tracker.getReadSkipCondition()).isNull();
        }
    }
}
