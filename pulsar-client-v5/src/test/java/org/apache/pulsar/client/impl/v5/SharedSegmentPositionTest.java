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

import static org.assertj.core.api.Assertions.assertThat;
import java.util.List;
import java.util.Map;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.impl.BatchMessageIdImpl;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.testng.annotations.Test;

public class SharedSegmentPositionTest {

    private static final MessageId FIRST = new MessageIdImpl(1, 1, -1);
    private static final MessageId SECOND = new MessageIdImpl(1, 3, -1);
    private static final MessageId THIRD = new MessageIdImpl(1, 5, -1);

    @Test
    public void behavesLikeThePlainMessageId() throws Exception {
        MessageId id = new BatchMessageIdImpl(1, 2, -1, 3);
        MessageId next = new BatchMessageIdImpl(1, 2, -1, 4);
        var position = new SharedSegmentPosition(id, new SharedSegmentPosition.Deliveries());
        assertThat(position).isEqualTo(id).hasSameHashCodeAs(id);
        assertThat(id).isEqualTo(position);
        assertThat(position.compareTo(next)).isNegative();
        assertThat(next.compareTo(position)).isPositive();
        assertThat(SharedSegmentPosition.unwrap(position)).isSameAs(id);

        MessageIdV5 delivered = new MessageIdV5(id, 7L, Map.of(7L, position));
        MessageIdV5 restored = MessageIdV5.fromByteArray(delivered.toByteArray());
        assertThat(restored.positionVector()).isEqualTo(delivered.positionVector());
        assertThat(restored.positionVector().get(7L)).isNotInstanceOf(SharedSegmentPosition.class);
    }

    @Test
    public void isAckedOnceEveryMessageUpToItIs() {
        var deliveries = deliveries();
        var position = new SharedSegmentPosition(SECOND, deliveries);
        assertThat(position.isAcked()).isFalse();
        deliveries.acked(List.of(SECOND));
        assertThat(position.isAcked()).isFalse();
        deliveries.acked(List.of(FIRST));
        assertThat(position.isAcked()).isTrue();
        assertThat(new SharedSegmentPosition(THIRD, deliveries).isAcked()).isFalse();
    }

    @Test
    public void ackInATransactionDoesNotCount() {
        var deliveries = deliveries();
        deliveries.acked(List.of(FIRST));
        deliveries.ackedInTransaction(List.of(SECOND, THIRD));
        assertThat(new SharedSegmentPosition(FIRST, deliveries).isAcked()).isTrue();
        assertThat(new SharedSegmentPosition(SECOND, deliveries).isAcked()).isFalse();
        assertThat(new SharedSegmentPosition(THIRD, deliveries).isAcked()).isFalse();
    }

    private static SharedSegmentPosition.Deliveries deliveries() {
        var deliveries = new SharedSegmentPosition.Deliveries();
        List.of(FIRST, SECOND, THIRD).forEach(deliveries::delivered);
        return deliveries;
    }
}
