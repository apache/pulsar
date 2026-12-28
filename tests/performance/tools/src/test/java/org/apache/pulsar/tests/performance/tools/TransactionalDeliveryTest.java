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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import org.testng.annotations.Test;

public class TransactionalDeliveryTest {
    private static final int SIZE = TelemetryMessage.HEADER_BYTES;
    private static final DeviceSequenceTracker.Summary NO_DUPLICATES =
            new DeviceSequenceTracker.Summary(10, 0, 0, 0, 0, 0);

    private final TelemetryMessage.Decoded ordinary = TelemetryMessage.decode(
            TelemetryMessage.encode(1, 0, true, SIZE));

    private static TelemetryMessage.Decoded end(int segment) {
        return TelemetryMessage.decode(TelemetryMessage.encodeEndOfSegment(1, segment, SIZE));
    }

    @Test
    public void isCompleteWithTheEndOfEverySegment() {
        TransactionalDelivery delivery = new TransactionalDelivery(2);
        assertThat(delivery.received(ordinary)).isTrue();
        assertThat(delivery.received(end(1))).isFalse();
        assertThat(delivery.received(end(1))).isFalse();
        assertThat(delivery.complete()).isFalse();
        assertThat(delivery.valid(0, NO_DUPLICATES)).isFalse();
        // The other segment can still have messages
        assertThat(delivery.received(ordinary)).isTrue();
        delivery.received(end(0));
        assertThat(delivery.complete()).isTrue();
        assertThat(delivery.valid(0, NO_DUPLICATES)).isTrue();
        assertThatThrownBy(() -> delivery.received(end(2))).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void failsForAnAbortedMessageThatIsTheLastOfItsSegment() {
        TransactionalDelivery delivery = new TransactionalDelivery(2);
        delivery.received(end(0));
        assertThat(delivery.received(TelemetryMessage.decode(TelemetryMessage.encodeAborted(1, 0, true, SIZE))))
                .as("counted as one of the workload's").isFalse();
        delivery.received(end(1));
        assertThat(delivery.complete()).isTrue();
        assertThat(delivery.abortedMessages()).isEqualTo(1);
        assertThat(delivery.valid(0, NO_DUPLICATES)).isFalse();
    }

    @Test
    public void failsForADuplicate() {
        TransactionalDelivery delivery = new TransactionalDelivery(1);
        delivery.received(end(0));
        assertThat(delivery.valid(0, new DeviceSequenceTracker.Summary(10, 1, 0, 0, 1, 0))).isFalse();
    }
}
