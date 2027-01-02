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
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import java.time.Duration;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.testng.annotations.Test;

public class ConsumerBuilderV5ValidationTest {

    @Test
    public void testMaxAcknowledgmentGroupSize() {
        QueueConsumerBuilderV5<byte[]> builder = new QueueConsumerBuilderV5<>(null, Schema.bytes());

        builder.maxAcknowledgmentGroupSize(1);
        assertThatIllegalArgumentException().isThrownBy(() -> builder.maxAcknowledgmentGroupSize(0));
        assertThatIllegalArgumentException().isThrownBy(() -> builder.maxAcknowledgmentGroupSize(-1));
        assertThat(builder.getConfForTesting().getMaxAcknowledgmentGroupSize()).isEqualTo(1);
    }

    @Test
    public void testPriorityLevel() {
        QueueConsumerBuilderV5<byte[]> builder = new QueueConsumerBuilderV5<>(null, Schema.bytes());

        builder.priorityLevel(0);
        assertThatIllegalArgumentException().isThrownBy(() -> builder.priorityLevel(-1));
        assertThat(builder.getConfForTesting().getPriorityLevel()).isZero();
    }

    @Test
    public void testReceiverQueueSize() {
        QueueConsumerBuilderV5<byte[]> builder = new QueueConsumerBuilderV5<>(null, Schema.bytes());

        builder.receiverQueueSize(0);
        assertThatIllegalArgumentException().isThrownBy(() -> builder.receiverQueueSize(-1));
        assertThat(builder.getConfForTesting().getReceiverQueueSize()).isZero();
    }

    @Test
    public void testQueueAcknowledgmentGroupTime() {
        QueueConsumerBuilderV5<byte[]> builder = new QueueConsumerBuilderV5<>(null, Schema.bytes());

        builder.acknowledgmentGroupTime(Duration.ZERO);
        assertThatIllegalArgumentException().isThrownBy(() -> builder.acknowledgmentGroupTime(Duration.ofNanos(-1)));
        assertThat(builder.getConfForTesting().getAcknowledgementsGroupTimeMicros()).isZero();
    }

    @Test
    public void testStreamAcknowledgmentGroupTime() {
        StreamConsumerBuilderV5<byte[]> builder = new StreamConsumerBuilderV5<>(null, Schema.bytes());

        builder.acknowledgmentGroupTime(Duration.ZERO);
        assertThatIllegalArgumentException().isThrownBy(() -> builder.acknowledgmentGroupTime(Duration.ofNanos(-1)));
    }
}
