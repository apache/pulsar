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
import static org.assertj.core.api.Assertions.assertThatNullPointerException;
import java.time.Duration;
import org.apache.pulsar.client.api.v5.config.BatchingPolicy;
import org.apache.pulsar.client.api.v5.config.MemorySize;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class ProducerBuilderV5Test {

    @Test
    public void testNullSendTimeoutIsRejected() {
        ProducerBuilderV5<byte[]> builder = new ProducerBuilderV5<>(null, Schema.bytes());
        builder.sendTimeout(Duration.ofMillis(10));

        assertThatNullPointerException().isThrownBy(() -> builder.sendTimeout(null))
                .withMessage("sendTimeout must not be null");
        assertThat(builder.getConfForTesting().getSendTimeoutMs()).isEqualTo(10);
    }

    @Test
    public void testNegativeSendTimeoutIsRejected() {
        ProducerBuilderV5<byte[]> builder = new ProducerBuilderV5<>(null, Schema.bytes());
        builder.sendTimeout(Duration.ofMillis(10));

        assertThatIllegalArgumentException().isThrownBy(() -> builder.sendTimeout(Duration.ofMillis(-1)));
        assertThatIllegalArgumentException().isThrownBy(() -> builder.sendTimeout(Duration.ofNanos(-1)));
        assertThat(builder.getConfForTesting().getSendTimeoutMs()).isEqualTo(10);
    }

    @Test
    public void testPositiveSubMillisecondSendTimeoutStaysEnabled() {
        ProducerBuilderV5<byte[]> builder = new ProducerBuilderV5<>(null, Schema.bytes());

        builder.sendTimeout(Duration.ofNanos(500_000));
        assertThat(builder.getConfForTesting().getSendTimeoutMs())
                .as("a positive send timeout must not become 0, which disables it")
                .isEqualTo(1);

        builder.sendTimeout(Duration.ZERO);
        assertThat(builder.getConfForTesting().getSendTimeoutMs()).as("explicitly disabled").isZero();
    }

    @DataProvider
    public Object[][] oversizedBatchSizes() {
        return new Object[][]{{MemorySize.ofGigabytes(2)}, {MemorySize.ofGigabytes(4)}};
    }

    @Test(dataProvider = "oversizedBatchSizes")
    public void testRejectsOversizedBatchWithoutChangingPolicy(MemorySize size) {
        ProducerBuilderV5<byte[]> builder = new ProducerBuilderV5<>(null, Schema.bytes());
        builder.batchingPolicy(BatchingPolicy.builder()
                .enabled(false)
                .maxPublishDelay(Duration.ofMillis(5))
                .maxMessages(10)
                .maxSize(MemorySize.ofBytes(Integer.MAX_VALUE))
                .build());
        BatchingPolicy oversized = BatchingPolicy.builder().maxSize(size).build();

        assertThatIllegalArgumentException().isThrownBy(() -> builder.batchingPolicy(oversized))
                .withMessageContaining(size.bytes() + " bytes");
        var conf = builder.getConfForTesting();
        assertThat(conf.isBatchingEnabled()).isFalse();
        assertThat(conf.getBatchingMaxPublishDelayMicros()).isEqualTo(5_000);
        assertThat(conf.getBatchingMaxMessages()).isEqualTo(10);
        assertThat(conf.getBatchingMaxBytes()).isEqualTo(Integer.MAX_VALUE);
    }
}
