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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import java.time.Duration;
import java.util.function.Function;
import org.apache.pulsar.client.api.RedeliveryBackoff;
import org.apache.pulsar.client.api.v5.config.BackoffPolicy;
import org.apache.pulsar.client.api.v5.config.ProcessingTimeoutPolicy;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Tests the conversion of a {@link BackoffPolicy} to the v4 {@link RedeliveryBackoff} in both queue consumer
 * builder methods that take a redelivery backoff.
 */
public class QueueConsumerBuilderV5RedeliveryBackoffTest {

    private static QueueConsumerBuilderV5<byte[]> builder() {
        return new QueueConsumerBuilderV5<>(mock(PulsarClientV5.class), Schema.bytes());
    }

    private static RedeliveryBackoff negativeAckBackoff(BackoffPolicy policy) {
        return builder().negativeAckRedeliveryBackoff(policy)
                .getConfForTesting().getNegativeAckRedeliveryBackoff();
    }

    private static RedeliveryBackoff processingTimeoutBackoff(BackoffPolicy policy) {
        return builder().processingTimeout(ProcessingTimeoutPolicy.builder()
                        .timeout(Duration.ofSeconds(10))
                        .redeliveryBackoff(policy)
                        .build())
                .getConfForTesting().getAckTimeoutRedeliveryBackoff();
    }

    @DataProvider(name = "builderMethods")
    public Object[][] builderMethods() {
        Function<BackoffPolicy, RedeliveryBackoff> negativeAck =
                QueueConsumerBuilderV5RedeliveryBackoffTest::negativeAckBackoff;
        Function<BackoffPolicy, RedeliveryBackoff> processingTimeout =
                QueueConsumerBuilderV5RedeliveryBackoffTest::processingTimeoutBackoff;
        return new Object[][] {
            {"negativeAckRedeliveryBackoff", negativeAck},
            {"processingTimeout", processingTimeout},
        };
    }

    @Test(dataProvider = "builderMethods")
    public void testFixedBackoffKeepsTheInitialInterval(String method,
                                                        Function<BackoffPolicy, RedeliveryBackoff> convert) {
        RedeliveryBackoff backoff =
                convert.apply(BackoffPolicy.fixed(Duration.ofSeconds(1), Duration.ofSeconds(30)));

        for (int redeliveryCount : new int[] {0, 1, 2, 10, Integer.MAX_VALUE}) {
            assertThat(backoff.next(redeliveryCount)).as("delay for redelivery count %s", redeliveryCount)
                    .isEqualTo(1000);
        }
    }

    @Test(dataProvider = "builderMethods")
    public void testExponentialBackoffGrowsToTheMaxInterval(String method,
                                                            Function<BackoffPolicy, RedeliveryBackoff> convert) {
        RedeliveryBackoff backoff =
                convert.apply(BackoffPolicy.exponential(Duration.ofSeconds(1), Duration.ofSeconds(3)));

        assertThat(backoff.next(0)).isEqualTo(1000);
        assertThat(backoff.next(1)).isEqualTo(2000);
        assertThat(backoff.next(2)).isEqualTo(3000);
        assertThat(backoff.next(10)).isEqualTo(3000);
    }

    @Test(dataProvider = "builderMethods")
    public void testFixedBackoffRejectsInvalidIntervals(String method,
                                                        Function<BackoffPolicy, RedeliveryBackoff> convert) {
        assertThatThrownBy(() -> convert.apply(BackoffPolicy.fixed(Duration.ofSeconds(2), Duration.ofSeconds(1))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("maxInterval must be >= initialInterval");
        assertThatThrownBy(() -> convert.apply(BackoffPolicy.fixed(Duration.ofSeconds(-1), Duration.ofSeconds(1))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("initialInterval must be >= 0");
    }
}
