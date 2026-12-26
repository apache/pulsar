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
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import org.apache.pulsar.client.api.RedeliveryBackoff;
import org.apache.pulsar.client.api.v5.auth.ConsumerCryptoFailureAction;
import org.apache.pulsar.client.api.v5.auth.EncryptionKey;
import org.apache.pulsar.client.api.v5.config.BackoffPolicy;
import org.apache.pulsar.client.api.v5.config.ConsumerEncryptionPolicy;
import org.apache.pulsar.client.api.v5.config.ProcessingTimeoutPolicy;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.testng.annotations.Test;

public class QueueConsumerBuilderV5Test {

    private static final Duration HALF_MILLISECOND = Duration.ofNanos(500_000);

    @Test
    public void testPositiveSubMillisecondProcessingTimeoutStaysEnabled() {
        QueueConsumerBuilderV5<byte[]> builder = new QueueConsumerBuilderV5<>(null, Schema.bytes());

        builder.processingTimeout(ProcessingTimeoutPolicy.of(HALF_MILLISECOND));
        assertThat(builder.getConfForTesting().getAckTimeoutMillis())
                .as("a positive processing timeout must not become 0, which disables it")
                .isEqualTo(1);

        builder.processingTimeout(ProcessingTimeoutPolicy.of(Duration.ZERO));
        assertThat(builder.getConfForTesting().getAckTimeoutMillis()).as("explicitly disabled").isZero();
    }

    @Test
    public void testPositiveSubMillisecondRedeliveryBackoffStillGrows() {
        QueueConsumerBuilderV5<byte[]> builder = new QueueConsumerBuilderV5<>(null, Schema.bytes());
        BackoffPolicy backoff = BackoffPolicy.exponential(HALF_MILLISECOND, Duration.ofSeconds(1));

        builder.processingTimeout(ProcessingTimeoutPolicy.builder()
                .timeout(Duration.ofSeconds(1))
                .redeliveryBackoff(backoff)
                .build());
        builder.negativeAckRedeliveryBackoff(backoff);

        assertGrowsFromOneMillisecond(builder.getConfForTesting().getAckTimeoutRedeliveryBackoff());
        assertGrowsFromOneMillisecond(builder.getConfForTesting().getNegativeAckRedeliveryBackoff());
    }

    @Test
    public void encryptionPolicyReplacementClearsUnsetKeyReader() {
        QueueConsumerBuilderV5<byte[]> builder = new QueueConsumerBuilderV5<>(null, Schema.bytes());
        builder.encryptionPolicy(ConsumerEncryptionPolicy.builder()
                .privateKeyProvider((keyName, metadata) -> CompletableFuture.completedFuture(
                        EncryptionKey.of(new byte[] {1})))
                .build());

        assertThat(builder.getConfForTesting().getCryptoKeyReader()).isNotNull();

        builder.encryptionPolicy(ConsumerEncryptionPolicy.builder()
                .failureAction(ConsumerCryptoFailureAction.DISCARD)
                .build());
        assertThat(builder.getConfForTesting().getCryptoKeyReader())
                .as("a policy without a key reader must clear the previous one")
                .isNull();
        assertThat(builder.getConfForTesting().getCryptoFailureAction())
                .isEqualTo(org.apache.pulsar.client.api.ConsumerCryptoFailureAction.DISCARD);
    }

    private static void assertGrowsFromOneMillisecond(RedeliveryBackoff backoff) {
        assertThat(backoff.next(0)).as("first redelivery delay").isEqualTo(1);
        assertThat(backoff.next(3)).as("delay after three redeliveries").isEqualTo(8);
    }
}
