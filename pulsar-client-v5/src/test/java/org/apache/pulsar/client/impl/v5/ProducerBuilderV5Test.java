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
import org.apache.pulsar.client.api.v5.config.ChunkingPolicy;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.testng.annotations.Test;

public class ProducerBuilderV5Test {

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

    @Test
    public void chunkingPolicyReplacementClearsUnsetChunkSize() {
        ProducerBuilderV5<byte[]> builder = new ProducerBuilderV5<>(null, Schema.bytes());
        builder.chunkingPolicy(ChunkingPolicy.builder().chunkSize(1024 * 1024).build());

        assertThat(builder.getConfForTesting().isChunkingEnabled()).isTrue();
        assertThat(builder.getConfForTesting().getChunkMaxMessageSize()).isEqualTo(1024 * 1024);

        builder.chunkingPolicy(ChunkingPolicy.ofDisabled());
        assertThat(builder.getConfForTesting().isChunkingEnabled()).isFalse();
        assertThat(builder.getConfForTesting().getChunkMaxMessageSize())
                .as("a policy without a chunk size must restore the default")
                .isEqualTo(-1);
    }
}
