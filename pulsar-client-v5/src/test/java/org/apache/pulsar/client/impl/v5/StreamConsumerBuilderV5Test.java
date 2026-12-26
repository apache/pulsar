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
import java.util.concurrent.CompletableFuture;
import org.apache.pulsar.client.api.v5.auth.ConsumerCryptoFailureAction;
import org.apache.pulsar.client.api.v5.auth.EncryptionKey;
import org.apache.pulsar.client.api.v5.config.ConsumerEncryptionPolicy;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.testng.annotations.Test;

public class StreamConsumerBuilderV5Test {

    @Test
    public void encryptionPolicyReplacementClearsUnsetKeyReader() {
        StreamConsumerBuilderV5<byte[]> builder = new StreamConsumerBuilderV5<>(null, Schema.bytes());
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
}
