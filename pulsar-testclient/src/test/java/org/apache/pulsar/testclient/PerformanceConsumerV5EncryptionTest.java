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
package org.apache.pulsar.testclient;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import org.apache.pulsar.client.api.v5.auth.EncryptionKey;
import org.apache.pulsar.client.api.v5.config.ConsumerEncryptionPolicy;
import org.testng.annotations.Test;
import picocli.CommandLine;

public class PerformanceConsumerV5EncryptionTest {

    @Test
    public void testDecryptionKeyResolvesForAnyKeyName() throws Exception {
        Path keyFile = Files.createTempFile("perf-consumer-v5-key", ".pem");
        try {
            Files.writeString(keyFile, "PRIVATE-KEY-BYTES", StandardCharsets.UTF_8);
            PerformanceConsumer args = new PerformanceConsumer();
            new CommandLine(args).parseArgs("-v", keyFile.toString(), "my-topic");

            PerformanceConsumerV5 consumer = new PerformanceConsumerV5(args);
            ConsumerEncryptionPolicy policy = consumer.buildEncryptionPolicyOrNull();
            EncryptionKey key = policy.privateKeyProvider()
                    .getPrivateKey("mykey", Map.of()).get();

            assertThat(new String(key.key(), StandardCharsets.UTF_8)).isEqualTo("PRIVATE-KEY-BYTES");
        } finally {
            Files.deleteIfExists(keyFile);
        }
    }

    @Test
    public void testMissingDecryptionKeyFileFailsFast() throws Exception {
        Path keyFile = Files.createTempFile("perf-consumer-v5-missing", ".pem");
        Files.delete(keyFile);
        PerformanceConsumer args = new PerformanceConsumer();
        new CommandLine(args).parseArgs("-v", keyFile.toString(), "my-topic");

        PerformanceConsumerV5 consumer = new PerformanceConsumerV5(args);
        assertThatThrownBy(consumer::buildEncryptionPolicyOrNull)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(keyFile.toString());
    }

    @Test
    public void testNoDecryptionKeyFileDisablesPolicy() throws Exception {
        PerformanceConsumer args = new PerformanceConsumer();
        new CommandLine(args).parseArgs("my-topic");

        PerformanceConsumerV5 consumer = new PerformanceConsumerV5(args);
        assertThat(consumer.buildEncryptionPolicyOrNull()).isNull();
    }
}
