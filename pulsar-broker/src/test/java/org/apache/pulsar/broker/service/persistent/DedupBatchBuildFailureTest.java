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
package org.apache.pulsar.broker.service.persistent;

import static org.assertj.core.api.Assertions.assertThat;
import static org.testng.Assert.expectThrows;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import org.apache.pulsar.client.api.CryptoKeyReader;
import org.apache.pulsar.client.api.EncryptionKeyInfo;
import org.apache.pulsar.client.api.MessageCrypto;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerConsumerBase;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Reader;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class DedupBatchBuildFailureTest extends ProducerConsumerBase {
    @BeforeMethod
    @Override
    protected void setup() throws Exception {
        conf.setBrokerDeduplicationEnabled(true);
        super.internalSetup();
        super.producerBaseSetup();
    }

    @AfterMethod(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    private List<String> storedMessages(String topic) throws Exception {
        List<String> messages = new ArrayList<>();
        try (Reader<byte[]> reader = pulsarClient.newReader().topic(topic).startMessageId(MessageId.earliest)
                .create()) {
            while (reader.hasMessageAvailable()) {
                messages.add(new String(reader.readNext(5, TimeUnit.SECONDS).getData()));
            }
        }
        return messages;
    }

    /** Doesn't encrypt anything, but fails the second time. */
    private static class FailingCrypto implements MessageCrypto<MessageMetadata, MessageMetadata> {
        private final AtomicInteger calls = new AtomicInteger();

        @Override
        public void addPublicKeyCipher(Set<String> keyNames, CryptoKeyReader keyReader) {
        }

        @Override
        public boolean removeKeyCipher(String keyName) {
            return true;
        }

        @Override
        public int getMaxOutputSize(int inputLen) {
            return inputLen;
        }

        @Override
        public void encrypt(Set<String> encKeys, CryptoKeyReader keyReader, Supplier<MessageMetadata> metadata,
                            ByteBuffer payload, ByteBuffer outBuffer) throws PulsarClientException {
            if (calls.incrementAndGet() == 2) {
                throw new PulsarClientException.CryptoException("injected");
            }
            outBuffer.put(payload);
            outBuffer.flip();
        }

        @Override
        public boolean decrypt(Supplier<MessageMetadata> metadata, ByteBuffer payload, ByteBuffer outBuffer,
                               CryptoKeyReader keyReader) {
            return false;
        }
    }

    private static class NoKeys implements CryptoKeyReader {
        @Override
        public EncryptionKeyInfo getPublicKey(String keyName, Map<String, String> metadata) {
            return null;
        }

        @Override
        public EncryptionKeyInfo getPrivateKey(String keyName, Map<String, String> metadata) {
            return null;
        }
    }

    @Test(timeOut = 60_000)
    public void batchIsStoredAfterOneFailure() throws Exception {
        String topic = "persistent://my-property/my-ns/batch";
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic)
                .batchingMaxPublishDelay(300, TimeUnit.MILLISECONDS)
                .messageCrypto(new FailingCrypto()).cryptoKeyReader(new NoKeys()).addEncryptionKey("key").create();
        List<CompletableFuture<MessageId>> sends = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            sends.add(producer.sendAsync(("batched-" + i).getBytes()));
        }
        // A delayed message is never batched. It is encrypted first, then the batch before it, which fails
        CompletableFuture<MessageId> delayed =
                producer.newMessage().value("delayed".getBytes()).deliverAfter(1, TimeUnit.SECONDS).sendAsync();
        // The delayed message must fail instead of overtaking the retained batch with sequence ID 3
        assertThat(delayed).failsWithin(Duration.ofSeconds(20))
                .withThrowableOfType(ExecutionException.class)
                .withCauseInstanceOf(PulsarClientException.class);
        ExecutionException failure = expectThrows(ExecutionException.class,
                () -> delayed.get(20, TimeUnit.SECONDS));
        assertThat(failure.getCause()).hasMessageContaining("Failed to flush the previous batch");
        for (CompletableFuture<MessageId> send : sends) {
            send.get(20, TimeUnit.SECONDS);
        }
        assertThat(storedMessages(topic)).containsExactlyInAnyOrder("batched-0", "batched-1", "batched-2");
    }
}
