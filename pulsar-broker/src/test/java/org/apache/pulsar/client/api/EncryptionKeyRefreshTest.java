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
package org.apache.pulsar.client.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.client.impl.crypto.MessageCryptoBc;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/** A producer changes its data key every four hours. The test does it by a call. */
@Test(groups = "broker-api")
public class EncryptionKeyRefreshTest extends SharedPulsarBaseTest {
    private static final String KEY = "client-rsa.pem";

    @DataProvider
    public Object[][] failureActions() {
        return new Object[][] {{ConsumerCryptoFailureAction.FAIL}, {ConsumerCryptoFailureAction.DISCARD},
                {ConsumerCryptoFailureAction.CONSUME}};
    }

    @Test(dataProvider = "failureActions", timeOut = 60_000)
    public void messageAfterAFailedRefresh(ConsumerCryptoFailureAction action) throws Exception {
        KeyReader keys = new KeyReader();
        MessageCryptoBc crypto = new MessageCryptoBc("test", true);
        String topic = newTopicName();
        @Cleanup
        Consumer<byte[]> consumer = newConsumer(topic, action);
        @Cleanup
        Producer<byte[]> producer = newProducer(topic, crypto, keys);
        send(producer, "before");

        keys.failing = true;
        assertThatThrownBy(() -> crypto.addPublicKeyCipher(Set.of(KEY), keys)).hasMessageContaining("injected");
        keys.failing = false;
        send(producer, "affected");
        send(producer, "affected, too");
        crypto.addPublicKeyCipher(Set.of(KEY), keys);
        send(producer, "after");

        assertAllReadable(topic, consumer, "before", "affected", "affected, too", "after");
    }

    @Test(dataProvider = "failureActions", timeOut = 60_000)
    public void messageDuringARefresh(ConsumerCryptoFailureAction action) throws Exception {
        KeyReader keys = new KeyReader();
        MessageCryptoBc crypto = new MessageCryptoBc("test", true);
        String topic = newTopicName();
        @Cleanup
        Consumer<byte[]> consumer = newConsumer(topic, action);
        @Cleanup
        Producer<byte[]> producer = newProducer(topic, crypto, keys);
        send(producer, "before");

        keys.reading = new CountDownLatch(1);
        keys.goOn = new CountDownLatch(1);
        CompletableFuture<Void> refresh = CompletableFuture.runAsync(() -> {
            try {
                crypto.addPublicKeyCipher(Set.of(KEY), keys);
            } catch (PulsarClientException.CryptoException e) {
                throw new IllegalStateException(e);
            }
        });
        assertThat(keys.reading.await(10, TimeUnit.SECONDS)).isTrue();
        try {
            producer.sendAsync("affected".getBytes(StandardCharsets.UTF_8)).get(10, TimeUnit.SECONDS);
        } finally {
            keys.goOn.countDown();
        }
        refresh.get(10, TimeUnit.SECONDS);
        send(producer, "after");

        assertAllReadable(topic, consumer, "before", "affected", "after");
    }

    private Producer<byte[]> newProducer(String topic, MessageCryptoBc crypto, KeyReader keys) throws Exception {
        return pulsarClient.newProducer().topic(topic).enableBatching(false).addEncryptionKey(KEY)
                .cryptoKeyReader(keys).messageCrypto(crypto).create();
    }

    private Consumer<byte[]> newConsumer(String topic, ConsumerCryptoFailureAction action) throws Exception {
        return pulsarClient.newConsumer().topic(topic).subscriptionName("sub").cryptoKeyReader(new KeyReader())
                .cryptoFailureAction(action).subscribe();
    }

    private static void send(Producer<byte[]> producer, String message) throws Exception {
        producer.send(message.getBytes(StandardCharsets.UTF_8));
    }

    private void assertAllReadable(String topic, Consumer<byte[]> consumer, String... expected) throws Exception {
        List<String> received = new ArrayList<>();
        // The last message can always be decrypted
        while (!received.contains("after")) {
            Message<byte[]> msg = consumer.receive(20, TimeUnit.SECONDS);
            assertThat(msg).as("message after " + received).isNotNull();
            assertThat(msg.getEncryptionCtx()).as("encryption of the message after " + received)
                    .hasValueSatisfying(encryption -> assertThat(encryption.getKeys()).containsOnlyKeys(KEY));
            assertThat(msg.getEncryptionCtx().get().isEncrypted()).as("still encrypted after " + received).isFalse();
            String text = new String(msg.getData(), StandardCharsets.UTF_8);
            received.add(text.matches("[a-z, ]+") ? text : "(unreadable)");
            consumer.acknowledge(msg);
        }
        assertThat(received).containsExactly(expected);
        Awaitility.await().untilAsserted(() -> assertThat(admin.topics().getStats(topic).getSubscriptions().get("sub")
                .getMsgBacklog()).as("messages that aren't acknowledged").isZero());
    }

    private static class KeyReader implements CryptoKeyReader {
        private volatile boolean failing;
        private volatile CountDownLatch reading;
        private volatile CountDownLatch goOn;

        @Override
        public EncryptionKeyInfo getPublicKey(String keyName, Map<String, String> metadata) {
            if (failing) {
                throw new IllegalStateException("injected");
            }
            if (reading != null) {
                reading.countDown();
                try {
                    assertThat(goOn.await(20, TimeUnit.SECONDS)).isTrue();
                } catch (InterruptedException e) {
                    throw new IllegalStateException(e);
                }
            }
            return read("public-key.");
        }

        @Override
        public EncryptionKeyInfo getPrivateKey(String keyName, Map<String, String> metadata) {
            return read("private-key.");
        }

        private static EncryptionKeyInfo read(String kind) {
            try {
                return new EncryptionKeyInfo(
                        Files.readAllBytes(Path.of("./src/test/resources/certificate/" + kind + KEY)), null);
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        }
    }
}
