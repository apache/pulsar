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
package org.apache.pulsar.client.impl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import lombok.Cleanup;
import org.apache.pulsar.client.api.CryptoKeyReader;
import org.apache.pulsar.client.api.EncryptionKeyInfo;
import org.apache.pulsar.client.impl.crypto.MessageCryptoBc;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class MessageCryptoBcKeyRefreshTest {
    private static final String TEXT = "message";
    // In this order
    private static final Set<String> BOTH = Collections.unmodifiableSet(new LinkedHashSet<>(List.of("a", "b")));

    private final Map<String, KeyPair> keyPairs = new ConcurrentHashMap<>();
    private KeyReader keys;
    private MessageCryptoBc crypto;

    @BeforeClass
    public void createKeys() throws Exception {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
        generator.initialize(2048);
        keyPairs.put("a", generator.generateKeyPair());
        keyPairs.put("b", generator.generateKeyPair());
    }

    @BeforeMethod
    public void createCrypto() {
        keys = new KeyReader();
        crypto = new MessageCryptoBc("test", true);
    }

    @Test
    public void failureForOneRecipientKeepsTheKeyForAll() throws Exception {
        crypto.addPublicKeyCipher(BOTH, keys);
        byte[] keptKey = crypto.getEncryptionKey().getEncoded();
        for (String failing : BOTH) {
            keys.failing = failing;
            assertThatThrownBy(() -> crypto.addPublicKeyCipher(BOTH, keys)).hasMessage("injected");
            assertThat(crypto.getEncryptionKey().getEncoded()).isEqualTo(keptKey);
            assertReadableByAll(encrypt(BOTH));
        }
        keys.failing = null;
        crypto.addPublicKeyCipher(BOTH, keys);
        assertThat(crypto.getEncryptionKey().getEncoded()).isNotEqualTo(keptKey);
        assertReadableByAll(encrypt(BOTH));
    }

    @Test
    public void nothingIsEncryptedWithoutACopyForEachRecipient() throws Exception {
        keys.failing = "b";
        assertThatThrownBy(() -> crypto.addPublicKeyCipher(BOTH, keys)).hasMessage("injected");
        assertThatThrownBy(() -> encrypt(BOTH)).hasMessage("injected");
        keys.failing = null;
        assertReadableByAll(encrypt(BOTH));
    }

    @Test
    public void recipientAddedLaterKeepsTheOthers() throws Exception {
        crypto.addPublicKeyCipher(Set.of("a"), keys);
        assertThat(isReadableBy("a", encrypt(Set.of("a")))).isTrue();
        assertReadableByAll(encrypt(BOTH));
        crypto.addPublicKeyCipher(Set.of("b"), keys);
        assertReadableByAll(encrypt(BOTH));
    }

    @Test(timeOut = 60_000)
    public void recipientRemovedDuringARefreshDoesNotComeBack() throws Exception {
        crypto.addPublicKeyCipher(BOTH, keys);
        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newCachedThreadPool();
        Future<?> refresh = startRefreshThatBlocks(executor, "a");
        // The refresh doesn't hold up the removal
        executor.submit(() -> crypto.removeKeyCipher("b")).get(10, TimeUnit.SECONDS);
        keys.goOn.countDown();
        refresh.get(10, TimeUnit.SECONDS);

        assertReadsForAMessage(Set.of("a"), 0);
        assertReadsForAMessage(BOTH, 1);
        assertReadableByAll(encrypt(BOTH));
    }

    @Test(timeOut = 60_000)
    public void recipientAddedAgainDuringARefreshIsKept() throws Exception {
        crypto.addPublicKeyCipher(BOTH, keys);
        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newCachedThreadPool();
        Future<?> refresh = startRefreshThatBlocks(executor, "b");
        byte[] oldKey = crypto.getEncryptionKey().getEncoded();
        crypto.removeKeyCipher("a");
        // The refresh doesn't hold up a message that needs a new copy
        assertReadableByAll(executor.submit(() -> encrypt(BOTH)).get(10, TimeUnit.SECONDS));
        keys.goOn.countDown();
        refresh.get(10, TimeUnit.SECONDS);

        assertThat(crypto.getEncryptionKey().getEncoded()).isNotEqualTo(oldKey);
        assertReadsForAMessage(BOTH, 0);
        assertReadableByAll(encrypt(BOTH));
    }

    @DataProvider
    public Object[][] endsFirst() {
        return new Object[][] {{true}, {false}};
    }

    /** Two producers that share the instance, with different recipients. The first one reads a changed public key. */
    @Test(dataProvider = "endsFirst", timeOut = 60_000)
    public void overlappingRefreshesKeepEachOthersRecipients(boolean firstEndsFirst) throws Exception {
        keys.metadata = Map.of("version", "1");
        crypto.addPublicKeyCipher(Set.of("a"), keys);
        keys.metadata = Map.of("version", "2");
        KeyReader otherKeys = new KeyReader();
        otherKeys.metadata = keys.metadata;
        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newCachedThreadPool();
        keys.blockNextRead("a");
        Future<?> first = executor.submit(() -> {
            crypto.addPublicKeyCipher(Set.of("a"), keys);
            return null;
        });
        assertThat(keys.reading.await(10, TimeUnit.SECONDS)).isTrue();
        otherKeys.blockNextRead("b");
        Future<?> second = executor.submit(() -> {
            crypto.addPublicKeyCipher(Set.of("b"), otherKeys);
            return null;
        });
        assertThat(otherKeys.reading.await(10, TimeUnit.SECONDS)).isTrue();
        (firstEndsFirst ? keys : otherKeys).goOn.countDown();
        (firstEndsFirst ? first : second).get(10, TimeUnit.SECONDS);
        (firstEndsFirst ? otherKeys : keys).goOn.countDown();
        (firstEndsFirst ? second : first).get(10, TimeUnit.SECONDS);

        keys.publicKeyReads.set(0);
        Encrypted message = encrypt(BOTH);
        assertThat(keys.publicKeyReads).hasValue(0);
        assertReadableByAll(message);
        assertThat(message.metadata().getEncryptionKeysList())
                .allSatisfy(key -> assertThat(key.getMetadataAt(0).getValue()).isEqualTo("2"));
    }

    @Test
    public void recipientRemovedByTheKeyReaderDoesNotComeBack() throws Exception {
        crypto.addPublicKeyCipher(Set.of("a"), keys);
        keys.onRead = () -> crypto.removeKeyCipher("a");
        assertReadableByAll(encrypt(BOTH));
        keys.onRead = null;
        assertReadsForAMessage(Set.of("b"), 0);
        assertReadsForAMessage(BOTH, 1);
    }

    @Test(timeOut = 60_000)
    public void recipientRemovedWhileAMessageReadsItsKeyDoesNotComeBack() throws Exception {
        crypto.addPublicKeyCipher(Set.of("a"), keys);
        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newCachedThreadPool();
        keys.blockNextRead("b");
        Future<Encrypted> message = executor.submit(() -> encrypt(BOTH));
        assertThat(keys.reading.await(10, TimeUnit.SECONDS)).isTrue();
        crypto.removeKeyCipher("b");
        keys.goOn.countDown();

        assertReadableByAll(message.get(10, TimeUnit.SECONDS));
        assertReadsForAMessage(Set.of("a"), 0);
        assertReadsForAMessage(BOTH, 1);
    }

    @Test(timeOut = 60_000)
    public void refreshWhileAMessageReadsAMissingKey() throws Exception {
        crypto.addPublicKeyCipher(Set.of("a"), keys);
        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newCachedThreadPool();
        keys.blockNextRead("b");
        Future<Encrypted> message = executor.submit(() -> encrypt(BOTH));
        assertThat(keys.reading.await(10, TimeUnit.SECONDS)).isTrue();
        crypto.addPublicKeyCipher(BOTH, keys);
        byte[] newKey = crypto.getEncryptionKey().getEncoded();
        keys.goOn.countDown();

        assertReadableByAll(message.get(10, TimeUnit.SECONDS));
        assertThat(crypto.getEncryptionKey().getEncoded()).isEqualTo(newKey);
        assertReadsForAMessage(BOTH, 0);
    }

    @Test(timeOut = 60_000)
    public void messageAddsItsCopyToADataKeyThatIsReplacedMeanwhile() throws Exception {
        crypto.addPublicKeyCipher(Set.of("a"), keys);
        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newCachedThreadPool();
        keys.blockNextRead("b");
        Future<Encrypted> message = executor.submit(() -> encrypt(BOTH));
        assertThat(keys.reading.await(10, TimeUnit.SECONDS)).isTrue();
        crypto.addPublicKeyCipher(Set.of("a"), keys);
        byte[] newKey = crypto.getEncryptionKey().getEncoded();
        keys.goOn.countDown();

        assertReadableByAll(message.get(10, TimeUnit.SECONDS));
        assertThat(crypto.getEncryptionKey().getEncoded()).isEqualTo(newKey);
        assertReadsForAMessage(BOTH, 0);
        assertReadableByAll(encrypt(BOTH));
    }

    @Test(timeOut = 60_000)
    public void refreshThatEndsAfterALaterOneOnlyAddsItsRecipients() throws Exception {
        keys.metadata = Map.of("version", "1");
        crypto.addPublicKeyCipher(BOTH, keys);
        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newCachedThreadPool();
        Future<?> earlier = startRefreshThatBlocks(executor, "a");
        keys.metadata = Map.of("version", "2");
        crypto.addPublicKeyCipher(Set.of("a"), keys);
        byte[] laterKey = crypto.getEncryptionKey().getEncoded();
        keys.goOn.countDown();
        earlier.get(10, TimeUnit.SECONDS);

        assertThat(crypto.getEncryptionKey().getEncoded()).isEqualTo(laterKey);
        keys.publicKeyReads.set(0);
        Encrypted message = encrypt(BOTH);
        assertThat(keys.publicKeyReads).as("public keys read for the first message").hasValue(0);
        assertReadableByAll(message);
        assertThat(message.metadata().getEncryptionKeysList()).as("copies with the newer public keys")
                .allSatisfy(key -> assertThat(key.getMetadataAt(0).getValue()).isEqualTo("2"));
    }

    @Test(timeOut = 60_000)
    public void recipientRemovedDuringARefreshThatEndsAfterALaterOneDoesNotComeBack() throws Exception {
        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newCachedThreadPool();
        Future<?> earlier = startRefreshThatBlocks(executor, "b");
        crypto.addPublicKeyCipher(Set.of("a"), keys);
        crypto.removeKeyCipher("b");
        keys.goOn.countDown();
        earlier.get(10, TimeUnit.SECONDS);
        assertReadsForAMessage(Set.of("a"), 0);
        assertReadsForAMessage(BOTH, 1);
    }

    @Test(timeOut = 60_000)
    public void recipientAddedAgainDuringTheFirstRefreshIsKept() throws Exception {
        crypto = new MessageCryptoBc("test", false);
        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newCachedThreadPool();
        Future<?> refresh = startRefreshThatBlocks(executor, "b");
        crypto.removeKeyCipher("a");
        assertThat(isReadableBy("a", encrypt(Set.of("a")))).isTrue();
        keys.goOn.countDown();
        refresh.get(10, TimeUnit.SECONDS);
        assertReadsForAMessage(BOTH, 0);
        assertReadableByAll(encrypt(BOTH));
    }

    @Test
    public void metadataBelongsToItsCopy() throws Exception {
        keys.metadata = new HashMap<>(Map.of("version", "1"));
        crypto.addPublicKeyCipher(BOTH, keys);
        keys.metadata.put("version", "2");
        keys.failing = "b";
        assertThatThrownBy(() -> crypto.addPublicKeyCipher(BOTH, keys)).hasMessage("injected");
        assertThat(encrypt(BOTH).metadata().getEncryptionKeysList())
                .allSatisfy(key -> assertThat(key.getMetadataAt(0).getValue()).isEqualTo("1"));
    }

    @Test
    public void failedFirstRefreshOfAnInstanceWithoutADataKey() throws Exception {
        crypto = new MessageCryptoBc("test", false);
        keys.failing = "b";
        assertThatThrownBy(() -> crypto.addPublicKeyCipher(BOTH, keys)).hasMessage("injected");
        keys.failing = null;
        assertReadableByAll(encrypt(BOTH));
    }

    @Test(timeOut = 120_000)
    public void messagesDuringRefreshesAreReadable() throws Exception {
        crypto.addPublicKeyCipher(BOTH, keys);
        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newCachedThreadPool();
        AtomicBoolean enough = new AtomicBoolean();
        List<Future<?>> refreshes = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
            refreshes.add(executor.submit(() -> {
                while (!enough.get() && !Thread.currentThread().isInterrupted()) {
                    crypto.addPublicKeyCipher(BOTH, keys);
                }
                return null;
            }));
        }
        // Keep the last message before and the first message after each change of the encrypted copies
        List<Encrypted> messages = new ArrayList<>();
        Encrypted previous = encrypt(BOTH);
        while (messages.size() < 200 && refreshes.stream().noneMatch(Future::isDone)) {
            Encrypted message = encrypt(BOTH);
            if (!Arrays.equals(message.firstCopy(), previous.firstCopy())) {
                messages.add(previous);
                messages.add(message);
            }
            previous = message;
        }
        enough.set(true);
        for (Future<?> refresh : refreshes) {
            refresh.get();
        }
        messages.add(encrypt(BOTH));
        for (Encrypted message : messages) {
            assertReadableByAll(message);
        }
    }

    private record Encrypted(MessageMetadata metadata, ByteBuffer payload) {
        private byte[] firstCopy() {
            return metadata.getEncryptionKeyAt(0).getValue();
        }
    }

    private Encrypted encrypt(Set<String> recipients) throws Exception {
        MessageMetadata metadata = new MessageMetadata();
        ByteBuffer payload = ByteBuffer.wrap(TEXT.getBytes(StandardCharsets.UTF_8));
        ByteBuffer out = ByteBuffer.allocate(crypto.getMaxOutputSize(payload.remaining()));
        crypto.encrypt(recipients, keys, () -> metadata, payload, out);
        return new Encrypted(metadata, out);
    }

    private void assertReadableByAll(Encrypted message) {
        for (String recipient : BOTH) {
            assertThat(isReadableBy(recipient, message)).as("readable by " + recipient).isTrue();
        }
    }

    /** Starts a refresh for both recipients, and returns when it reads the public key of the given one. */
    private Future<?> startRefreshThatBlocks(ExecutorService executor, String keyName) throws Exception {
        keys.blockNextRead(keyName);
        Future<?> refresh = executor.submit(() -> {
            crypto.addPublicKeyCipher(BOTH, keys);
            return null;
        });
        assertThat(keys.reading.await(10, TimeUnit.SECONDS)).isTrue();
        return refresh;
    }

    private void assertReadsForAMessage(Set<String> recipients, int expectedReads) throws Exception {
        keys.publicKeyReads.set(0);
        encrypt(recipients);
        assertThat(keys.publicKeyReads).as("public keys read for a message").hasValue(expectedReads);
    }

    private boolean isReadableBy(String recipient, Encrypted message) {
        MessageMetadata metadata = new MessageMetadata().copyFrom(message.metadata());
        metadata.clearEncryptionKeys();
        message.metadata().getEncryptionKeysList().stream().filter(key -> key.getKey().equals(recipient))
                .forEach(key -> metadata.addEncryptionKey().copyFrom(key));
        ByteBuffer out = ByteBuffer.allocate(crypto.getMaxOutputSize(message.payload().remaining()));
        // A new instance has no keys in its caches
        return new MessageCryptoBc("reader", false).decrypt(() -> metadata, message.payload().duplicate(), out, keys)
                && StandardCharsets.UTF_8.decode(out).toString().equals(TEXT);
    }

    private class KeyReader implements CryptoKeyReader {
        private final AtomicInteger publicKeyReads = new AtomicInteger();
        private volatile String failing;
        private volatile Runnable onRead;
        private volatile Map<String, String> metadata;
        private final AtomicReference<String> blocked = new AtomicReference<>();
        private volatile CountDownLatch reading;
        private volatile CountDownLatch goOn;

        private void blockNextRead(String keyName) {
            reading = new CountDownLatch(1);
            goOn = new CountDownLatch(1);
            blocked.set(keyName);
        }

        @Override
        public EncryptionKeyInfo getPublicKey(String keyName, Map<String, String> ignored) {
            publicKeyReads.incrementAndGet();
            Map<String, String> metadata = this.metadata;
            if (keyName.equals(failing)) {
                throw new IllegalStateException("injected");
            }
            if (onRead != null) {
                onRead.run();
            }
            if (blocked.compareAndSet(keyName, null)) {
                reading.countDown();
                try {
                    assertThat(goOn.await(30, TimeUnit.SECONDS)).isTrue();
                } catch (InterruptedException e) {
                    throw new IllegalStateException(e);
                }
            }
            return pem("PUBLIC KEY", keyPairs.get(keyName).getPublic().getEncoded(), metadata);
        }

        @Override
        public EncryptionKeyInfo getPrivateKey(String keyName, Map<String, String> metadata) {
            return pem("PRIVATE KEY", keyPairs.get(keyName).getPrivate().getEncoded(), null);
        }

        private EncryptionKeyInfo pem(String type, byte[] key, Map<String, String> metadata) {
            String text = "-----BEGIN " + type + "-----\n" + Base64.getMimeEncoder().encodeToString(key)
                    + "\n-----END " + type + "-----\n";
            return new EncryptionKeyInfo(text.getBytes(StandardCharsets.UTF_8), metadata);
        }
    }
}
