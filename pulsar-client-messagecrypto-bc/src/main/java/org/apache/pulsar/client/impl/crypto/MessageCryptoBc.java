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
package org.apache.pulsar.client.impl.crypto;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.netty.util.concurrent.FastThreadLocal;
import java.io.IOException;
import java.io.Reader;
import java.io.StringReader;
import java.nio.ByteBuffer;
import java.security.InvalidAlgorithmParameterException;
import java.security.InvalidKeyException;
import java.security.KeyFactory;
import java.security.NoSuchAlgorithmException;
import java.security.PrivateKey;
import java.security.Provider;
import java.security.PublicKey;
import java.security.SecureRandom;
import java.security.Security;
import java.security.interfaces.ECPrivateKey;
import java.security.spec.AlgorithmParameterSpec;
import java.security.spec.InvalidKeySpecException;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import javax.crypto.BadPaddingException;
import javax.crypto.Cipher;
import javax.crypto.IllegalBlockSizeException;
import javax.crypto.KeyGenerator;
import javax.crypto.NoSuchPaddingException;
import javax.crypto.SecretKey;
import javax.crypto.ShortBufferException;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import lombok.CustomLog;
import org.apache.pulsar.client.api.CryptoKeyReader;
import org.apache.pulsar.client.api.EncryptionKeyInfo;
import org.apache.pulsar.client.api.MessageCrypto;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.PulsarClientException.CryptoException;
import org.apache.pulsar.common.api.proto.EncryptionKeys;
import org.apache.pulsar.common.api.proto.KeyValue;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.util.tls.JcaProviders;
import org.bouncycastle.asn1.ASN1ObjectIdentifier;
import org.bouncycastle.asn1.pkcs.PrivateKeyInfo;
import org.bouncycastle.asn1.x509.SubjectPublicKeyInfo;
import org.bouncycastle.asn1.x9.ECNamedCurveTable;
import org.bouncycastle.asn1.x9.X9ECParameters;
import org.bouncycastle.cert.X509CertificateHolder;
import org.bouncycastle.jce.interfaces.ECPublicKey;
import org.bouncycastle.jce.spec.ECParameterSpec;
import org.bouncycastle.jce.spec.ECPrivateKeySpec;
import org.bouncycastle.jce.spec.ECPublicKeySpec;
import org.bouncycastle.jce.spec.IESParameterSpec;
import org.bouncycastle.openssl.PEMException;
import org.bouncycastle.openssl.PEMKeyPair;
import org.bouncycastle.openssl.PEMParser;
import org.bouncycastle.openssl.jcajce.JcaPEMKeyConverter;

@CustomLog
public class MessageCryptoBc implements MessageCrypto<MessageMetadata, MessageMetadata> {
    public static final String ECDSA = "ECDSA";
    public static final String RSA = "RSA";
    public static final String ECIES = "ECIES";

    // Ideally the transformation should also be part of the message property. This will prevent client
    // from assuming hardcoded value. However, it will increase the size of the message even further.
    public static final String RSA_TRANS = "RSA/NONE/OAEPWithSHA1AndMGF1Padding";
    public static final String AESGCM = "AES/GCM/NoPadding";

    // BouncyCastle JCA provider, resolved lazily on first use via the initialization-on-demand holder
    // idiom. Resolution is delegated to JcaProviders.requireBouncyCastleProvider() — the same
    // FIPS-agnostic lookup used elsewhere in Pulsar (e.g. TLS) — so message crypto uses whichever
    // BouncyCastle provider is present on the classpath: the non-FIPS "BC"
    // (org.bouncycastle.jce.provider.BouncyCastleProvider)
    // or the FIPS "BCFIPS" (org.bouncycastle.jcajce.provider.BouncyCastleFipsProvider), rather than
    // hardcoding one. The resolved provider is passed directly to the JCA getInstance(...) calls.
    // Deferring the lookup to first use (asymmetric key wrapping with RSA-OAEP/ECIES, or EC key
    // loading) keeps any resolution failure out of class loading.
    private static final class BcProviderHolder {
        static final Provider PROVIDER = JcaProviders.requireBouncyCastleProvider().provider();
    }

    private static Provider bcProvider() {
        return BcProviderHolder.PROVIDER;
    }

    private static final int tagLen = 16 * 8;
    private final String logCtx;

    // The data key that encrypts messages, with its encrypted copies. The two are only replaced together: nobody can
    // decrypt a message that is encrypted with one data key and carries the copy of another.
    private volatile DataKey dataKey;
    // Guards the replacement of dataKey and the fields below. It isn't held while the key reader, which is code of the
    // application, is called.
    private final Object dataKeyLock = new Object();
    // For each running read of public keys, the key names that were removed since it began. They must not come back.
    private final Set<Set<String>> removedDuringReads = Collections.newSetFromMap(new IdentityHashMap<>());
    // Refreshes and messages that read public keys are numbered when they begin: of two public keys of a recipient, the
    // one from the call that began last is used, and a refresh doesn't replace the data key of one that began after it.
    private long lastRead;
    private long publishedRefresh;
    private final Cache<SecretKeyCacheKey, SecretKeySpec> decryptionKeyCache;
    private final Cache<String, SecretKey> lastDecryptionKeyCache;

    /**
     * A data key and, by key name, its encrypted copies, which are sent with each message.
     */
    private record DataKey(SecretKey key, Map<String, EncryptedCopy> encryptedCopies) {
    }

    /**
     * A data key that is encrypted for a recipient, with the metadata from the key reader. The public key is kept to
     * encrypt the next data key with it, if a refresh for other recipients replaces this one.
     */
    private record EncryptedCopy(SecretKey dataKey, EncryptionKeyInfo info, PublicKey publicKey, long read) {
    }

    private static final SecureRandom secureRandom;
    static {
        SecureRandom rand;
        Provider bcfips = Security.getProvider("BCFIPS");
        if (bcfips != null) {
            // When the BC-FIPS provider is registered, source randomness from its SP 800-90A
            // DRBG so data-key and IV generation stays within the FIPS-validated module.
            // Only registered providers are consulted here to avoid triggering BouncyCastle
            // classpath resolution during class loading (see BcProviderHolder above).
            try {
                rand = SecureRandom.getInstance("DEFAULT", bcfips);
            } catch (NoSuchAlgorithmException nsa) {
                // Deliberately fatal rather than falling back: new SecureRandom() resolves by provider
                // search order and may land outside the validated module, which is exactly what this
                // branch exists to prevent. Registering BCFIPS is an operator asking for FIPS-approved
                // randomness, and a data key or GCM IV drawn from anywhere else leaves no trace at run
                // time -- SP 800-38D only permits a random 96-bit GCM IV from an approved DRBG. Failing
                // class initialization surfaces the misconfiguration at the point it can still be fixed.
                throw new IllegalStateException("The BCFIPS provider is registered but its DEFAULT SP "
                        + "800-90A DRBG could not be obtained; refusing to fall back to a non-FIPS "
                        + "SecureRandom for data-key and IV generation.", nsa);
            }
        } else {
            try {
                rand = SecureRandom.getInstance("NativePRNGNonBlocking");
            } catch (NoSuchAlgorithmException nsa) {
                // Unchanged: on a JVM without NativePRNGNonBlocking the platform default is the
                // long-standing behaviour, and no FIPS guarantee was being claimed on this path.
                rand = new SecureRandom();
            }
        }
        secureRandom = rand;

        // Initial seed
        secureRandom.nextBytes(new byte[IV_LEN]);
    }

    // Thread-local instances for non-thread-safe JCA classes
    private static final FastThreadLocal<Cipher> THREAD_LOCAL_CIPHER = new FastThreadLocal<Cipher>() {
        @Override
        protected Cipher initialValue() throws Exception {
            return createAesGcmCipher();
        }
    };

    /**
     * Creates an AES-GCM cipher, preferring a JDK-provided implementation for performance and broad
     * JVM compatibility. SunJCE is used when present (HotSpot); otherwise the platform default
     * provider is used (e.g. IBMJCE on IBM JDKs), and BouncyCastle is the last resort. The provider
     * is resolved here — lazily, per thread — rather than during class initialization, so a missing
     * or unusual provider surfaces as a normal crypto exception at use time instead of breaking class
     * loading.
     */
    private static Cipher createAesGcmCipher() throws NoSuchAlgorithmException, NoSuchPaddingException {
        Provider sunJce = Security.getProvider("SunJCE");
        if (sunJce != null) {
            return Cipher.getInstance(AESGCM, sunJce);
        }
        try {
            // No explicit provider: let the JVM select its default AES-GCM implementation.
            return Cipher.getInstance(AESGCM);
        } catch (NoSuchAlgorithmException | NoSuchPaddingException e) {
            return Cipher.getInstance(AESGCM, bcProvider());
        }
    }

    private static final FastThreadLocal<KeyGenerator> THREAD_LOCAL_KEY_GENERATOR =
            new FastThreadLocal<KeyGenerator>() {
        @Override
        protected KeyGenerator initialValue() throws Exception {
            KeyGenerator kg = KeyGenerator.getInstance("AES");
            int aesKeyLength = Cipher.getMaxAllowedKeyLength("AES");
            if (aesKeyLength <= 128) {
                log.warn().attr("aesKeyLength", aesKeyLength)
                        .log("AES Cryptographic strength is limited."
                                + " Consider installing JCE Unlimited Strength Jurisdiction Policy Files");
                kg.init(aesKeyLength, secureRandom);
            } else {
                kg.init(256, secureRandom);
            }
            return kg;
        }
    };

    private static Cipher getAesGcmCipher() throws CryptoException {
        try {
            return THREAD_LOCAL_CIPHER.get();
        } catch (Exception e) {
            log.error().exceptionMessage(e).log("Failed to get AES-GCM cipher instance");
            throw new PulsarClientException.CryptoException(e.getMessage());
        }
    }

    private static KeyGenerator getKeyGenerator() throws CryptoException {
        try {
            return THREAD_LOCAL_KEY_GENERATOR.get();
        } catch (Exception e) {
            log.error().exceptionMessage(e).log("Failed to get AES key generator instance");
            throw new PulsarClientException.CryptoException(e.getMessage());
        }
    }

    private static SecretKey generateEncryptionKey() throws CryptoException {
        return getKeyGenerator().generateKey();
    }

    public MessageCryptoBc(String logCtx, boolean keyGenNeeded) {
        this.logCtx = logCtx;
        decryptionKeyCache = Caffeine.newBuilder()
                .expireAfterAccess(4, TimeUnit.HOURS)
                .weigher((SecretKeyCacheKey key, SecretKeySpec value) -> key.encryptedKeyBytes.length
                        + value.getEncoded().length)
                .maximumWeight(10 * 1024 * 1024) // 10MB upperbound
                .build();
        lastDecryptionKeyCache = Caffeine.newBuilder()
                .expireAfterAccess(4, TimeUnit.HOURS)
                .maximumWeight(10 * 1024 * 1024) // 10MB upperbound
                .weigher((String key, SecretKey value) -> key.length() + value.getEncoded().length)
                .build();
        SecretKey encryptionKey = null;
        if (keyGenNeeded) {
            // Generate data key to encrypt messages
            try {
                encryptionKey = generateEncryptionKey();
            } catch (CryptoException e) {
                // retain same contract as before
                if (e.getCause() instanceof RuntimeException) {
                    throw (RuntimeException) e.getCause();
                } else {
                    throw new RuntimeException(e.getCause());
                }
            }
        }
        dataKey = new DataKey(encryptionKey, Map.of());
    }

    public SecretKey getEncryptionKey() {
        return dataKey.key();
    }

    public static PublicKey loadPublicKey(byte[] keyBytes) throws Exception {
        Reader keyReader = new StringReader(new String(keyBytes));
        PublicKey publicKey;
        try (PEMParser pemReader = new PEMParser(keyReader)) {
            Object pemObj = pemReader.readObject();
            JcaPEMKeyConverter pemConverter = new JcaPEMKeyConverter().setProvider(bcProvider());
            SubjectPublicKeyInfo keyInfo;
            X9ECParameters ecParam = null;

            if (pemObj instanceof ASN1ObjectIdentifier) {
                // make sure this is EC Parameter we're handling. In which case
                // we'll store it and read the next object which should be our
                // EC Public Key
                ASN1ObjectIdentifier ecOID = (ASN1ObjectIdentifier) pemObj;
                ecParam = ECNamedCurveTable.getByOID(ecOID);
                if (ecParam == null) {
                    throw new PEMException("Unable to find EC Parameter for the given curve oid: " + ecOID.getId());
                }
                pemObj = pemReader.readObject();
            } else if (pemObj instanceof X9ECParameters) {
                ecParam = (X9ECParameters) pemObj;
                pemObj = pemReader.readObject();
            }

            if (pemObj instanceof X509CertificateHolder) {
                keyInfo = ((X509CertificateHolder) pemObj).getSubjectPublicKeyInfo();
            } else {
                keyInfo = (SubjectPublicKeyInfo) pemObj;
            }
            publicKey = pemConverter.getPublicKey(keyInfo);

            if (ecParam != null && ECDSA.equals(publicKey.getAlgorithm())) {
                ECParameterSpec ecSpec = new ECParameterSpec(ecParam.getCurve(), ecParam.getG(), ecParam.getN(),
                        ecParam.getH(), ecParam.getSeed());
                KeyFactory keyFactory = KeyFactory.getInstance(ECDSA, bcProvider());
                ECPublicKeySpec keySpec = new ECPublicKeySpec(((ECPublicKey) publicKey).getQ(), ecSpec);
                publicKey = keyFactory.generatePublic(keySpec);
            }
        } catch (IOException | NoSuchAlgorithmException | InvalidKeySpecException e) {
            throw new Exception(e);
        }
        return publicKey;
    }

    private static PrivateKey loadPrivateKey(byte[] keyBytes) throws Exception {
        Reader keyReader = new StringReader(new String(keyBytes));
        PrivateKey privateKey = null;
        try (PEMParser pemReader = new PEMParser(keyReader)) {
            X9ECParameters ecParam = null;

            Object pemObj = pemReader.readObject();

            if (pemObj instanceof ASN1ObjectIdentifier) {
                // make sure this is EC Parameter we're handling. In which case
                // we'll store it and read the next object which should be our
                // EC Private Key
                ASN1ObjectIdentifier ecOID = (ASN1ObjectIdentifier) pemObj;
                ecParam = ECNamedCurveTable.getByOID(ecOID);
                if (ecParam == null) {
                    throw new PEMException("Unable to find EC Parameter for the given curve oid: " + ecOID.getId());
                }
                pemObj = pemReader.readObject();
            } else if (pemObj instanceof X9ECParameters) {
                ecParam = (X9ECParameters) pemObj;
                pemObj = pemReader.readObject();
            }

            if (pemObj instanceof PEMKeyPair) {
                PrivateKeyInfo pKeyInfo = ((PEMKeyPair) pemObj).getPrivateKeyInfo();
                JcaPEMKeyConverter pemConverter = new JcaPEMKeyConverter().setProvider(bcProvider());
                privateKey = pemConverter.getPrivateKey(pKeyInfo);
            } else if (pemObj instanceof PrivateKeyInfo) {
                JcaPEMKeyConverter pemConverter = new JcaPEMKeyConverter().setProvider(bcProvider());
                privateKey = pemConverter.getPrivateKey((PrivateKeyInfo) pemObj);
            }

            // if our private key is EC type and we have parameters specified
            // then we need to set it accordingly
            if (ecParam != null && ECDSA.equals(privateKey.getAlgorithm())) {
                ECParameterSpec ecSpec = new ECParameterSpec(ecParam.getCurve(), ecParam.getG(), ecParam.getN(),
                        ecParam.getH(), ecParam.getSeed());
                KeyFactory keyFactory = KeyFactory.getInstance(ECDSA, bcProvider());
                ECPrivateKeySpec keySpec = new ECPrivateKeySpec(((ECPrivateKey) privateKey).getS(), ecSpec);
                privateKey = keyFactory.generatePrivate(keySpec);
            }

        } catch (IOException e) {
            throw new Exception(e);
        }
        return privateKey;
    }

    /*
     * Encrypt data key using the public key(s) in the argument. <p> If more than one key name is specified, data key is
     * encrypted using each of those keys. If the public key is expired or changed, application is responsible to remove
     * the old key and add the new key <p> Each call creates a new data key. It is only used once it is encrypted for
     * all key names; if that fails, the previous data key stays in use. <p>
     *
     * @param keyNames List of public keys to encrypt data key
     *
     * @param keyReader Implementation to read the key values
     *
     */
    @Override
    public void addPublicKeyCipher(Set<String> keyNames, CryptoKeyReader keyReader) throws CryptoException {
        SecretKey newKey = generateEncryptionKey();
        Set<String> removed = new HashSet<>();
        long read;
        synchronized (dataKeyLock) {
            read = ++lastRead;
            removedDuringReads.add(removed);
            if (dataKey.key() == null) {
                // There is no data key to keep, so messages can use this one also if a key can't be read now
                dataKey = new DataKey(newKey, Map.of());
            }
        }
        try {
            Map<String, EncryptedCopy> encryptedCopies = new HashMap<>();
            for (String keyName : keyNames) {
                encryptedCopies.put(keyName, readPublicKeyAndEncrypt(newKey, keyName, keyReader, read));
            }
            synchronized (dataKeyLock) {
                encryptedCopies.keySet().removeAll(removed);
                publish(read > publishedRefresh ? newKey : dataKey.key(), encryptedCopies);
                publishedRefresh = Math.max(read, publishedRefresh);
            }
        } catch (Throwable t) {
            if (!dataKey.encryptedCopies().isEmpty()) {
                log.warn().attr("logCtx", logCtx).exceptionMessage(t)
                        .log("Failed to replace the data key. The previous one stays in use");
            }
            throw t;
        } finally {
            synchronized (dataKeyLock) {
                removedDuringReads.remove(removed);
            }
        }
    }

    /**
     * Reads the public keys that the current data key isn't encrypted for yet, and adds the encrypted copies.
     *
     * @return the data key with copies for all the key names. It is consistent also when the data key is replaced
     *         meanwhile; only the message that needed the copies uses it then.
     */
    private DataKey addMissingCopies(List<String> keyNames, CryptoKeyReader keyReader) throws CryptoException {
        Set<String> removed = new HashSet<>();
        DataKey current;
        long read;
        synchronized (dataKeyLock) {
            current = dataKey;
            read = ++lastRead;
            removedDuringReads.add(removed);
        }
        try {
            Map<String, EncryptedCopy> missingCopies = new HashMap<>();
            for (String keyName : keyNames) {
                if (!current.encryptedCopies().containsKey(keyName)) {
                    missingCopies.put(keyName, readPublicKeyAndEncrypt(current.key(), keyName, keyReader, read));
                }
            }
            Map<String, EncryptedCopy> encryptedCopies = new HashMap<>(current.encryptedCopies());
            encryptedCopies.putAll(missingCopies);
            synchronized (dataKeyLock) {
                missingCopies.keySet().removeAll(removed);
                publish(dataKey.key(), missingCopies);
            }
            return new DataKey(current.key(), encryptedCopies);
        } finally {
            synchronized (dataKeyLock) {
                removedDuringReads.remove(removed);
            }
        }
    }

    /**
     * Replaces the data key, or only adds copies if it is the current one. The recipients of the current data key are
     * kept. Must be called with the lock.
     */
    private void publish(SecretKey key, Map<String, EncryptedCopy> newCopies) throws CryptoException {
        Map<String, EncryptedCopy> encryptedCopies = new HashMap<>(dataKey.encryptedCopies());
        newCopies.forEach((keyName, newCopy) -> encryptedCopies.merge(keyName, newCopy,
                (copy, other) -> other.read() > copy.read() ? other : copy));
        for (Map.Entry<String, EncryptedCopy> entry : encryptedCopies.entrySet()) {
            EncryptedCopy copy = entry.getValue();
            if (copy.dataKey() != key) {
                entry.setValue(encryptDataKey(key, entry.getKey(), copy.publicKey(), copy.info().getMetadata(),
                        copy.read()));
            }
        }
        dataKey = new DataKey(key, Map.copyOf(encryptedCopies));
    }

    private EncryptedCopy readPublicKeyAndEncrypt(SecretKey key, String keyName, CryptoKeyReader keyReader, long read)
            throws CryptoException {
        if (keyName == null || keyReader == null) {
            throw new PulsarClientException.CryptoException("Keyname or KeyReader is null");
        }

        // Read the public key and its info using callback
        EncryptionKeyInfo keyInfo = keyReader.getPublicKey(keyName, null);

        PublicKey pubKey;
        Map<String, String> metadata;
        try {
            // The key reader can change its metadata later, which would no longer belong to this key
            metadata = keyInfo.getMetadata() != null ? new LinkedHashMap<>(keyInfo.getMetadata()) : null;
            pubKey = loadPublicKey(keyInfo.getKey());
        } catch (Exception e) {
            String msg = logCtx + "Failed to load public key " + keyName + ". " + e.getMessage();
            log.error().exception(e).log(msg);
            throw new PulsarClientException.CryptoException(msg);
        }
        return encryptDataKey(key, keyName, pubKey, metadata, read);
    }

    private EncryptedCopy encryptDataKey(SecretKey key, String keyName, PublicKey pubKey, Map<String, String> metadata,
                                         long read) throws CryptoException {
        Cipher dataKeyCipher;
        byte[] encryptedKey;
        try {
            AlgorithmParameterSpec params = null;
            // Encrypt data key using public key
            if (RSA.equals(pubKey.getAlgorithm())) {
                dataKeyCipher = Cipher.getInstance(RSA_TRANS, bcProvider());
            } else if (ECDSA.equals(pubKey.getAlgorithm())) {
                dataKeyCipher = Cipher.getInstance(ECIES, bcProvider());
                params = createIESParameterSpec();
            } else {
                String msg = logCtx + "Unsupported key type " + pubKey.getAlgorithm() + " for key " + keyName;
                log.error(msg);
                throw new PulsarClientException.CryptoException(msg);
            }
            if (params != null) {
                dataKeyCipher.init(Cipher.ENCRYPT_MODE, pubKey, params);
            } else {
                dataKeyCipher.init(Cipher.ENCRYPT_MODE, pubKey);
            }
            encryptedKey = dataKeyCipher.doFinal(key.getEncoded());
        } catch (IllegalBlockSizeException | BadPaddingException | NoSuchAlgorithmException
                 | NoSuchPaddingException | InvalidKeyException | InvalidAlgorithmParameterException e) {
            log.error().attr("logCtx", logCtx).attr("keyName", keyName)
                    .exception(e).log("Failed to encrypt data key");
            throw new PulsarClientException.CryptoException(e.getMessage());
        }
        return new EncryptedCopy(key, new EncryptionKeyInfo(encryptedKey, metadata), pubKey, read);
    }

    // required since Bouncycastle 1.72 when using ECIES, it is required to pass in an IESParameterSpec
    public static IESParameterSpec createIESParameterSpec() {
        // the IESParameterSpec to use was discovered by debugging BouncyCastle 1.69 and running the
        // test org.apache.pulsar.client.api.SimpleProducerConsumerTest#testCryptoWithChunking
        return new IESParameterSpec(null, null, 128);
    }

    /*
     * Remove a key <p> Remove the key identified by the keyName from the list of keys.<p>
     *
     * @param keyName Unique name to identify the key
     *
     * @return true if succeeded, false otherwise
     */
    @Override
    public boolean removeKeyCipher(String keyName) {
        if (keyName == null) {
            return false;
        }
        synchronized (dataKeyLock) {
            removedDuringReads.forEach(removed -> removed.add(keyName));
            Map<String, EncryptedCopy> encryptedCopies = new HashMap<>(dataKey.encryptedCopies());
            encryptedCopies.remove(keyName);
            dataKey = new DataKey(dataKey.key(), Map.copyOf(encryptedCopies));
        }
        return true;
    }

    /*
     * Encrypt the payload using the data key and update message metadata with the keyname & encrypted data key
     *
     * @param encKeys One or more public keys to encrypt data key
     *
     * @param msgMetadata Message Metadata
     *
     * @param payload Message which needs to be encrypted
     *
     * @return encryptedData if success
     */
    @Override
    public void encrypt(Set<String> encKeys, CryptoKeyReader keyReader,
                        Supplier<MessageMetadata> messageMetadataBuilderSupplier,
                        ByteBuffer payload, ByteBuffer outBuffer) throws PulsarClientException {
        MessageMetadata msgMetadata = messageMetadataBuilderSupplier.get();

        // One copy, since the application could add a key name to the set meanwhile
        List<String> keyNames = List.copyOf(encKeys);
        if (keyNames.isEmpty()) {
            outBuffer.put(payload);
            outBuffer.flip();
            return;
        }

        msgMetadata.clearEncryptionKeys();
        // Read once, so that the message gets the copies of the data key that encrypts it, also during a refresh
        DataKey currentKey = dataKey;
        if (!currentKey.encryptedCopies().keySet().containsAll(keyNames)) {
            // Attempt to load the keys. This will allow us to load keys as soon as
            // a new key is added to producer config
            currentKey = addMissingCopies(keyNames, keyReader);
        }
        // Update message metadata with encrypted data key
        for (String keyName : keyNames) {
            EncryptionKeyInfo keyInfo = currentKey.encryptedCopies().get(keyName).info();
            EncryptionKeys encKey = msgMetadata.addEncryptionKey()
                    .setKey(keyName)
                    .setValue(keyInfo.getKey());
            if (keyInfo.getMetadata() != null) {
                keyInfo.getMetadata().forEach((key, value) -> {
                    encKey.addMetadata()
                            .setKey(key)
                            .setValue(value);
                });
            }
        }

        // Create gcm param
        // TODO: Replace random with counter and periodic refreshing based on timer/counter value
        byte[] iv = new byte[IV_LEN];
        secureRandom.nextBytes(iv);
        GCMParameterSpec gcmParam = new GCMParameterSpec(tagLen, iv);

        // Update message metadata with encryption param
        msgMetadata.setEncryptionParam(iv);

        try {
            // Encrypt the data
            Cipher cipher = getAesGcmCipher();
            cipher.init(Cipher.ENCRYPT_MODE, currentKey.key(), gcmParam);

            int maxLength = cipher.getOutputSize(payload.remaining());
            if (outBuffer.remaining() < maxLength) {
                throw new IllegalArgumentException("Outbuffer has not enough space available");
            }

            int bytesStored = cipher.doFinal(payload, outBuffer);
            outBuffer.flip();
            outBuffer.limit(bytesStored);
        } catch (IllegalBlockSizeException | BadPaddingException | InvalidKeyException
                | InvalidAlgorithmParameterException | ShortBufferException e) {
            log.error().attr("logCtx", logCtx).exception(e).log("Failed to encrypt message");
            throw new PulsarClientException.CryptoException(e.getMessage());
        }
    }

    private SecretKeySpec tryDecryptDataKey(String keyName, byte[] encryptedDataKey, List<KeyValue> encKeyMeta,
            CryptoKeyReader keyReader) {
        Map<String, String> keyMeta = new HashMap<String, String>();
        encKeyMeta.forEach(kv -> {
            keyMeta.put(kv.getKey(), kv.getValue());
        });

        // Read the private key info using callback
        EncryptionKeyInfo keyInfo = keyReader.getPrivateKey(keyName, keyMeta);

        // Convert key from byte to PrivateKey
        PrivateKey privateKey;
        try {
            privateKey = loadPrivateKey(keyInfo.getKey());
            if (privateKey == null) {
                log.error().attr("logCtx", logCtx).attr("keyName", keyName)
                        .log("Failed to load private key");
                return null;
            }
        } catch (Exception e) {
            log.error().attr("logCtx", logCtx).attr("keyName", keyName)
                    .exception(e).log("Failed to decrypt data key to decrypt messages");
            return null;
        }

        // Decrypt data key to decrypt messages
        try {
            AlgorithmParameterSpec params = null;
            Cipher dataKeyCipher;
            // Decrypt data key using private key
            if (RSA.equals(privateKey.getAlgorithm())) {
                dataKeyCipher = Cipher.getInstance(RSA_TRANS, bcProvider());
            } else if (ECDSA.equals(privateKey.getAlgorithm())) {
                dataKeyCipher = Cipher.getInstance(ECIES, bcProvider());
                params = createIESParameterSpec();
            } else {
                log.error().attr("keyType", privateKey.getAlgorithm()).attr("keyName", keyName)
                        .log("Unsupported key type");
                return null;
            }
            if (params != null) {
                dataKeyCipher.init(Cipher.DECRYPT_MODE, privateKey, params);
            } else {
                dataKeyCipher.init(Cipher.DECRYPT_MODE, privateKey);
            }
            byte[] dataKeyValue = dataKeyCipher.doFinal(encryptedDataKey);
            return new SecretKeySpec(dataKeyValue, "AES");

        } catch (Exception e) {
            log.error().attr("logCtx", logCtx).attr("keyName", keyName)
                    .exception(e).log("Failed to decrypt data key to decrypt messages");
            return null;
        }
    }

    private boolean decryptData(SecretKey dataKeySecret, MessageMetadata msgMetadata,
                                ByteBuffer payload, ByteBuffer targetBuffer) {
        // unpack iv and encrypted data
        byte[] iv = msgMetadata.getEncryptionParam();

        GCMParameterSpec gcmParams = new GCMParameterSpec(tagLen, iv);
        try {
            // mark the buffers to allow resetting them in case of decryption failure
            payload.mark();
            targetBuffer.mark();

            Cipher cipher = getAesGcmCipher();
            cipher.init(Cipher.DECRYPT_MODE, dataKeySecret, gcmParams);
            int maxLength = cipher.getOutputSize(payload.remaining());
            if (targetBuffer.remaining() < maxLength) {
                throw new IllegalArgumentException("Target buffer size is too small");
            }
            int decryptedSize = cipher.doFinal(payload, targetBuffer);
            targetBuffer.flip();
            targetBuffer.limit(decryptedSize);
            return true;
        } catch (Exception e) {
            // reset the buffers so that decryption can be retried with the same buffers
            payload.reset();
            targetBuffer.reset();

            log.error().attr("logCtx", logCtx).exceptionMessage(e)
                    .log("Failed to decrypt message");
            return false;
        }
    }

    @Override
    public int getMaxOutputSize(int inputLen) {
        return inputLen + Math.max(inputLen, 512);
    }

    /*
     * Decrypt the payload using the data key. Keys used to encrypt data key can be retrieved from msgMetadata
     *
     * @param msgMetadata Message Metadata
     *
     * @param payload Message which needs to be decrypted
     *
     * @param keyReader KeyReader implementation to retrieve key value
     *
     * @return true if success, false otherwise
     */
    @Override
    public boolean decrypt(Supplier<MessageMetadata> messageMetadataSupplier,
                        ByteBuffer payload, ByteBuffer outBuffer, CryptoKeyReader keyReader) {
        MessageMetadata msgMetadata = messageMetadataSupplier.get();
        String producerName = msgMetadata.hasProducerName() ? msgMetadata.getProducerName() : "__not_set__";

        // Pass 1: Try last used decryption key for this producer
        SecretKey lastKey = lastDecryptionKeyCache.getIfPresent(producerName);
        if (lastKey != null) {
            if (decryptData(lastKey, msgMetadata, payload, outBuffer)) {
                return true;
            } else {
                lastDecryptionKeyCache.invalidate(producerName);
            }
        }

        List<EncryptionKeys> encKeys = msgMetadata.getEncryptionKeysList();
        // Pass 2: Try cached keys (fast path — no CryptoKeyReader calls)
        for (EncryptionKeys encKey : encKeys) {
            SecretKeyCacheKey cacheKey = new SecretKeyCacheKey(encKey.getValue());
            SecretKey cachedKey = decryptionKeyCache.getIfPresent(cacheKey);
            if (cachedKey != null) {
                if (decryptData(cachedKey, msgMetadata, payload, outBuffer)) {
                    lastDecryptionKeyCache.put(producerName, cachedKey);
                    return true;
                }
            }
        }

        // Pass 3: Decrypt data keys via CryptoKeyReader (slow path)
        for (EncryptionKeys encKey : encKeys) {
            SecretKeySpec decryptedKey = tryDecryptDataKey(
                    encKey.getKey(), encKey.getValue(), encKey.getMetadatasList(), keyReader);
            if (decryptedKey != null) {
                SecretKeyCacheKey cacheKey = new SecretKeyCacheKey(encKey.getValue());
                decryptionKeyCache.put(cacheKey, decryptedKey);
                if (decryptData(decryptedKey, msgMetadata, payload, outBuffer)) {
                    lastDecryptionKeyCache.put(producerName, decryptedKey);
                    return true;
                }
            }
        }

        return false;
    }

    // key to be used in the cache
    private static final class SecretKeyCacheKey {
        private final byte[] encryptedKeyBytes;
        private final int hashCode;

        SecretKeyCacheKey(byte[] encryptedKeyBytes) {
            this.encryptedKeyBytes = encryptedKeyBytes.clone();
            this.hashCode = Arrays.hashCode(this.encryptedKeyBytes);
        }

        @Override
        public int hashCode() {
            return hashCode;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof SecretKeyCacheKey)) {
                return false;
            }
            return Arrays.equals(encryptedKeyBytes, ((SecretKeyCacheKey) o).encryptedKeyBytes);
        }
    }
}
