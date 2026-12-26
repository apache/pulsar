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
package org.apache.pulsar.common.util.tls;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import io.netty.handler.ssl.OpenSsl;
import java.nio.ByteBuffer;
import java.security.Provider;
import java.util.List;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import org.testng.SkipException;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Which TLS named groups {@link TlsNamedGroups} reports as supported by a JSSE provider: the platform
 * provider, Conscrypt and BCJSSE, which differ in how they treat a group name they do not know.
 */
public class TlsNamedGroupsTest {

    @BeforeClass
    public void requireNamedGroupsApi() {
        if (!TlsNamedGroups.isSslParametersNamedGroupsSupported()) {
            throw new SkipException("SSLParameters named groups need Java 20+");
        }
    }

    @DataProvider
    public static Object[][] jsseProviders() {
        return new Object[][] {{null}, {"Conscrypt"}, {JcaProviders.BC_JSSE}};
    }

    private static SSLContext context(String jsseProvider) throws Exception {
        if (jsseProvider == null) {
            return SSLContext.getDefault();
        }
        if ("Conscrypt".equals(jsseProvider) && !JcaProviders.ensureConscryptRegistered()) {
            throw new SkipException("Conscrypt is not usable on this platform");
        }
        Provider provider = JcaProviders.resolveNamedProvider(jsseProvider);
        SSLContext context = SSLContext.getInstance("TLS", provider);
        context.init(null, null, null);
        return context;
    }

    /**
     * The JDK provider and BCJSSE accept a group name they do not know and leave it out of the handshake, so
     * a ClientHello is produced either way; only its {@code supported_groups} extension tells them apart.
     */
    @Test(dataProvider = "jsseProviders")
    public void unknownGroupIsNotSupported(String jsseProvider) throws Exception {
        SSLContext context = context(jsseProvider);
        assertThatThrownBy(() -> TlsNamedGroups.filterSupported(context, List.of("NoSuchGroup")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("NoSuchGroup");
        assertThat(TlsNamedGroups.filterSupported(context, List.of("NoSuchGroup", "x25519", "AlsoNoGroup",
                "secp256r1")))
                .as("the supported groups stay, in the configured order")
                .containsExactly("x25519", "secp256r1");
    }

    /**
     * Group names are matched case-insensitively: a name the provider does not accept as written is passed in
     * its JSSE standard spelling. The JDK provider matches names case-insensitively and keeps the configured
     * spelling, Conscrypt accepts {@code X25519} but knows {@code secp256r1} only in lower case.
     */
    @Test
    public void groupNamesAreMatchedCaseInsensitively() throws Exception {
        assertThat(TlsNamedGroups.filterSupported(context(null), List.of("X25519", "SECP256R1")))
                .containsExactly("X25519", "SECP256R1");
        assertThat(TlsNamedGroups.filterSupported(context("Conscrypt"), List.of("SECP256R1", "X25519")))
                .containsExactly("secp256r1", "X25519");
    }

    /**
     * OpenSSL accepts {@code X25519MLKEM768} in any case but {@code secp256r1} only in lower case, so an
     * upper-case classical group would otherwise be skipped and leave a hybrid-only list limited to TLS 1.3.
     */
    @Test
    public void groupNamesAreMatchedCaseInsensitivelyByOpenSsl() {
        if (!OpenSsl.isAvailable()) {
            throw new SkipException("Netty's OpenSSL engine is not available on this platform");
        }
        List<String> groups = TlsNamedGroups.filterSupportedByOpenSsl(List.of("X25519MLKEM768", "SECP256R1"));
        assertThat(groups).containsExactly("X25519MLKEM768", "secp256r1");
        assertThat(TlsNamedGroups.requiresTls13(groups)).isFalse();
    }

    /** The OpenSSL aliases of a NIST curve and its standard name in any case are the same group. */
    @Test
    public void aliasesOfOneGroupAreUsedOnce() throws Exception {
        List<String> spellings = List.of("secp256r1", "P-256", "prime256v1", "SECP256R1");
        assertThat(TlsNamedGroups.filterSupported(context(null), spellings)).containsExactly("secp256r1");
        if (OpenSsl.isAvailable()) {
            assertThat(TlsNamedGroups.filterSupportedByOpenSsl(spellings)).containsExactly("secp256r1");
        }
    }

    @Test
    public void standardNamesAreTriedAfterTheConfiguredSpelling() {
        assertThat(TlsNamedGroups.engineSpellings("SECP256R1")).containsExactly("SECP256R1", "secp256r1");
        assertThat(TlsNamedGroups.engineSpellings("P-256")).containsExactly("P-256", "secp256r1", "p-256");
        assertThat(TlsNamedGroups.engineSpellings("x25519mlkem768"))
                .containsExactly("x25519mlkem768", "X25519MLKEM768");
        assertThat(TlsNamedGroups.engineSpellings("SomeFutureGroup"))
                .containsExactly("SomeFutureGroup", "somefuturegroup");
    }

    /**
     * A repeated group is an error for {@code SSLParameters.setNamedGroups}, so it is dropped while the groups
     * are resolved, as is a repetition that differs only in case.
     */
    @Test(dataProvider = "jsseProviders")
    public void duplicateGroupsAreUsedOnce(String jsseProvider) throws Exception {
        List<String> groups = TlsNamedGroups.filterSupported(context(jsseProvider),
                List.of("x25519", "secp256r1", "x25519", "X25519", "NoSuchGroup", "NoSuchGroup"));
        assertThat(groups).containsExactly("x25519", "secp256r1");
        // The result is what every engine of the context is given.
        TlsNamedGroups.setNamedGroups(new SSLParameters(), groups.toArray(new String[0]));
    }

    @Test
    public void duplicateGroupsAreUsedOnceByOpenSsl() {
        if (!OpenSsl.isAvailable()) {
            throw new SkipException("Netty's OpenSSL engine is not available on this platform");
        }
        assertThat(TlsNamedGroups.filterSupportedByOpenSsl(List.of("x25519", "secp256r1", "x25519", "X25519")))
                .containsExactly("x25519", "secp256r1");
    }

    /**
     * A name that has no known code point is supported when the provider, restricted to it, offers exactly
     * one group: Conscrypt takes the OpenSSL curve name as an alias.
     */
    @Test
    public void providerAliasWithoutKnownCodePointIsSupported() throws Exception {
        assertThat(TlsNamedGroups.filterSupported(context("Conscrypt"), List.of("P-256", "NoSuchGroup")))
                .containsExactly("P-256");
    }

    // ---- groups that exist only in TLS 1.3 limit a context to TLS 1.3 ----

    private static final List<String> DEFAULT_PROTOCOLS = List.of("TLSv1.3", "TLSv1.2");

    @DataProvider
    public static Object[][] classicalGroups() {
        return new Object[][] {{"x25519"}, {"X25519"}, {"x448"}, {"secp256r1"}, {"SECP384R1"}, {"secp521r1"},
                {"secp256k1"}, {"sect283k1"}, {"prime256v1"}, {"P-256"}, {"brainpoolP256r1"}, {"ffdhe2048"},
                {"ffdhe8192"}};
    }

    @DataProvider
    public static Object[][] tls13OnlyGroups() {
        return new Object[][] {{"X25519MLKEM768"}, {"x25519mlkem768"}, {"SecP256r1MLKEM768"},
                {"SecP384r1MLKEM1024"}, {"MLKEM768"}, {"MLKEM1024"}, {"X25519Kyber768Draft00"},
                {"brainpoolP256r1tls13"}, {"SomeFutureGroup"}};
    }

    @Test(dataProvider = "classicalGroups")
    public void classicalGroupsAreUsableBeforeTls13(String group) {
        assertThat(TlsNamedGroups.isUsableBeforeTls13(group)).isTrue();
        assertThat(TlsNamedGroups.requiresTls13(List.of("X25519MLKEM768", group))).isFalse();
        assertThat(TlsNamedGroups.enabledProtocols(null, DEFAULT_PROTOCOLS, List.of("X25519MLKEM768", group)))
                .isEqualTo(DEFAULT_PROTOCOLS);
    }

    /** A name that is not known counts as a TLS 1.3 group, which errs on the side of not enabling TLS 1.2. */
    @Test(dataProvider = "tls13OnlyGroups")
    public void postQuantumAndUnknownGroupsNeedTls13(String group) {
        assertThat(TlsNamedGroups.isUsableBeforeTls13(group)).isFalse();
        assertThat(TlsNamedGroups.requiresTls13(List.of(group))).isTrue();
        assertThat(TlsNamedGroups.enabledProtocols(List.of(), DEFAULT_PROTOCOLS, List.of(group)))
                .containsExactly("TLSv1.3");
    }

    @Test
    public void protocolsAreUntouchedWithoutNamedGroups() {
        assertThat(TlsNamedGroups.requiresTls13(List.of())).isFalse();
        assertThat(TlsNamedGroups.enabledProtocols(null, DEFAULT_PROTOCOLS, List.of()))
                .isEqualTo(DEFAULT_PROTOCOLS);
        assertThat(TlsNamedGroups.enabledProtocols(List.of("TLSv1.2"), DEFAULT_PROTOCOLS, List.of()))
                .containsExactly("TLSv1.2");
        assertThat(TlsNamedGroups.enabledProtocols(List.of("TLSv1.2", "TLSv1.1"), DEFAULT_PROTOCOLS,
                List.of("X25519MLKEM768", "x25519")))
                .containsExactly("TLSv1.2", "TLSv1.1");
    }

    @Test
    public void configuredProtocolsBeforeTls13AreRejectedWithTls13OnlyGroups() {
        assertThat(TlsNamedGroups.enabledProtocols(List.of("TLSv1.3"), DEFAULT_PROTOCOLS,
                List.of("X25519MLKEM768")))
                .containsExactly("TLSv1.3");
        assertThatThrownBy(() -> TlsNamedGroups.enabledProtocols(List.of("TLSv1.3", "TLSv1.2"),
                DEFAULT_PROTOCOLS, List.of("X25519MLKEM768", "MLKEM1024")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("[X25519MLKEM768, MLKEM1024]")
                .hasMessageContaining("enable [TLSv1.2]");
        assertThatThrownBy(() -> TlsNamedGroups.enabledProtocols(List.of("TLSv1.1"), DEFAULT_PROTOCOLS,
                List.of("X25519MLKEM768")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void offeredGroupsReadsTheSupportedGroupsExtension() {
        // server_name (0), then supported_groups (10) with a GREASE value, X25519MLKEM768 and x25519.
        ByteBuffer clientHello = clientHello(new int[] {
                0x00, 0x00, 0x00, 0x02, 0x00, 0x00,
                0x00, 0x0a, 0x00, 0x08, 0x00, 0x06, 0x1a, 0x1a, 0x11, 0xec, 0x00, 0x1d});
        assertThat(TlsNamedGroups.offeredGroups(clientHello)).containsExactly(0x11ec, 0x001d);
        assertThat(clientHello.position()).as("the buffer is left untouched").isZero();
    }

    @Test
    public void offeredGroupsIsEmptyWithoutTheExtension() {
        assertThat(TlsNamedGroups.offeredGroups(clientHello(new int[] {0x00, 0x00, 0x00, 0x02, 0x00, 0x00})))
                .isEmpty();
    }

    @Test
    public void offeredGroupsRejectsTruncatedClientHello() {
        ByteBuffer clientHello = clientHello(new int[] {0x00, 0x0a, 0x00, 0x04, 0x00, 0x02, 0x00, 0x1d});
        ByteBuffer truncated = clientHello.duplicate().limit(clientHello.limit() - 3);
        assertThatThrownBy(() -> TlsNamedGroups.offeredGroups(truncated))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TlsNamedGroups.offeredGroups(ByteBuffer.wrap(new byte[] {0x15, 3, 3, 0, 0})))
                .as("not a handshake record")
                .isInstanceOf(IllegalArgumentException.class);
    }

    // A TLS record holding a ClientHello with one cipher suite and the given extension bytes.
    private static ByteBuffer clientHello(int[] extensions) {
        int bodyLength = 2 + 32 + 1 + 2 + 2 + 2 + 2 + extensions.length;
        ByteBuffer record = ByteBuffer.allocate(5 + 4 + bodyLength);
        record.put((byte) 22).putShort((short) 0x0301).putShort((short) (4 + bodyLength));
        record.put((byte) 1).put((byte) 0).putShort((short) bodyLength);
        record.putShort((short) 0x0303).put(new byte[32]);
        record.put((byte) 0);
        record.putShort((short) 2).putShort((short) 0x1301);
        record.put((byte) 1).put((byte) 0);
        record.putShort((short) extensions.length);
        for (int value : extensions) {
            record.put((byte) value);
        }
        return record.flip();
    }
}
