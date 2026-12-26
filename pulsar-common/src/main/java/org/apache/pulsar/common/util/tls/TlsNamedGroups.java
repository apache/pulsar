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

import io.netty.handler.ssl.OpenSslContextOption;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.SslProvider;
import io.netty.util.ReferenceCountUtil;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLParameters;
import lombok.CustomLog;

/**
 * Support for configuring the TLS key exchange groups ({@code supported_groups}), which select the
 * post-quantum hybrid key exchange such as {@code X25519MLKEM768}.
 *
 * <p>The JDK engine and JSSE providers such as Conscrypt take the groups per engine through
 * {@code SSLParameters.setNamedGroups}, which exists from Java 20. Pulsar's client-side modules are compiled
 * for Java 17, so the accessors are looked up reflectively. Netty's OpenSSL engine takes them per context
 * through {@link OpenSslContextOption#GROUPS}.
 *
 * <p>Group names are matched case-insensitively, and the OpenSSL aliases of the NIST curves ({@code P-256},
 * {@code prime256v1}) are accepted on every engine: a configured name that an engine does not accept as written
 * is tried in its JSSE standard spelling ({@code secp256r1}, {@code X25519MLKEM768}) and in lower case, since
 * the engines differ in the spellings they know. The groups in force for a TLS context are logged when
 * a context is built: at INFO level, or as a warning when configured groups were skipped, the first time an
 * engine, configured groups and used groups are seen together, and at DEBUG level after that.
 *
 * <p>Configured groups that a TLS engine does not support are skipped with a warning, matching how the JDK
 * treats unknown names in {@code jdk.tls.namedGroups}. When none of the configured groups is supported, the
 * TLS context cannot negotiate any key exchange, so the build fails instead of starting a listener that rejects
 * every handshake. A group listed more than once is used once, at its first position.
 *
 * <p>JSSE has no API that answers whether a provider supports a group: the named groups of
 * {@code SSLContext.getSupportedSSLParameters()} are {@code null} on Conscrypt and BCJSSE, and on the JDK
 * provider they are the <em>enabled defaults</em> (or {@code jdk.tls.namedGroups}), which leave out groups
 * the provider implements, such as {@code SecP256r1MLKEM768}. Providers also differ in how they treat a name
 * they do not know: Conscrypt rejects it, the JDK provider and BCJSSE drop it without an error. So support is
 * decided by what a provider really <em>offers</em>: a client engine restricted to the one group produces a
 * ClientHello, and the group is supported when its code point is in the {@code supported_groups} extension
 * (see {@link #filterSupported}).
 *
 * <p>The named groups restrict the key exchange of TLS 1.3 only. The post-quantum groups do not exist in
 * TLS 1.2, where an engine restricted to them falls back to a key exchange that uses none of them. A context
 * whose groups in force are all of that kind is therefore limited to TLS 1.3 (see {@link #enabledProtocols}),
 * which is what makes "only post-quantum groups" mean "only post-quantum key exchange".
 */
@CustomLog
public final class TlsNamedGroups {

    private static final MethodHandle GET_NAMED_GROUPS;
    private static final MethodHandle SET_NAMED_GROUPS;

    static {
        MethodHandle getter = null;
        MethodHandle setter = null;
        try {
            MethodHandles.Lookup lookup = MethodHandles.publicLookup();
            getter = lookup.findVirtual(SSLParameters.class, "getNamedGroups",
                    MethodType.methodType(String[].class));
            setter = lookup.findVirtual(SSLParameters.class, "setNamedGroups",
                    MethodType.methodType(void.class, String[].class));
        } catch (NoSuchMethodException | IllegalAccessException e) {
            // Java 17-19: SSLParameters has no named-group accessors.
            getter = null;
            setter = null;
        }
        GET_NAMED_GROUPS = getter;
        SET_NAMED_GROUPS = setter;
    }

    // Whether Netty's OpenSSL engine accepts a group, by the configured name. Probing builds a throwaway
    // context, so the answers are cached; the set of groups a native library supports does not change.
    private static final Map<String, Boolean> OPENSSL_SUPPORT = new ConcurrentHashMap<>();
    // The same for the JSSE providers, by provider and group. Only conclusive answers are kept (see
    // probeClientHello), and the names come from configuration, so the cap is only a safety net.
    private static final int PROBED_SUPPORT_CAPACITY = 1024;
    private static final Map<ProbeKey, Boolean> PROBED_SUPPORT = new ConcurrentHashMap<>();

    private record ProbeKey(String provider, String group) {
    }

    // The outcomes already logged at INFO or WARN. A context can be synthesized for every connection, which
    // must not log a line each time. The cap is a safety net, as for the probes.
    private static final int LOGGED_OUTCOMES_CAPACITY = 1024;
    private static final Set<LoggedOutcome> LOGGED_OUTCOMES = ConcurrentHashMap.newKeySet();

    // The engine is null for the outcome that the groups limit a context to TLS 1.3.
    private record LoggedOutcome(String engine, List<String> configured, List<String> used) {
    }

    /**
     * The TLS {@code supported_groups} code points of the groups Pulsar knows by their JSSE standard names
     * (lower case), as registered in the IANA "TLS Supported Groups" registry and listed in the JDK's
     * {@code sun.security.ssl.NamedGroup}.
     */
    private static final Map<String, Integer> KNOWN_CODE_POINTS = Map.ofEntries(
            Map.entry("secp256r1", 0x0017),
            Map.entry("secp384r1", 0x0018),
            Map.entry("secp521r1", 0x0019),
            Map.entry("x25519", 0x001d),
            Map.entry("x448", 0x001e),
            Map.entry("ffdhe2048", 0x0100),
            Map.entry("ffdhe3072", 0x0101),
            Map.entry("ffdhe4096", 0x0102),
            Map.entry("ffdhe6144", 0x0103),
            Map.entry("ffdhe8192", 0x0104),
            Map.entry("mlkem512", 0x0200),
            Map.entry("mlkem768", 0x0201),
            Map.entry("mlkem1024", 0x0202),
            Map.entry("secp256r1mlkem768", 0x11eb),
            Map.entry("x25519mlkem768", 0x11ec),
            Map.entry("secp384r1mlkem1024", 0x11ed));

    /**
     * The JSSE standard names of the groups Pulsar knows, by their lower-case spelling and by the OpenSSL
     * aliases of the NIST curves. A configured name is matched against this table case-insensitively, and the
     * standard name is tried on an engine that does not accept the name as configured (see
     * {@link #engineSpellings}).
     */
    private static final Map<String, String> STANDARD_NAMES;

    static {
        Map<String, String> standardNames = new HashMap<>();
        for (String name : List.of("secp256r1", "secp384r1", "secp521r1", "x25519", "x448", "ffdhe2048",
                "ffdhe3072", "ffdhe4096", "ffdhe6144", "ffdhe8192", "MLKEM512", "MLKEM768", "MLKEM1024",
                "SecP256r1MLKEM768", "X25519MLKEM768", "SecP384r1MLKEM1024")) {
            standardNames.put(name.toLowerCase(Locale.ROOT), name);
        }
        standardNames.put("p-256", "secp256r1");
        standardNames.put("prime256v1", "secp256r1");
        standardNames.put("p-384", "secp384r1");
        standardNames.put("p-521", "secp521r1");
        STANDARD_NAMES = Map.copyOf(standardNames);
    }

    /**
     * The names of the groups that TLS 1.2 can use for its key exchange (lower case): the elliptic curves
     * and the finite-field groups, by their JSSE standard names and the aliases that OpenSSL and Conscrypt
     * accept. Every other name is taken for a group that only TLS 1.3 has, which is the safe reading of a
     * name this class does not know.
     */
    private static final Pattern USABLE_BEFORE_TLS13 = Pattern.compile(
            "x25519|x448|sec[pt]\\d+[kr]\\d|prime\\d+v\\d|brainpoolp\\d+r\\d|p-\\d+|ffdhe\\d+");

    private static final String TLS13 = "TLSv1.3";
    // The protocol versions before TLS 1.3, by their JSSE names.
    private static final Set<String> PROTOCOLS_BEFORE_TLS13 =
            Set.of("SSLv2Hello", "SSLv3", "TLSv1", "TLSv1.1", "TLSv1.2");

    private static final int TLS_RECORD_HANDSHAKE = 22;
    private static final int TLS_HANDSHAKE_CLIENT_HELLO = 1;
    private static final int TLS_EXTENSION_SUPPORTED_GROUPS = 10;

    private TlsNamedGroups() {
    }

    /**
     * @return whether this JVM can set named groups on {@link SSLParameters} (Java 20 and later)
     */
    public static boolean isSslParametersNamedGroupsSupported() {
        return SET_NAMED_GROUPS != null;
    }

    /**
     * Read the named groups of an {@link SSLParameters}.
     *
     * @param parameters the parameters
     * @return the named groups, or {@code null} when unset or when this JVM has no named-group API
     */
    public static String[] getNamedGroups(SSLParameters parameters) {
        if (GET_NAMED_GROUPS == null) {
            return null;
        }
        try {
            return (String[]) GET_NAMED_GROUPS.invoke(parameters);
        } catch (Throwable t) {
            throw new IllegalStateException("Failed to read the TLS named groups", t);
        }
    }

    /**
     * Set the named groups of an {@link SSLParameters}.
     *
     * @param parameters  the parameters to change
     * @param namedGroups the named groups in preference order
     * @throws IllegalStateException when this JVM has no named-group API (Java 17-19)
     */
    public static void setNamedGroups(SSLParameters parameters, String[] namedGroups) {
        if (SET_NAMED_GROUPS == null) {
            throw new IllegalStateException("Configuring TLS named groups " + Arrays.toString(namedGroups)
                    + " for the JDK TLS engine requires Java 20 or later; this JVM is Java "
                    + Runtime.version().feature() + ". Use the OpenSSL TLS engine, or set the "
                    + "jdk.tls.namedGroups system property instead.");
        }
        try {
            SET_NAMED_GROUPS.invoke(parameters, (Object) namedGroups);
        } catch (Throwable t) {
            throw new IllegalStateException("Failed to set the TLS named groups " + Arrays.toString(namedGroups), t);
        }
    }

    /**
     * Whether TLS 1.2 and older versions can use a group for their key exchange. That holds for the classical
     * elliptic curves and finite-field groups; the post-quantum groups, hybrid or not, exist only in TLS 1.3.
     *
     * @param namedGroup the group name
     * @return whether the group can be negotiated before TLS 1.3; {@code false} for a name that is not known
     */
    public static boolean isUsableBeforeTls13(String namedGroup) {
        return USABLE_BEFORE_TLS13.matcher(namedGroup.toLowerCase(Locale.ROOT)).matches();
    }

    /**
     * Whether a TLS context restricted to the given groups must not negotiate anything older than TLS 1.3:
     * it is restricted, and to groups that only TLS 1.3 has. A TLS 1.2 handshake of such a context would not
     * fail. It would complete with a key exchange outside the configured groups &mdash; RSA or finite-field
     * Diffie-Hellman, or an elliptic curve the engine picks on its own.
     *
     * @param namedGroups the groups in force for the context (the supported ones of the configured groups),
     *                    empty when the context keeps the TLS engine's defaults
     * @return whether the context must be limited to TLS 1.3
     */
    public static boolean requiresTls13(Collection<String> namedGroups) {
        return !namedGroups.isEmpty() && namedGroups.stream().noneMatch(TlsNamedGroups::isUsableBeforeTls13);
    }

    /**
     * The TLS protocol versions to enable for a context with the given named groups in force.
     *
     * <p>They are the configured protocols, or the defaults when none are configured, unless the groups
     * exist only in TLS 1.3 (see {@link #requiresTls13}). Then the defaults are replaced by TLS 1.3 alone, and
     * configured protocols that include an older version are rejected: asking for post-quantum key exchange
     * only and for TLS 1.2 are two settings that exclude each other, and silently dropping either one would
     * hide that. A context without configured groups, or with a classical group among them, is not affected.
     *
     * @param configuredProtocols the configured protocols, or {@code null}/empty when none are configured
     * @param defaultProtocols    the protocols to enable when none are configured
     * @param namedGroups         the groups in force for the context, empty for the TLS engine's defaults
     * @return the protocols to enable
     * @throws IllegalArgumentException when the groups need TLS 1.3 and the configured protocols include an
     *                                  older version
     */
    public static List<String> enabledProtocols(Collection<String> configuredProtocols,
                                                List<String> defaultProtocols, Collection<String> namedGroups) {
        boolean configured = configuredProtocols != null && !configuredProtocols.isEmpty();
        if (!requiresTls13(namedGroups)) {
            return configured ? List.copyOf(configuredProtocols) : defaultProtocols;
        }
        if (!configured) {
            List<String> groups = List.copyOf(namedGroups);
            (isFirstOutcome(null, groups, groups) ? log.info() : log.debug()).attr("namedGroups", namedGroups)
                    .log("The TLS named groups exist only in TLS 1.3; enabling TLS 1.3 only");
            return List.of(TLS13);
        }
        List<String> older = configuredProtocols.stream().filter(PROTOCOLS_BEFORE_TLS13::contains).toList();
        if (!older.isEmpty()) {
            throw new IllegalArgumentException("The TLS named groups " + namedGroups + " exist only in TLS 1.3, "
                    + "but the configured TLS protocols " + configuredProtocols + " enable " + older
                    + ", where the key exchange would use none of these groups. Remove the protocols older than "
                    + TLS13 + ", or add a classical group such as x25519 or secp256r1 to the named groups to "
                    + "allow it for these protocols.");
        }
        return List.copyOf(configuredProtocols);
    }

    /**
     * Keep the configured groups that the given JSSE {@link SSLContext} supports, in the configured order.
     *
     * <p>Each group is probed on the context's provider: a client engine restricted to that one group
     * produces a ClientHello, and the group is supported when the {@code supported_groups} extension offers
     * it. For a name with a known code point (the groups of the JDK, for example {@code X25519MLKEM768}) the
     * extension must hold that code point. A name without a known code point &mdash; a provider's own alias
     * or a group newer than this class &mdash; is supported when the extension offers exactly one group, since
     * the engine was restricted to that name alone. The answer therefore does not depend on which groups the
     * provider enables by default. It is cached per provider and group when it is conclusive: the provider
     * rejected the name, or produced a ClientHello. A probe that failed for another reason counts as
     * unsupported for this call only.
     *
     * @param sslContext  the context whose provider will run the handshakes
     * @param namedGroups the configured groups
     * @return the supported groups, never empty
     * @throws IllegalStateException    when this JVM has no named-group API (Java 17-19)
     * @throws IllegalArgumentException when none of the configured groups is supported
     */
    public static List<String> filterSupported(SSLContext sslContext, List<String> namedGroups) {
        if (!isSslParametersNamedGroupsSupported()) {
            // Fail with the explanatory message rather than silently ignoring the configuration.
            setNamedGroups(new SSLParameters(), namedGroups.toArray(new String[0]));
        }
        String providerName = sslContext.getProvider().getName();
        return filter(namedGroups, group -> isOfferedBy(sslContext, providerName, group), providerName);
    }

    /**
     * The named groups in force for engines of a TLS context that Pulsar synthesizes around a
     * {@code PulsarTlsFactory}'s {@link SSLContext}: those of the factory's {@link SSLParameters} companion
     * when it sets any, else the consumer's configured groups, reduced to what the context's provider supports
     * (see {@link #filterSupported}).
     *
     * <p>A companion with an <em>empty</em> named-groups array is rejected. For {@link SSLParameters} an
     * empty array does not mean "the defaults" ({@code null} does): it leaves an engine without any named
     * group, so TLS 1.3 cannot be negotiated at all and TLS 1.2 is left with the key exchanges that need no
     * named group. The JSSE providers do not even agree on it &mdash; Conscrypt refuses such an engine. As
     * that is the opposite of what restricting the groups is for, it is treated as a mistake of the factory
     * rather than passed on to some engines and replaced by the defaults on others.
     *
     * @param sslContext          the context the engines are created from
     * @param companion           the factory's engine-policy companion, or {@code null} when it supplies none
     * @param consumerNamedGroups the consumer's configured groups, or {@code null}/empty
     * @return the groups to set on every engine, or {@code null} to keep the TLS engine's defaults
     * @throws IllegalArgumentException when the companion's named groups are empty, or the provider supports
     *                                  none of the groups in force
     * @throws IllegalStateException    when groups are in force and this JVM has no named-group API (Java 17-19)
     */
    public static String[] resolveForSynthesis(SSLContext sslContext, SSLParameters companion,
                                               List<String> consumerNamedGroups) {
        String[] companionNamedGroups = companion == null ? null : getNamedGroups(companion);
        if (companionNamedGroups != null && companionNamedGroups.length == 0) {
            throw new IllegalArgumentException("The TLS factory's SSLParameters companion sets an empty array of "
                    + "named groups, which leaves the TLS engines without a key exchange group. Leave the named "
                    + "groups unset (null) to use the configured TLS named groups or the TLS engine's defaults.");
        }
        List<String> namedGroups = companionNamedGroups != null ? List.of(companionNamedGroups)
                : consumerNamedGroups;
        if (namedGroups == null || namedGroups.isEmpty()) {
            return null;
        }
        return filterSupported(sslContext, namedGroups).toArray(new String[0]);
    }

    private static boolean isOfferedBy(SSLContext sslContext, String providerName, String group) {
        // Keyed by the name as configured: the JDK provider matches names case-insensitively, Conscrypt
        // does not.
        ProbeKey key = new ProbeKey(providerName, group);
        Boolean cached = PROBED_SUPPORT.get(key);
        if (cached != null) {
            return cached;
        }
        // Not computeIfAbsent: an inconclusive probe must not be cached, and probing twice is harmless.
        Boolean probed = probeClientHello(sslContext, group);
        if (probed == null) {
            return false;
        }
        if (PROBED_SUPPORT.size() < PROBED_SUPPORT_CAPACITY) {
            PROBED_SUPPORT.put(key, probed);
        }
        return probed;
    }

    /**
     * Keep the configured groups that Netty's OpenSSL engine supports, in the configured order.
     *
     * @param namedGroups the configured groups
     * @return the supported groups, never empty
     * @throws IllegalArgumentException when none of the configured groups is supported
     */
    public static List<String> filterSupportedByOpenSsl(List<String> namedGroups) {
        return filter(namedGroups, group -> OPENSSL_SUPPORT.computeIfAbsent(group, TlsNamedGroups::probeOpenSsl),
                "OpenSSL");
    }

    /**
     * Probe whether a client engine of the context's provider, restricted to the one group, offers it.
     *
     * @return whether the group is offered, or {@code null} when the probe was inconclusive
     */
    private static Boolean probeClientHello(SSLContext sslContext, String group) {
        SSLEngine engine = null;
        try {
            engine = sslContext.createSSLEngine();
            engine.setUseClientMode(true);
            SSLParameters parameters = engine.getSSLParameters();
            // Probe the provider, not the context's defaults: hybrid groups exist only in TLS 1.3, and a
            // context may enable less than its provider supports.
            String[] protocols = Arrays.stream(engine.getSupportedProtocols())
                    .filter(protocol -> protocol.equals("TLSv1.3") || protocol.equals("TLSv1.2"))
                    .toArray(String[]::new);
            if (protocols.length > 0) {
                parameters.setProtocols(protocols);
            }
            setNamedGroups(parameters, new String[] {group});
            try {
                engine.setSSLParameters(parameters);
            } catch (IllegalArgumentException e) {
                // The provider rejects a name it does not know (Conscrypt).
                return false;
            }
            engine.beginHandshake();
            ByteBuffer clientHello = ByteBuffer.allocate(engine.getSession().getPacketBufferSize());
            SSLEngineResult result = engine.wrap(ByteBuffer.allocate(0), clientHello);
            if (result.getStatus() != SSLEngineResult.Status.OK) {
                log.debug().attr("group", group).attr("status", result.getStatus())
                        .log("Inconclusive TLS named group probe: no ClientHello was produced");
                return null;
            }
            clientHello.flip();
            int[] offered = offeredGroups(clientHello);
            Integer codePoint = KNOWN_CODE_POINTS.get(standardName(group).toLowerCase(Locale.ROOT));
            if (codePoint == null) {
                return offered.length == 1;
            }
            return Arrays.stream(offered).anyMatch(offeredGroup -> offeredGroup == codePoint);
        } catch (Exception e) {
            log.debug().attr("group", group).exception(e).log("Inconclusive TLS named group probe");
            return null;
        } finally {
            closeQuietly(engine);
        }
    }

    private static void closeQuietly(SSLEngine engine) {
        if (engine == null) {
            return;
        }
        // Closing both directions is what frees the native state of an engine that never completed a
        // handshake (Conscrypt) without waiting for a finalizer.
        try {
            engine.closeOutbound();
            engine.closeInbound();
        } catch (SSLException | RuntimeException e) {
            // The engine never completed a handshake, so there is no close_notify to wait for.
        }
    }

    /**
     * Read the groups a ClientHello offers in its {@code supported_groups} extension, leaving out the GREASE
     * placeholders of RFC 8701.
     *
     * @param record the TLS record holding the ClientHello
     * @return the offered code points, empty when the extension is absent
     * @throws IllegalArgumentException when the bytes are not a complete ClientHello
     */
    static int[] offeredGroups(ByteBuffer record) {
        try {
            ByteBuffer in = record.duplicate();
            if ((in.get() & 0xff) != TLS_RECORD_HANDSHAKE) {
                throw new IllegalArgumentException("Not a TLS handshake record");
            }
            in.position(in.position() + 2); // legacy record version
            in = slice(in, in.getShort() & 0xffff);
            if ((in.get() & 0xff) != TLS_HANDSHAKE_CLIENT_HELLO) {
                throw new IllegalArgumentException("Not a ClientHello");
            }
            in = slice(in, ((in.get() & 0xff) << 16) | (in.getShort() & 0xffff));
            in.position(in.position() + 2 + 32); // legacy version, random
            in.position(in.position() + 1 + (in.get(in.position()) & 0xff)); // session id
            in.position(in.position() + 2 + (in.getShort(in.position()) & 0xffff)); // cipher suites
            in.position(in.position() + 1 + (in.get(in.position()) & 0xff)); // compression methods
            if (!in.hasRemaining()) {
                return new int[0];
            }
            ByteBuffer extensions = slice(in, in.getShort() & 0xffff);
            while (extensions.hasRemaining()) {
                int type = extensions.getShort() & 0xffff;
                ByteBuffer extension = slice(extensions, extensions.getShort() & 0xffff);
                if (type == TLS_EXTENSION_SUPPORTED_GROUPS) {
                    ByteBuffer groups = slice(extension, extension.getShort() & 0xffff);
                    List<Integer> offered = new ArrayList<>(groups.remaining() / 2);
                    while (groups.hasRemaining()) {
                        int group = groups.getShort() & 0xffff;
                        if (!isGrease(group)) {
                            offered.add(group);
                        }
                    }
                    return offered.stream().mapToInt(Integer::intValue).toArray();
                }
            }
            return new int[0];
        } catch (RuntimeException e) {
            // BufferUnderflowException and the position checks: the record does not hold a whole ClientHello.
            throw new IllegalArgumentException("Malformed TLS ClientHello", e);
        }
    }

    /** Cut the next {@code length} bytes off {@code in} as their own buffer, advancing {@code in} past them. */
    private static ByteBuffer slice(ByteBuffer in, int length) {
        ByteBuffer slice = in.slice(in.position(), length);
        in.position(in.position() + length);
        return slice;
    }

    private static boolean isGrease(int group) {
        return (group & 0x0f0f) == 0x0a0a && (group >> 8) == (group & 0xff);
    }

    private static boolean probeOpenSsl(String group) {
        try {
            // A client context needs no key material; Netty applies the groups with SSL_CTX_set1_groups_list
            // and fails the build when the native library rejects them.
            Object context = SslContextBuilder.forClient()
                    .sslProvider(SslProvider.OPENSSL_REFCNT)
                    .option(OpenSslContextOption.GROUPS, new String[] {group})
                    .build();
            ReferenceCountUtil.release(context);
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    private interface GroupSupport {
        boolean isSupported(String group);
    }

    /**
     * The JSSE standard name of a group, or the name itself when it is not in {@link #STANDARD_NAMES}.
     */
    static String standardName(String group) {
        return STANDARD_NAMES.getOrDefault(group.toLowerCase(Locale.ROOT), group);
    }

    /**
     * The spellings of a configured group to try on an engine, in order: as configured, the JSSE standard
     * name, and lower case. The engines differ in the spellings they accept: the JDK provider matches names
     * case-insensitively, Conscrypt knows {@code secp256r1} only in lower case, and OpenSSL accepts
     * {@code X25519MLKEM768} in any case but {@code secp256r1} only in lower case.
     */
    static Set<String> engineSpellings(String group) {
        Set<String> spellings = new LinkedHashSet<>(3);
        spellings.add(group);
        spellings.add(standardName(group));
        spellings.add(group.toLowerCase(Locale.ROOT));
        return spellings;
    }

    private static List<String> filter(List<String> namedGroups, GroupSupport support, String engine) {
        List<String> accepted = new ArrayList<>(namedGroups.size());
        Set<String> acceptedStandardNames = new HashSet<>();
        Set<String> skipped = new LinkedHashSet<>();
        for (String group : namedGroups) {
            String spelling = engineSpellings(group).stream().filter(support::isSupported).findFirst()
                    .orElse(null);
            if (spelling == null) {
                skipped.add(group);
            } else if (acceptedStandardNames.add(standardName(spelling).toLowerCase(Locale.ROOT))) {
                // A group listed twice keeps its first position. A repeated name is an error for
                // SSLParameters.setNamedGroups, and so is the same group under another spelling or alias on
                // the engines that match names case-insensitively, so both are dropped here.
                accepted.add(spelling);
            }
        }
        if (accepted.isEmpty()) {
            throw new IllegalArgumentException("None of the configured TLS named groups " + namedGroups
                    + " is supported by the " + engine + " TLS engine");
        }
        // Log the groups in force so that they can be confirmed from the logs: a skipped group can leave a
        // context with classical groups only. A repeated outcome is logged at DEBUG level, since some contexts
        // are built for each connection.
        boolean first = isFirstOutcome(engine, List.copyOf(namedGroups), List.copyOf(accepted));
        if (!skipped.isEmpty()) {
            (first ? log.warn() : log.debug()).attr("engine", engine).attr("configured", namedGroups)
                    .attr("skipped", skipped).attr("used", accepted)
                    .log("Skipping TLS named groups that the TLS engine does not support");
        } else {
            (first ? log.info() : log.debug()).attr("engine", engine).attr("configured", namedGroups)
                    .attr("used", accepted)
                    .log("TLS named groups in force");
        }
        return List.copyOf(accepted);
    }

    private static boolean isFirstOutcome(String engine, List<String> configured, List<String> used) {
        return LOGGED_OUTCOMES.size() < LOGGED_OUTCOMES_CAPACITY
                && LOGGED_OUTCOMES.add(new LoggedOutcome(engine, configured, used));
    }
}
