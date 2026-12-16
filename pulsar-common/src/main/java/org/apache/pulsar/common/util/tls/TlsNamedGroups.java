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
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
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
 * <p>Configured groups that a TLS engine does not support are skipped with a warning, matching how the JDK
 * treats unknown names in {@code jdk.tls.namedGroups}. When none of the configured groups is supported, the
 * TLS context cannot negotiate any key exchange, so the build fails instead of starting a listener that rejects
 * every handshake.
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
    // The same for JSSE providers that do not report their supported groups, keyed by provider and group.
    private static final Map<String, Boolean> PROBED_SUPPORT = new ConcurrentHashMap<>();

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
     * Keep the configured groups that the given JSSE {@link SSLContext} supports, in the configured order.
     *
     * <p>When the provider does not report its supported groups (Conscrypt returns {@code null}), each group
     * is probed by producing a ClientHello offering only that group, which fails for a group the provider
     * does not know.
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
        String[] supported = getNamedGroups(sslContext.getSupportedSSLParameters());
        if (supported == null) {
            String providerName = sslContext.getProvider().getName();
            return filter(namedGroups, group -> PROBED_SUPPORT.computeIfAbsent(
                    providerName + '/' + group, key -> probeClientHello(sslContext, group)), providerName);
        }
        List<String> supportedLowerCase = new ArrayList<>(supported.length);
        for (String group : supported) {
            supportedLowerCase.add(group.toLowerCase(Locale.ROOT));
        }
        // JSSE group names are case-insensitive (for example X25519MLKEM768 and x25519).
        return filter(namedGroups, group -> supportedLowerCase.contains(group.toLowerCase(Locale.ROOT)),
                sslContext.getProvider().getName());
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

    private static boolean probeClientHello(SSLContext sslContext, String group) {
        try {
            SSLEngine engine = sslContext.createSSLEngine();
            engine.setUseClientMode(true);
            SSLParameters parameters = engine.getSSLParameters();
            setNamedGroups(parameters, new String[] {group});
            engine.setSSLParameters(parameters);
            engine.beginHandshake();
            ByteBuffer out = ByteBuffer.allocate(engine.getSession().getPacketBufferSize());
            engine.wrap(ByteBuffer.allocate(0), out);
            engine.closeOutbound();
            return out.position() > 0;
        } catch (Exception e) {
            return false;
        }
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

    private static List<String> filter(List<String> namedGroups, GroupSupport support, String engine) {
        List<String> accepted = new ArrayList<>(namedGroups.size());
        List<String> skipped = new ArrayList<>();
        for (String group : namedGroups) {
            if (support.isSupported(group)) {
                accepted.add(group);
            } else {
                skipped.add(group);
            }
        }
        if (accepted.isEmpty()) {
            throw new IllegalArgumentException("None of the configured TLS named groups " + namedGroups
                    + " is supported by the " + engine + " TLS engine");
        }
        if (!skipped.isEmpty()) {
            log.warn().attr("engine", engine).attr("skipped", skipped).attr("used", accepted)
                    .log("Skipping TLS named groups that the TLS engine does not support");
        }
        return List.copyOf(accepted);
    }
}
