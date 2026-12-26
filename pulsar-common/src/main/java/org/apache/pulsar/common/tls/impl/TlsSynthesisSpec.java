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
package org.apache.pulsar.common.tls.impl;

import java.util.List;
import org.apache.pulsar.common.tls.TlsClientAuthMode;

/**
 * The per-consumer settings the framework bakes into a Netty {@code io.netty.handler.ssl.SslContext} when it
 * synthesizes one from a factory's {@code javax.net.ssl.SSLContext} fallback (PIP-478).
 *
 * <p>Synthesis happens only when a <em>custom</em> factory returns {@code Optional.empty()} for the Netty
 * class but supplies the JDK {@code SSLContext}. In that case the framework does not know the factory's
 * internal {@code TlsPolicy}, so the consumer must supply the role-specific settings its configuration
 * dictates:
 * <ul>
 *   <li><b>Client purposes</b> — {@code enableHostnameVerification}: whether the produced engines verify the
 *       peer hostname ({@code endpointIdentificationAlgorithm = "HTTPS"}). Threaded from the consumer's own
 *       hostname-verification flag ({@code tlsHostnameVerificationEnable} on the client;
 *       {@code tlsHostnameVerificationEnabled} on the proxy&rarr;broker path).</li>
 *   <li><b>Server purposes</b> — {@code clientAuthMode}: whether a client certificate is required
 *       ({@code ClientAuth.REQUIRE}), merely requested ({@code ClientAuth.OPTIONAL}) or not requested
 *       ({@code ClientAuth.NONE}). Resolved from {@code tlsClientAuthMode} and
 *       {@code tlsRequireTrustedClientCertOnConnect}.</li>
 * </ul>
 * The acquisition helper selects which field applies from the purpose's {@link
 * org.apache.pulsar.tls.TlsPurpose#role() role}, so a caller passes only the setting relevant to the
 * purpose it is acquiring via {@link #client(boolean, List)} or {@link #server(TlsClientAuthMode, List)}.
 *
 * <p>Both roles also carry the consumer's <b>TLS named groups</b> ({@code tlsNamedGroups} and its
 * per-component variants), the key exchange groups the synthesized engines are restricted to. They apply
 * when the factory's {@code SSLParameters} companion sets none; a companion that sets named groups wins.
 *
 * @param enableHostnameVerification client-purpose hostname verification (ignored for server purposes)
 * @param clientAuthMode             server-purpose client-auth mode (ignored for client purposes)
 * @param namedGroups                the consumer's TLS key exchange groups in preference order, empty for the
 *                                   TLS engine's defaults
 */
public record TlsSynthesisSpec(boolean enableHostnameVerification, TlsClientAuthMode clientAuthMode,
                               List<String> namedGroups) {

    public TlsSynthesisSpec {
        namedGroups = namedGroups == null ? List.of() : List.copyOf(namedGroups);
    }

    /**
     * A spec without TLS named groups: the synthesized engines keep the TLS engine's default groups.
     *
     * @param enableHostnameVerification client-purpose hostname verification (ignored for server purposes)
     * @param clientAuthMode             server-purpose client-auth mode (ignored for client purposes)
     */
    public TlsSynthesisSpec(boolean enableHostnameVerification, TlsClientAuthMode clientAuthMode) {
        this(enableHostnameVerification, clientAuthMode, List.of());
    }

    /**
     * A client-purpose synthesis spec without TLS named groups.
     *
     * @param enableHostnameVerification whether the synthesized client engines verify the peer hostname
     * @return the spec
     */
    public static TlsSynthesisSpec client(boolean enableHostnameVerification) {
        return client(enableHostnameVerification, List.of());
    }

    /**
     * A client-purpose synthesis spec.
     *
     * @param enableHostnameVerification whether the synthesized client engines verify the peer hostname
     * @param namedGroups                the consumer's TLS key exchange groups in preference order, or
     *                                   {@code null}/empty for the TLS engine's defaults
     * @return the spec
     */
    public static TlsSynthesisSpec client(boolean enableHostnameVerification, List<String> namedGroups) {
        return new TlsSynthesisSpec(enableHostnameVerification, TlsClientAuthMode.NONE, namedGroups);
    }

    /**
     * A server-purpose synthesis spec without TLS named groups.
     *
     * @param clientAuthMode whether the synthesized server context requires, requests or does not request a
     *                       client certificate
     * @return the spec
     */
    public static TlsSynthesisSpec server(TlsClientAuthMode clientAuthMode) {
        return server(clientAuthMode, List.of());
    }

    /**
     * A server-purpose synthesis spec.
     *
     * @param clientAuthMode whether the synthesized server context requires, requests or does not request a
     *                       client certificate
     * @param namedGroups    the consumer's TLS key exchange groups in preference order, or {@code null}/empty
     *                       for the TLS engine's defaults
     * @return the spec
     */
    public static TlsSynthesisSpec server(TlsClientAuthMode clientAuthMode, List<String> namedGroups) {
        return new TlsSynthesisSpec(false, clientAuthMode, namedGroups);
    }
}
