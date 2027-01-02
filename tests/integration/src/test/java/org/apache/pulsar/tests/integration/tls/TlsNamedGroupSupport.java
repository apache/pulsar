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
package org.apache.pulsar.tests.integration.tls;

import io.netty.handler.ssl.OpenSsl;
import java.security.Provider;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import javax.net.ssl.SSLContext;
import org.apache.pulsar.common.util.tls.JcaProviders;
import org.apache.pulsar.common.util.tls.TlsNamedGroups;

/**
 * Reports which TLS engines of a JVM implement a TLS named group, for the engines Pulsar selects when no
 * provider is configured.
 *
 * <p>{@link PostQuantumTlsTest} asks this of the test JVM, whose clients it uses, and of the Pulsar image,
 * whose broker and proxy it configures: for the image it copies this class into a container and runs
 * {@link #main}. The class is therefore a single class file that needs only what is in {@code /pulsar/lib}:
 * no nested classes, no test dependencies.
 */
public final class TlsNamedGroupSupport {

    /** Starts every line that {@link #main} prints, to tell them from the JVM's and the logging's output. */
    static final String OUTPUT_PREFIX = "tls-named-group-support:";

    /** The Java version of the JVM. */
    static final String JAVA_VERSION = "java";
    /**
     * Whether the engine of the binary listeners and of the Pulsar and admin clients implements the group:
     * Netty's OpenSSL engine when netty-tcnative is available, else the JDK provider.
     */
    static final String DEFAULT_ENGINE = "defaultEngine";
    /** The name of that engine. */
    static final String DEFAULT_ENGINE_NAME = "defaultEngineName";
    /**
     * Whether the provider of the HTTPS listeners implements the group: Conscrypt when it is usable, else the
     * JDK provider.
     */
    static final String WEB_PROVIDER = "webProvider";
    /** The name of that provider. */
    static final String WEB_PROVIDER_NAME = "webProviderName";
    /** Whether the JDK provider implements the group; the proxy forwards admin requests with it. */
    static final String JDK_PROVIDER = "jdkProvider";

    private TlsNamedGroupSupport() {
    }

    /**
     * @param namedGroup the TLS named group, for example {@code X25519MLKEM768}
     * @return the answers by the keys of this class
     */
    static Map<String, String> probe(String namedGroup) throws Exception {
        Map<String, String> support = new LinkedHashMap<>();
        support.put(JAVA_VERSION, Runtime.version().toString());
        boolean jdk = supportedByProvider(null, namedGroup);
        boolean openSsl = OpenSsl.isAvailable();
        support.put(DEFAULT_ENGINE_NAME, openSsl ? "Netty's OpenSSL engine"
                : "the JDK provider, as Netty's OpenSSL engine is not available");
        support.put(DEFAULT_ENGINE, String.valueOf(openSsl ? supportedByOpenSsl(namedGroup) : jdk));
        Provider conscrypt = JcaProviders.CONSCRYPT_PROVIDER;
        support.put(WEB_PROVIDER_NAME, conscrypt != null ? "Conscrypt"
                : "the JDK provider, as Conscrypt is not usable");
        support.put(WEB_PROVIDER, String.valueOf(conscrypt != null ? supportedByProvider(conscrypt, namedGroup)
                : jdk));
        support.put(JDK_PROVIDER, String.valueOf(jdk));
        return support;
    }

    private static boolean supportedByOpenSsl(String namedGroup) {
        try {
            TlsNamedGroups.filterSupportedByOpenSsl(List.of(namedGroup));
            return true;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    /**
     * @param provider the JSSE provider, or {@code null} for the JDK's default
     */
    static boolean supportedByProvider(Provider provider, String namedGroup) throws Exception {
        if (!TlsNamedGroups.isSslParametersNamedGroupsSupported()) {
            return false;
        }
        SSLContext context;
        if (provider == null) {
            context = SSLContext.getDefault();
        } else {
            context = SSLContext.getInstance("TLS", provider);
            context.init(null, null, null);
        }
        try {
            TlsNamedGroups.filterSupported(context, List.of(namedGroup));
            return true;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    /**
     * Print the answers for the named group given as the only argument, one {@code key=value} per line after
     * {@link #OUTPUT_PREFIX}.
     */
    public static void main(String[] args) throws Exception {
        for (Map.Entry<String, String> entry : probe(args[0]).entrySet()) {
            System.out.println(OUTPUT_PREFIX + entry.getKey() + "=" + entry.getValue());
        }
    }
}
