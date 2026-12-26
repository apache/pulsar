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
import io.netty.handler.ssl.OpenSsl;
import java.util.List;
import lombok.Cleanup;
import org.apache.logging.log4j.Level;
import org.apache.pulsar.utils.TestLogAppender;
import org.testng.SkipException;
import org.testng.annotations.Test;

/**
 * The TLS named groups in force are logged once for each outcome, since a TLS context can be built for every
 * connection. The logged outcomes are kept for the JVM, so each test uses groups that no other test configures.
 */
@Test(groups = "broker")
public class TlsNamedGroupsLogTest {

    /** The lines that {@link TlsNamedGroups} logs at INFO level and above while the action runs three times. */
    private static List<String> linesOfThreeRuns(Runnable action) throws Exception {
        @Cleanup
        TestLogAppender appender = TestLogAppender.create(TlsNamedGroups.class);
        for (int i = 0; i < 3; i++) {
            action.run();
        }
        return appender.getEvents().stream()
                .filter(event -> event.getLoggerName().equals(TlsNamedGroups.class.getName()))
                .filter(event -> event.getLevel().isMoreSpecificThan(Level.INFO))
                .map(event -> event.getLevel() + " " + event.getMessage().getFormattedMessage())
                .toList();
    }

    private static void requireOpenSsl() {
        if (!OpenSsl.isAvailable()) {
            throw new SkipException("Netty's OpenSSL engine is not available on this platform");
        }
    }

    @Test
    public void groupsInForceAreLoggedOnce() throws Exception {
        requireOpenSsl();
        assertThat(linesOfThreeRuns(() ->
                TlsNamedGroups.filterSupportedByOpenSsl(List.of("secp521r1", "x25519", "secp384r1"))))
                .containsExactly("INFO TLS named groups in force");
        assertThat(linesOfThreeRuns(() ->
                TlsNamedGroups.filterSupportedByOpenSsl(List.of("secp521r1", "secp384r1", "x25519"))))
                .as("another configuration is logged on its own")
                .containsExactly("INFO TLS named groups in force");
    }

    @Test
    public void skippedGroupsAreLoggedOnce() throws Exception {
        requireOpenSsl();
        assertThat(linesOfThreeRuns(() ->
                TlsNamedGroups.filterSupportedByOpenSsl(List.of("x25519", "LoggedOnceNoSuchGroup"))))
                .containsExactly("WARN Skipping TLS named groups that the TLS engine does not support");
    }

    @Test
    public void limitToTls13IsLoggedOnce() throws Exception {
        assertThat(linesOfThreeRuns(() -> TlsNamedGroups.enabledProtocols(null, List.of("TLSv1.3", "TLSv1.2"),
                List.of("LoggedOnceTls13Group"))))
                .containsExactly("INFO The TLS named groups exist only in TLS 1.3; enabling TLS 1.3 only");
    }
}
