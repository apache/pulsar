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
package org.apache.pulsar.broker.authentication;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import java.net.InetSocketAddress;
import java.security.cert.Certificate;
import java.security.cert.X509Certificate;
import javax.net.ssl.SSLSession;
import javax.security.auth.x500.X500Principal;
import lombok.Cleanup;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.common.api.AuthData;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class AuthenticationProviderTlsTest {

    @DataProvider
    public Object[][] commandAuthData() {
        return new Object[][]{{""}, {"data"}};
    }

    @Test(dataProvider = "commandAuthData")
    public void testAuthStateUsesOnlyTheCertificate(String commandAuthData) throws Exception {
        @Cleanup
        AuthenticationProviderTls provider = new AuthenticationProviderTls();
        provider.initialize(AuthenticationProvider.Context.builder().config(new ServiceConfiguration()).build());
        X509Certificate certificate = mock(X509Certificate.class);
        when(certificate.getSubjectX500Principal()).thenReturn(new X500Principal("CN=client,O=Apache"));
        SSLSession sslSession = mock(SSLSession.class);
        when(sslSession.getPeerCertificates()).thenReturn(new Certificate[]{certificate});
        InetSocketAddress remoteAddress = InetSocketAddress.createUnresolved("localhost", 1234);
        AuthData authData = AuthData.of(commandAuthData.getBytes(UTF_8));

        AuthenticationState authState = provider.newAuthState(authData, remoteAddress, sslSession);
        assertThat(authState.authenticateAsync(authData).get()).isNull();

        assertThat(authState.getAuthRole()).isEqualTo("client");
        AuthenticationDataSource dataSource = authState.getAuthDataSource();
        assertThat(dataSource.getCommandData()).isEmpty();
        assertThat(dataSource.getTlsCertificates()).containsExactly(certificate);
        assertThat(dataSource.getPeerAddress()).isEqualTo(remoteAddress);
    }
}
