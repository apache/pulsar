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
package org.apache.pulsar.functions.instance.state;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.expectThrows;
import java.io.IOException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeoutException;
import org.apache.bookkeeper.clients.admin.StorageAdminClient;
import org.apache.bookkeeper.clients.exceptions.StreamNotFoundException;
import org.apache.bookkeeper.common.concurrent.FutureUtils;
import org.apache.bookkeeper.stream.proto.StreamConfiguration;
import org.apache.bookkeeper.stream.proto.StreamProperties;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Unit test {@link BKStateStoreProviderImpl}.
 */
public class BKStateStoreProviderImplTest {

    private StorageAdminClient adminClient;
    private BKStateStoreProviderImpl provider;

    @BeforeMethod
    public void setup() {
        adminClient = mock(StorageAdminClient.class);
        provider = new BKStateStoreProviderImpl();
    }

    @Test
    public void testCreateStateTableWhenTableExists() throws Exception {
        when(adminClient.getStream(anyString(), anyString()))
                .thenReturn(FutureUtils.value(StreamProperties.getDefaultInstance()));

        provider.createStateTable(() -> adminClient, "tenant", "ns", "name", 10000);

        verify(adminClient, never()).createStream(anyString(), anyString(), any(StreamConfiguration.class));
        verify(adminClient).close();
    }

    @Test(timeOut = 30000)
    public void testCreateStateTableFailsWhenGetStreamNeverCompletes() {
        when(adminClient.getStream(anyString(), anyString())).thenReturn(new CompletableFuture<>());

        IOException e = expectThrows(IOException.class,
                () -> provider.createStateTable(() -> adminClient, "tenant", "ns", "name", 200));

        assertEquals(e.getCause().getClass(), TimeoutException.class);
        verify(adminClient).close();
    }

    @Test(timeOut = 30000)
    public void testCreateStateTableFailsWhenCreateStreamNeverCompletes() {
        when(adminClient.getStream(anyString(), anyString()))
                .thenReturn(FutureUtils.exception(new StreamNotFoundException("name")));
        when(adminClient.createStream(anyString(), anyString(), any(StreamConfiguration.class)))
                .thenReturn(new CompletableFuture<>());

        IOException e = expectThrows(IOException.class,
                () -> provider.createStateTable(() -> adminClient, "tenant", "ns", "name", 200));

        assertEquals(e.getCause().getClass(), TimeoutException.class);
        verify(adminClient).close();
    }
}
