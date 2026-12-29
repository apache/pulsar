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
package org.apache.pulsar.metadata.coordination.impl;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import io.oxia.client.api.AsyncOxiaClient;
import java.time.Duration;
import lombok.Cleanup;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.impl.LocalMemoryMetadataStore;
import org.testng.annotations.Test;

public class MigrationCoordinatorCloseTest {

    private static final String TARGET_URL = "oxia://localhost:6648/default";

    @Test
    public void testCloseClosesOxiaClientOnce() throws Exception {
        @Cleanup
        MetadataStore sourceStore = new LocalMemoryMetadataStore("memory:local",
                MetadataStoreConfig.builder().build());
        AsyncOxiaClient oxiaClient = mock(AsyncOxiaClient.class);

        MigrationCoordinator coordinator =
                new MigrationCoordinator(sourceStore, TARGET_URL, Duration.ofSeconds(1), oxiaClient);
        coordinator.close();
        coordinator.close();

        verify(oxiaClient).close();
    }

    @Test
    public void testCloseWrapsOxiaClientCloseFailure() throws Exception {
        @Cleanup
        MetadataStore sourceStore = new LocalMemoryMetadataStore("memory:local",
                MetadataStoreConfig.builder().build());
        AsyncOxiaClient oxiaClient = mock(AsyncOxiaClient.class);
        doThrow(new IllegalStateException("close failed")).when(oxiaClient).close();

        MigrationCoordinator coordinator =
                new MigrationCoordinator(sourceStore, TARGET_URL, Duration.ofSeconds(1), oxiaClient);

        assertThatThrownBy(coordinator::close)
                .isInstanceOf(MetadataStoreException.class)
                .hasRootCauseMessage("close failed");
        // A failed close is not retried
        coordinator.close();
        verify(oxiaClient).close();
    }
}
