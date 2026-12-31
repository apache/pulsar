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
package org.apache.pulsar.broker.loadbalance.extensions.channel;

import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitState.Owned;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/** The view on the metadata store reads a state that the store has not notified it of. */
@Test(groups = "broker")
public class ServiceUnitStateLatestStateTest extends MockedPulsarServiceBaseTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private static final String BUNDLE = "public/default/0x00000000_0xffffffff";
    private static final String PATH = ServiceUnitStateMetadataStoreTableViewImpl.PATH_PREFIX + "/" + BUNDLE;

    @BeforeMethod
    @Override
    protected void setup() throws Exception {
        super.internalSetup();
    }

    @AfterMethod(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @Test(timeOut = 60_000)
    public void testMetadataStoreViewWithoutNotifications() throws Exception {
        MetadataStoreExtended store = pulsar.getLocalMetadataStore();
        ServiceUnitStateData before = new ServiceUnitStateData(Owned, "broker-1:8080", 1);
        ServiceUnitStateData after = new ServiceUnitStateData(Owned, "broker-2:8080", "broker-1:8080", 2);
        write(store, before);
        // The store without notifications: the view keeps what it has read at its start.
        MetadataStoreExtended silentStore = mock(MetadataStoreExtended.class, delegatesTo(store));
        Runnable nothingToCancel = () -> { };
        doReturn(nothingToCancel).when(silentStore).registerCancellableListener(any());
        PulsarService broker = mock(PulsarService.class, delegatesTo(pulsar));
        doReturn(silentStore).when(broker).getLocalMetadataStore();
        try (ServiceUnitStateMetadataStoreTableViewImpl view = new ServiceUnitStateMetadataStoreTableViewImpl()) {
            view.start(broker, (key, data) -> { }, (key, data) -> { }, (key, data) -> { });
            assertThat(view.get(BUNDLE)).isEqualTo(before);

            write(store, after);
            assertThat(view.getLatestAsync(BUNDLE, TIMEOUT)).as("the latest state").succeedsWithin(TIMEOUT)
                    .isEqualTo(after);
            assertThat(view.get(BUNDLE)).as("the state in the view, which was not notified").isEqualTo(before);

            store.delete(PATH, Optional.empty()).get(10, TimeUnit.SECONDS);
            assertThat(view.getLatestAsync(BUNDLE, TIMEOUT)).as("the latest state of a deleted entry")
                    .succeedsWithin(TIMEOUT).isNull();

            doReturn(CompletableFuture.failedFuture(new MetadataStoreException("injected")))
                    .when(silentStore).sync(PATH);
            assertThat(view.getLatestAsync(BUNDLE, TIMEOUT)).as("the latest state when the store fails")
                    .failsWithin(TIMEOUT);
            doReturn(new CompletableFuture<Void>()).when(silentStore).sync(PATH);
            assertThat(view.getLatestAsync(BUNDLE, Duration.ofMillis(100)))
                    .as("the latest state when the store does not answer").failsWithin(TIMEOUT);
        }
    }

    private static void write(MetadataStoreExtended store, ServiceUnitStateData data) throws Exception {
        store.put(PATH, ObjectMapperFactory.getMapper().writer().writeValueAsBytes(data), Optional.empty())
                .get(10, TimeUnit.SECONDS);
    }
}
