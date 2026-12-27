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
package org.apache.pulsar.broker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.testng.Assert.fail;
import static org.testng.AssertJUnit.assertFalse;
import static org.testng.AssertJUnit.assertNull;
import static org.testng.AssertJUnit.assertTrue;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.broker.loadbalance.LoadManager;
import org.apache.pulsar.broker.loadbalance.LoadSheddingTask;
import org.apache.pulsar.broker.namespace.NamespaceService;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@CustomLog
@Test(groups = "broker")
public class PulsarServiceCloseTest extends MockedPulsarServiceBaseTest {

    @BeforeClass
    @Override
    protected void setup() throws Exception {
        super.internalSetup();
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @Override
    protected ServiceConfiguration getDefaultConf() {
        ServiceConfiguration conf = super.getDefaultConf();
        conf.setBrokerShutdownTimeoutMs(1000 * 60 * 5);
        conf.setLoadBalancerSheddingIntervalMinutes(30);
        return conf;
    }

    @Test(timeOut = 30_000)
    public void closeInTimeTest() throws Exception {
        LoadSheddingTask task = pulsar.getLoadSheddingTask();

        {
            assertFalse((boolean) FieldUtils.readField(task, "isCancel", true));
            ScheduledFuture<?> loadSheddingFuture = (ScheduledFuture<?>) FieldUtils.readField(task, "future", true);
            assertFalse(loadSheddingFuture.isCancelled());
        }

        // The pulsar service is not used, so it should be closed gracefully in short time.
        pulsar.close();

        {
            assertTrue((boolean) FieldUtils.readField(task, "isCancel", true));
            ScheduledFuture<?> loadSheddingFuture = (ScheduledFuture<?>) FieldUtils.readField(task, "future", true);
            assertTrue(loadSheddingFuture.isCancelled());
        }
    }

    @Test(timeOut = 30_000)
    public void testClosePreservesWrappedServerException() {
        var metadataNotFoundException = new PulsarServerException.NotFoundException("Missing metadata during shutdown");
        PulsarService pulsarService = createServiceWithWrappedCloseFailure(getDefaultConf(), metadataNotFoundException);
        assertThatThrownBy(pulsarService::close).isSameAs(metadataNotFoundException);
    }

    @DataProvider
    public Object[][] shutdownTimeoutOrCancellation() {
        return new Object[][] {{new TimeoutException()}, {new CancellationException()}};
    }

    @Test(dataProvider = "shutdownTimeoutOrCancellation", timeOut = 30_000)
    public void testCloseIgnoresWrappedFailureWithZeroTimeout(Exception timeoutOrCancellation)
            throws PulsarServerException {
        var brokerConfiguration = getDefaultConf();
        brokerConfiguration.setBrokerShutdownTimeoutMs(0);
        createServiceWithWrappedCloseFailure(brokerConfiguration, timeoutOrCancellation).close();
    }

    @Test(dataProvider = "shutdownTimeoutOrCancellation", timeOut = 30_000)
    public void testClosePreservesWrappedFailureWithNonZeroTimeout(Exception timeoutOrCancellation) {
        PulsarService pulsarService = createServiceWithWrappedCloseFailure(getDefaultConf(), timeoutOrCancellation);
        assertThatThrownBy(pulsarService::close)
                .isInstanceOf(PulsarServerException.class)
                .cause().isSameAs(timeoutOrCancellation);
    }

    private PulsarService createServiceWithWrappedCloseFailure(
            ServiceConfiguration brokerConfiguration, Exception metadataStoreCloseFailure) {
        return new PulsarService(brokerConfiguration) {
            @Override
            protected CompletableFuture<Void> closeLocalMetadataStore() {
                // Simulate a close step forwarding a previous get() failure before close() calls get() again.
                return CompletableFuture.failedFuture(new ExecutionException(metadataStoreCloseFailure));
            }
        };
    }

    @Test(timeOut = 30_000)
    public void testCloseAsyncDoesNotSuppressTheSameFailure() throws Exception {
        var sharedShutdownFailure = new PulsarServerException("Shutdown failed");
        var namespaceService = mock(NamespaceService.class);
        var loadManager = mock(LoadManager.class);
        // Simulate a close step forwarding the same failure that stop() later throws directly.
        doThrow(PulsarServerException.toUncheckedException(sharedShutdownFailure))
                .doNothing().when(namespaceService).close();
        doThrow(sharedShutdownFailure).doNothing().when(loadManager).stop();

        try (PulsarService pulsarService = new PulsarService(getDefaultConf()) {
            @Override
            public Supplier<NamespaceService> getNamespaceServiceProvider() {
                return () -> namespaceService;
            }
        }) {
            pulsarService.startNamespaceService();
            pulsarService.getLoadManager().set(loadManager);

            var serviceCloseFuture = pulsarService.closeAsync();
            assertThatThrownBy(() -> serviceCloseFuture.get(15, TimeUnit.SECONDS))
                    .cause().isSameAs(sharedShutdownFailure);
            assertThat(sharedShutdownFailure.getSuppressed()).isEmpty();
            verify(loadManager).stop();
            assertThat(pulsarService.getIoEventLoopGroup().isShuttingDown()).isTrue();
        }
    }

    @Test(timeOut = 60_000)
    public void testWaitUntilClosedConcurrentWithCloseAsync() throws Exception {
        // Start closeAsync() - it initiates close and returns a future
        CompletableFuture<Void> closeFuture = pulsar.closeAsync();

        // Start waitUntilClosed() in a separate thread BEFORE close completes.
        // This thread will enter mutex.lock() -> await() and block there,
        // relying on signalAll() to be woken up when close finishes. It isn't a common pool thread, since the close
        // can need the common pool, which can have a single worker.
        @Cleanup("shutdownNow")
        ExecutorService waitExecutor = Executors.newSingleThreadExecutor();
        CompletableFuture<Void> waitFuture = CompletableFuture.runAsync(() -> {
            try {
                pulsar.waitUntilClosed();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
            }
        }, waitExecutor);

        try {
            closeFuture.get(30, TimeUnit.SECONDS);
            waitFuture.get(30, TimeUnit.SECONDS);
        } catch (Exception e) {
            fail("Should not throw exception");
        }
        log.info("waitUntilClosed() returned successfully while closeAsync() was in progress");
    }

    @Test(timeOut = 60_000)
    public void testGetClientAfterCloseThrows() throws Exception {
        pulsar.close();
        try {
            pulsar.getClient();
            fail("getClient() should throw PulsarServerException after close");
        } catch (PulsarServerException e) {
            assertTrue(e.getMessage().contains("Broker is not running"));
        }
    }

    @Test(timeOut = 30_000)
    public void testClientCreationPreventedDuringCloseAsync() throws Exception {
        restartBroker();
        // No client has been created for the restarted broker yet, so the gate below
        // is what refuses creation. Without this the test would pass even if getClient()
        // returned a cached client instead of throwing.
        assertNull(FieldUtils.readField(pulsar, "client", true));

        // Keep the shutdown future instead of dropping it: get() on the composed future
        // waits for shutdown itself, not just closeAsync()'s synchronous section.
        CompletableFuture<Void> closeFuture =
                CompletableFuture.supplyAsync(pulsar::closeAsync).thenCompose(f -> f);
        Awaitility.await().until(() -> !pulsar.isRunning());

        // closeAsync() has flipped the state to Closing, so getClient() must refuse
        // to create a client rather than leaking one past shutdown.
        try {
            pulsar.getClient();
            fail("getClient() should throw PulsarServerException while closing");
        } catch (PulsarServerException e) {
            assertTrue(e.getMessage().contains("Broker is not running"));
        }

        closeFuture.get(30, TimeUnit.SECONDS);
        pulsar.waitUntilClosed();
        try {
            pulsar.getClient();
            fail("getClient() should throw PulsarServerException after close");
        } catch (PulsarServerException e) {
            assertTrue(e.getMessage().contains("Broker is not running"));
        }
    }
}
