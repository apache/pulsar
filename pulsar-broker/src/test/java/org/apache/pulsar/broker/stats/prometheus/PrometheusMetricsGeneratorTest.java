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
package org.apache.pulsar.broker.stats.prometheus;

import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNotSame;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import com.google.common.util.concurrent.MoreExecutors;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.Unpooled;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.zip.GZIPInputStream;
import org.apache.commons.io.IOUtils;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.testng.annotations.Test;

public class PrometheusMetricsGeneratorTest {

    // reproduce issue #22575
    @Test
    public void testReproducingBufferOverflowExceptionAndEOFExceptionBugsInGzipCompression()
            throws ExecutionException, InterruptedException, IOException {
        PulsarService pulsar = mock(PulsarService.class);
        ServiceConfiguration serviceConfiguration = new ServiceConfiguration();
        when(pulsar.getConfiguration()).thenReturn(serviceConfiguration);

        // generate a random byte buffer which is 8 bytes less than the minimum compress buffer size limit
        // this will trigger the BufferOverflowException bug in writing the gzip trailer
        // it will also trigger another bug in finishing the gzip compression stream when the compress buffer is full
        // which results in EOFException
        Random random = new Random();
        byte[] inputBytes = new byte[8192 - 8];
        random.nextBytes(inputBytes);
        ByteBuf byteBuf = Unpooled.wrappedBuffer(inputBytes);

        PrometheusMetricsGenerator generator =
                new PrometheusMetricsGenerator(pulsar, false, false, false, false, Clock.systemUTC()) {
                    // override the generateMetrics method to return the random byte buffer for gzip compression
                    // instead of the actual metrics
                    @Override
                    protected ByteBuf generateMetrics(List<PrometheusRawMetricsProvider> metricsProviders) {
                        return byteBuf;
                    }
                };

        PrometheusMetricsGenerator.MetricsBuffer metricsBuffer =
                generator.renderToBuffer(MoreExecutors.directExecutor(), Collections.emptyList());
        try {
            PrometheusMetricsGenerator.ResponseBuffer responseBuffer = metricsBuffer.getBufferFuture().get();

            ByteBuf compressed = responseBuffer.getCompressedBuffer(MoreExecutors.directExecutor()).get();
            byte[] compressedBytes = new byte[compressed.readableBytes()];
            compressed.readBytes(compressedBytes);
            try (GZIPInputStream gzipInputStream = new GZIPInputStream(new ByteArrayInputStream(compressedBytes))) {
                byte[] uncompressedBytes = IOUtils.toByteArray(gzipInputStream);
                assertEquals(uncompressedBytes, inputBytes);
            }
        } finally {
            metricsBuffer.release();
        }
    }

    // an Error thrown while the gzip compression runs must complete the
    // cached compressed-buffer future exceptionally instead of leaving it pending forever
    @Test
    public void testCompressedBufferFutureFailsWhenCompressionThrowsError() throws Exception {
        PulsarService pulsar = mock(PulsarService.class);
        ServiceConfiguration serviceConfiguration = new ServiceConfiguration();
        when(pulsar.getConfiguration()).thenReturn(serviceConfiguration);

        // Simulate an Error (such as the OutOfMemoryError that can be thrown while the gzip compression
        // allocates its composite buffer) escaping the compression task. Make the allocator used by the
        // compression throw an Error when it allocates the gzip composite buffer.
        ByteBufAllocator throwingAllocator = mock(ByteBufAllocator.class);
        doThrow(new AssertionError("injected error while allocating the gzip composite buffer"))
                .when(throwingAllocator).compositeDirectBuffer(anyInt());

        ByteBuf uncompressedBuffer = mock(ByteBuf.class);
        when(uncompressedBuffer.retainedDuplicate()).thenReturn(uncompressedBuffer);
        when(uncompressedBuffer.alloc()).thenReturn(throwingAllocator);
        when(uncompressedBuffer.readableBytes()).thenReturn(8192);

        PrometheusMetricsGenerator generator =
                new PrometheusMetricsGenerator(pulsar, false, false, false, false, Clock.systemUTC()) {
                    @Override
                    protected ByteBuf generateMetrics(List<PrometheusRawMetricsProvider> metricsProviders) {
                        return uncompressedBuffer;
                    }
                };

        PrometheusMetricsGenerator.MetricsBuffer metricsBuffer =
                generator.renderToBuffer(MoreExecutors.directExecutor(), Collections.emptyList());
        try {
            PrometheusMetricsGenerator.ResponseBuffer responseBuffer = metricsBuffer.getBufferFuture().get();

            // The production executor is a ScheduledThreadPoolExecutor: an Error escaping the task is
            // captured by the executor, never reaches the caller, and does not complete the future.
            // Run the task the same way so the state of the compressed-buffer future is observable.
            Executor compressionExecutor = command -> {
                try {
                    command.run();
                } catch (Throwable ignored) {
                    // the Error is swallowed by the executor, exactly as in production
                }
            };

            CompletableFuture<ByteBuf> future = responseBuffer.getCompressedBuffer(compressionExecutor);

            // Expected behaviour: the future is completed exceptionally with the Error so that the
            // /metrics request fails fast instead of every scrape in the time slot waiting for the
            // servlet timeout on the same pending future.
            assertTrue(future.isDone(),
                    "the compressed buffer future must be completed even when gzip compression throws an Error");
            assertTrue(future.isCompletedExceptionally(),
                    "the compressed buffer future must complete exceptionally when gzip compression throws an Error");
            try {
                future.get();
                fail("the compressed buffer future should have completed exceptionally");
            } catch (ExecutionException e) {
                assertTrue(e.getCause() instanceof Error,
                        "the future must fail with the injected Error, but the cause was: " + e.getCause());
            }
        } finally {
            metricsBuffer.release();
        }
    }

    // an Error thrown while the metrics are generated must complete the cached buffer future exceptionally
    // instead of leaving it pending forever
    @Test
    public void testErrorInMetricsGenerationCompletesBufferFutureExceptionally() throws Exception {
        PulsarService pulsar = mock(PulsarService.class);
        ServiceConfiguration serviceConfiguration = new ServiceConfiguration();
        // cache the metrics response, so that a broken buffer stays in the metricsBuffer field
        serviceConfiguration.setMetricsBufferResponse(true);
        when(pulsar.getConfiguration()).thenReturn(serviceConfiguration);

        CountDownLatch errorInjected = new CountDownLatch(1);
        AtomicInteger generateCalls = new AtomicInteger();
        PrometheusMetricsGenerator generator =
                new PrometheusMetricsGenerator(pulsar, false, false, false, false, Clock.systemUTC()) {
                    @Override
                    protected ByteBuf generateMetrics(List<PrometheusRawMetricsProvider> metricsProviders) {
                        if (generateCalls.incrementAndGet() == 1) {
                            errorInjected.countDown();
                            // an Error, e.g. an OutOfMemoryError, is not caught by the task in renderToBuffer
                            throw new AssertionError("injected error in generateMetrics");
                        }
                        return Unpooled.wrappedBuffer("pulsar".getBytes(StandardCharsets.UTF_8));
                    }
                };

        // the same executor type as the one used by PrometheusMetricsServlet#init
        ScheduledExecutorService executor = Executors.newScheduledThreadPool(1);
        PrometheusMetricsGenerator.MetricsBuffer firstBuffer = null;
        PrometheusMetricsGenerator.MetricsBuffer secondBuffer = null;
        try {
            firstBuffer = generator.renderToBuffer(executor, Collections.emptyList());
            assertNotNull(firstBuffer);
            assertTrue(errorInjected.await(30, TimeUnit.SECONDS), "the generation task never ran");

            // the task must complete the buffer future exceptionally, so that the /metrics request fails fast
            // and the next scrape can replace the cached buffer
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (!firstBuffer.getBufferFuture().isDone() && System.nanoTime() < deadline) {
                Thread.sleep(50);
            }
            assertTrue(firstBuffer.getBufferFuture().isCompletedExceptionally(),
                    "bufferFuture should be completed exceptionally when generateMetrics throws an Error,"
                            + " but it is left pending");

            // the next scrape must not return the same broken buffer; it should generate metrics again
            secondBuffer = generator.renderToBuffer(executor, Collections.emptyList());
            assertNotNull(secondBuffer);
            assertNotSame(firstBuffer, secondBuffer,
                    "the next scrape should not return the same buffer whose future failed");
            PrometheusMetricsGenerator.ResponseBuffer responseBuffer =
                    secondBuffer.getBufferFuture().get(30, TimeUnit.SECONDS);
            ByteBuf uncompressed = responseBuffer.getUncompressedBuffer();
            byte[] bytes = new byte[uncompressed.readableBytes()];
            uncompressed.readBytes(bytes);
            assertEquals(new String(bytes, StandardCharsets.UTF_8), "pulsar");
        } finally {
            if (firstBuffer != null) {
                firstBuffer.release();
            }
            if (secondBuffer != null) {
                secondBuffer.release();
            }
            executor.shutdownNow();
            generator.close();
        }
    }
}
