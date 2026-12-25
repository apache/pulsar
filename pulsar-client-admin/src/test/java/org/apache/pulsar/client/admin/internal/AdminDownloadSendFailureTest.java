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
package org.apache.pulsar.client.admin.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import jakarta.ws.rs.client.WebTarget;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.Supplier;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.admin.internal.http.AsyncHttpRequestExecutor;
import org.apache.pulsar.client.impl.auth.AuthenticationDisabled;
import org.asynchttpclient.AsyncHandler;
import org.asynchttpclient.HttpResponseBodyPart;
import org.asynchttpclient.Request;
import org.asynchttpclient.Response;
import org.glassfish.jersey.client.JerseyClient;
import org.glassfish.jersey.client.JerseyClientBuilder;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * A download whose request cannot be sent, because the request executor throws, must close the destination file it
 * opened: no response future exists to close it.
 */
public class AdminDownloadSendFailureTest {

    /**
     * Keeps the response handler, which writes to the destination file, and then fails to send the request.
     */
    private static class RejectingExecutor implements AsyncHttpRequestExecutor {

        private AsyncHandler<Response> handler;

        @Override
        public CompletableFuture<Response> executeRequest(Request request) {
            throw new RejectedExecutionException("the executor is shut down");
        }

        @Override
        public CompletableFuture<Response> executeRequest(Request request,
                                                          Supplier<AsyncHandler<Response>> handlerSupplier) {
            handler = handlerSupplier.get();
            throw new RejectedExecutionException("the executor is shut down");
        }
    }

    private static final HttpResponseBodyPart BODY_PART = new HttpResponseBodyPart(true) {
        @Override
        public int length() {
            return 1;
        }

        @Override
        public byte[] getBodyPartBytes() {
            return new byte[]{1};
        }

        @Override
        public ByteBuffer getBodyByteBuffer() {
            return ByteBuffer.wrap(getBodyPartBytes());
        }

        @Override
        public ByteBuf getBodyByteBuf() {
            return Unpooled.wrappedBuffer(getBodyPartBytes());
        }
    };

    private JerseyClient client;
    private WebTarget web;
    private RejectingExecutor executor;

    @BeforeMethod
    public void setUp() {
        client = JerseyClientBuilder.createClient();
        web = client.target("http://broker.example:8080");
        executor = new RejectingExecutor();
    }

    @AfterMethod(alwaysRun = true)
    public void tearDown() {
        client.close();
    }

    @Test
    public void functionDownloadClosesTheFileWhenTheRequestCannotBeSent() throws Exception {
        Path destination = Files.createTempDirectory("function-download").resolve("function.jar");
        FunctionsImpl functions = new FunctionsImpl(web, new AuthenticationDisabled(), executor, 30_000);

        assertThatThrownBy(() -> functions.downloadFunction(destination.toString(), "public/default/fn"))
                .isInstanceOf(PulsarAdminException.class)
                .hasRootCauseInstanceOf(RejectedExecutionException.class);
        assertThat(executor.handler).isNotNull();
        assertThatThrownBy(() -> executor.handler.onBodyPartReceived(BODY_PART))
                .isInstanceOf(ClosedChannelException.class);
    }

    @Test
    public void packageDownloadClosesTheFileWhenTheRequestCannotBeSent() throws Exception {
        Path destination = Files.createTempDirectory("package-download").resolve("package.jar");
        PackagesImpl packages = new PackagesImpl(web, new AuthenticationDisabled(), executor, 30_000);

        assertThatThrownBy(() -> packages.download("function://public/default/fn@v1", destination.toString()))
                .isInstanceOf(PulsarAdminException.class)
                .hasRootCauseInstanceOf(RejectedExecutionException.class);
        assertThat(executor.handler).isNotNull();
        assertThatThrownBy(() -> executor.handler.onBodyPartReceived(BODY_PART))
                .isInstanceOf(ClosedChannelException.class);
    }
}
