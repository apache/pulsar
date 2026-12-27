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
package org.apache.pulsar.broker.admin.v2;

import static org.mockito.Mockito.mock;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.container.AsyncResponse;
import jakarta.ws.rs.core.Response;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.service.schema.exceptions.IncompatibleSchemaException;
import org.apache.pulsar.broker.service.schema.exceptions.InvalidSchemaDataException;
import org.apache.pulsar.common.protocol.schema.PostSchemaPayload;
import org.apache.pulsar.common.protocol.schema.SchemaVersion;
import org.apache.pulsar.common.util.FutureUtil;
import org.testng.annotations.Test;

/**
 * Covers the error answers of {@link SchemasResource#postSchema}: an incompatible schema (409) and invalid schema
 * data (422) must deliver the message in the usual {@code ErrorData} JSON body like every other admin REST error,
 * instead of a bodiless response that leaves the container to answer with its own error page, so that the client
 * receives the message instead of an error page.
 */
@Test(groups = "broker-admin")
public class SchemasResourcePostSchemaErrorTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    /**
     * Runs the real {@code postSchema} handler but fails the schema post itself, which is the only step this test
     * cares about: the error mapping under test runs on that failure.
     */
    private static class SchemasUnderTest extends SchemasResource {
        private final CompletableFuture<SchemaVersion> failure;

        SchemasUnderTest(Throwable failure) {
            this.failure = FutureUtil.failedFuture(failure);
        }

        @Override
        protected PulsarService pulsar() {
            return mock(PulsarService.class);
        }

        @Override
        protected String domain() {
            return "persistent";
        }

        @Override
        public CompletableFuture<SchemaVersion> postSchemaAsync(PostSchemaPayload payload, boolean authoritative) {
            return failure;
        }
    }

    @Test
    public void testPostSchemaConflictAnswerCarriesErrorEntity() throws Exception {
        String message = "Incompatible schema: exists schema type STRING, new schema type INT8";
        Response response = postSchemaAndResume(new IncompatibleSchemaException(message));

        assertEquals(response.getStatus(), 409);
        assertErrorEntityCarriesMessage(response, message);
    }

    @Test
    public void testPostSchemaUnprocessableAnswerCarriesErrorEntity() throws Exception {
        String message = "Invalid schema definition data for AVRO schema";
        Response response = postSchemaAndResume(new InvalidSchemaDataException(message));

        assertEquals(response.getStatus(), 422);
        assertErrorEntityCarriesMessage(response, message);
    }

    /**
     * Invokes {@code postSchema} with a schema post that fails with {@code failure} and returns the response the
     * handler answers the suspended {@link AsyncResponse} with, whether it resumes with a {@link Response} or with
     * a {@link WebApplicationException} (the two overloads of {@code resume} are both captured).
     */
    private static Response postSchemaAndResume(Throwable failure) {
        AtomicReference<Object> resumed = new AtomicReference<>();
        AsyncResponse asyncResponse = mock(AsyncResponse.class, invocation -> {
            if (invocation.getMethod().getName().equals("resume")) {
                resumed.set(invocation.getArgument(0));
                return true;
            }
            return null;
        });
        new SchemasUnderTest(failure).postSchema("public", "default", "my-topic",
                new PostSchemaPayload("AVRO", "{not valid avro", Map.of()), false, asyncResponse);

        Object answer = resumed.get();
        assertNotNull(answer, "postSchema must answer the suspended request");
        if (answer instanceof WebApplicationException wae) {
            return wae.getResponse();
        }
        assertTrue(answer instanceof Response, "unexpected answer: " + answer);
        return (Response) answer;
    }

    private static void assertErrorEntityCarriesMessage(Response response, String message) throws Exception {
        Object entity = response.getEntity();
        assertNotNull(entity, "the error answer must carry the message as a JSON entity instead of leaving the "
                + "message to the container error page");
        String body = entity instanceof String s ? s : MAPPER.writeValueAsString(entity);
        assertTrue(body.contains(message), "the error entity must contain the message, but was: " + body);
    }
}