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
package org.apache.pulsar.broker.admin;

import static org.assertj.core.api.Assertions.assertThat;
import static org.testng.Assert.expectThrows;
import jakarta.ws.rs.DELETE;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.UriInfo;
import java.util.concurrent.atomic.AtomicInteger;
import lombok.Cleanup;
import org.apache.pulsar.broker.web.PulsarWebResourceTest;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.common.scalable.ScalableTopicConstants;
import org.glassfish.jersey.server.ResourceConfig;
import org.testng.annotations.Test;

/** Exercise Jersey content negotiation before a legacy owner can execute its delete handler. */
public class ScalableTopicLegacyOwnerTest extends PulsarWebResourceTest {
    private LegacyOwner owner;

    @Override
    protected ResourceConfig configure() {
        owner = new LegacyOwner();
        return new ResourceConfig().register(owner).register(Redirect.class);
    }

    @Path("/owner/{topic}")
    @Produces(MediaType.APPLICATION_JSON)
    public static class LegacyOwner {
        private final AtomicInteger deletes = new AtomicInteger();

        @DELETE
        public Response delete() {
            deletes.incrementAndGet();
            return Response.noContent().build();
        }
    }

    @Path("/admin/v2/scalable/t/ns/{topic}")
    @Produces({MediaType.APPLICATION_JSON, ScalableTopicConstants.ENCODED_TOPIC_JSON})
    public static class Redirect {
        @DELETE
        public Response delete(@Context UriInfo uri) {
            return Response.temporaryRedirect(uri.getRequestUriBuilder()
                    .replacePath(uri.getRequestUri().getRawPath().replace("/admin/v2/scalable/t/ns/", "/owner/"))
                    .build()).build();
        }
    }

    @Test
    public void testRedirectedDeleteRequiresCompatibleOwner() throws Exception {
        @Cleanup
        PulsarAdmin admin = PulsarAdmin.builder().serviceHttpUrl(target().getUri().toString()).build();
        admin.scalableTopics().deleteScalableTopic("topic://t/ns/orders:eu", true);
        assertThat(owner.deletes.get()).isEqualTo(1);

        for (String name : new String[] {"orders eu", "orders%20eu"}) {
            var failure = expectThrows(PulsarAdminException.class,
                    () -> admin.scalableTopics().deleteScalableTopic("topic://t/ns/" + name, true));
            assertThat(failure.getStatusCode()).isEqualTo(406);
        }
        assertThat(owner.deletes.get()).isEqualTo(1);
    }
}
