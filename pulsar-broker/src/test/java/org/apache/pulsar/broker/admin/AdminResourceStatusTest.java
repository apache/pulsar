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
import java.util.concurrent.CompletionException;
import org.apache.pulsar.broker.web.RestException;
import org.testng.annotations.Test;

/**
 * Unit test the HTTP status checks of {@link AdminResource}.
 */
@Test(groups = "broker-admin")
public class AdminResourceStatusTest {

    @Test
    public void testIs4xxRestExceptionMatchesClientErrorsOnly() {
        for (int status : new int[]{400, 401, 403, 404, 405, 409, 412, 422, 429}) {
            RestException ex = new RestException(status, "client error");
            assertThat(AdminResource.is4xxRestException(ex)).as("status %d", status).isTrue();
            assertThat(AdminResource.is4xxRestException(new CompletionException(ex)))
                    .as("wrapped status %d", status).isTrue();
        }
        for (int status : new int[]{204, 304, 307, 500, 503, 504}) {
            RestException ex = new RestException(status, "not a client error");
            assertThat(AdminResource.is4xxRestException(ex)).as("status %d", status).isFalse();
            assertThat(AdminResource.is4xxRestException(new CompletionException(ex)))
                    .as("wrapped status %d", status).isFalse();
        }
        assertThat(AdminResource.is4xxRestException(new IllegalStateException("not a REST error"))).isFalse();
    }

    @Test
    public void testIsNot307And4xxExceptionSkipsRedirectsAndClientErrors() {
        for (int status : new int[]{307, 400, 401, 403, 404, 412, 429}) {
            assertThat(AdminResource.isNot307And4xxException(new RestException(status, "skipped")))
                    .as("status %d", status).isFalse();
        }
        for (int status : new int[]{500, 503, 504}) {
            assertThat(AdminResource.isNot307And4xxException(new RestException(status, "logged")))
                    .as("status %d", status).isTrue();
        }
        assertThat(AdminResource.isNot307And4xxException(new IllegalStateException("not a REST error"))).isTrue();
    }
}
