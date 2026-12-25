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
package org.apache.pulsar.broker.web;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import jakarta.servlet.http.HttpServletRequest;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.naming.NamespaceName;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Unit tests for {@link PulsarWebResource#validateNamespaceBundleRangeAsync}.
 */
@Test(groups = "broker")
public class ValidateNamespaceBundleRangeAsyncTest {

    @DataProvider(name = "malformedBundleRanges")
    public Object[][] malformedBundleRanges() {
        return new Object[][] {
                // no upper boundary, e.g. from "pulsar-admin namespaces unload --bundle 0x00000000_ public/default"
                {"0x00000000_"},
                {"_"},
                // no lower boundary
                {"_0xffffffff"},
                // more than two boundaries
                {"0x00000000_0x80000000_0xffffffff"},
                {"0x00000000_0xffffffff_"},
        };
    }

    @Test(dataProvider = "malformedBundleRanges")
    public void testMalformedBundleRangeReturnsPreconditionFailed(String bundleRange) throws Exception {
        PulsarWebResource resource = new PulsarWebResource() {
        };
        HttpServletRequest httpRequest = mock(HttpServletRequest.class);
        doReturn("test-app").when(httpRequest).getAttribute(anyString());
        resource.setHttpRequest(httpRequest);

        CompletableFuture<NamespaceBundle> future = resource.validateNamespaceBundleRangeAsync(
                NamespaceName.get("public/default"), bundleRange);

        Throwable cause;
        try {
            future.get();
            fail("Expected validation of the malformed bundle range " + bundleRange + " to fail");
            return;
        } catch (ExecutionException e) {
            cause = e.getCause();
        }
        // The broker must answer 412 Precondition Failed for a client mistake, not 500 Internal Server Error
        // (a range without an upper boundary used to fail with an ArrayIndexOutOfBoundsException).
        assertTrue(cause instanceof RestException,
                "Expected a RestException but got: " + cause);
        assertEquals(((RestException) cause).getResponse().getStatus(), 412);
    }
}