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
package org.apache.pulsar.common.functions;

import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class UtilsTest {

    @DataProvider
    public Object[][] packageUrls() {
        return new Object[][] {
                {"http://example.com/package.jar", true},
                {"https://example.com/package.jar", true},
                {"file:///tmp/package.jar", true},
                {"file:/tmp/package.jar", true},
                {"function://public/default/package@v1", true},
                {"builtin://exclamation", false},
                {"files/namespace/function/package.nar", false},
                {"httpsbin/namespace/function/package.nar", false},
                {"httpbin/namespace/function/package.nar", false},
                {"builtin/namespace/function/package.nar", false},
                {"namespace/function/package.nar", false},
                {"", false}
        };
    }

    @Test(dataProvider = "packageUrls")
    public void testIsFunctionPackageUrlSupported(String packageUrl, boolean expected) {
        if (expected) {
            assertTrue(Utils.isFunctionPackageUrlSupported(packageUrl));
        } else {
            assertFalse(Utils.isFunctionPackageUrlSupported(packageUrl));
        }
    }

    @Test
    public void testIsFunctionPackageUrlSupportedWithNull() {
        assertFalse(Utils.isFunctionPackageUrlSupported(null));
    }
}
