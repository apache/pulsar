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
package org.apache.pulsar.policies.data.loadbalancer;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotEquals;
import java.util.Collections;
import org.testng.annotations.Test;

public class LoadReportTest {

    @Test
    public void testEqualsComparesOnlyTheServiceUrls() {
        LoadReport report = new LoadReport("http://b1:8080", "https://b1:8443", "pulsar://b1:6650",
                "pulsar+ssl://b1:6651");

        LoadReport otherLoad = new LoadReport("http://b1:8080", "https://b1:8443", "pulsar://b1:6650",
                "pulsar+ssl://b1:6651");
        otherLoad.setTimestamp(1);
        otherLoad.setSystemResourceUsage(new SystemResourceUsage());
        otherLoad.setBundleStats(Collections.singletonMap(
                "tenant/ns/0x00000000_0xffffffff", new NamespaceBundleStats()));
        assertEquals(otherLoad, report);
        assertEquals(otherLoad.hashCode(), report.hashCode());

        assertNotEquals(new LoadReport("http://b2:8080", "https://b1:8443", "pulsar://b1:6650",
                "pulsar+ssl://b1:6651"), report);
        assertNotEquals(new LoadReport("http://b1:8080", "https://b2:8443", "pulsar://b1:6650",
                "pulsar+ssl://b1:6651"), report);
        assertNotEquals(new LoadReport("http://b1:8080", "https://b1:8443", "pulsar://b2:6650",
                "pulsar+ssl://b1:6651"), report);
        assertNotEquals(new LoadReport("http://b1:8080", "https://b1:8443", "pulsar://b1:6650", null), report);
    }
}
