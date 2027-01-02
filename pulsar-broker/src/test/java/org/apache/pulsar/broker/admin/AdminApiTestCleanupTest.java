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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.io.IOException;
import java.util.List;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.testcontext.PulsarTestContext;
import org.testng.annotations.Test;

public class AdminApiTestCleanupTest {
    @Test(groups = "broker-admin")
    public void cleansUpMetadataAfterFailedRestart() throws Exception {
        AdminApiTestFixture fixture = new AdminApiTestFixture() {
        };
        try {
            fixture.setup();
            fixture.failNextStart = true;
            assertThatThrownBy(fixture::restart).isSameAs(fixture.startFailure);

            fixture.cleanup();
            fixture.setup();
            assertThat(fixture.clusterNames()).containsExactly("test");

            fixture.cleanup();
            fixture.setup();
            assertThat(fixture.clusterNames()).containsExactly("test");
        } finally {
            fixture.cleanup();
        }
    }

    // Abstract so Gradle's TestNG scanner skips this AdminApiTest subclass instead of re-running AdminApiTest.
    private abstract static class AdminApiTestFixture extends AdminApiTest {
        private final IOException startFailure = new IOException("Injected broker startup failure");
        private boolean failNextStart;

        @Override
        protected PulsarTestContext createMainPulsarTestContext(ServiceConfiguration configuration) throws Exception {
            if (failNextStart) {
                failNextStart = false;
                throw startFailure;
            }
            return super.createMainPulsarTestContext(configuration);
        }

        private void restart() throws Exception {
            restartBroker();
        }

        private List<String> clusterNames() throws Exception {
            return admin.clusters().getClusters();
        }
    }
}
