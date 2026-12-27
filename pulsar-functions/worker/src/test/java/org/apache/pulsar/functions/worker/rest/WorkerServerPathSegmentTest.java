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
package org.apache.pulsar.functions.worker.rest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import org.apache.pulsar.broker.authentication.AuthenticationService;
import org.apache.pulsar.functions.worker.WorkerConfig;
import org.apache.pulsar.functions.worker.WorkerService;
import org.apache.pulsar.functions.worker.service.api.Workers;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

public class WorkerServerPathSegmentTest {

    private WorkerServer workerServer;
    private String baseUrl;
    private HttpClient httpClient;

    @BeforeClass
    public void setup() throws Exception {
        WorkerConfig workerConfig = new WorkerConfig();
        workerConfig.setWorkerPort(0);
        Workers<?> workers = mock(Workers.class);
        doReturn(List.of()).when(workers).getCluster(any());
        WorkerService workerService = mock(WorkerService.class);
        doReturn(workerConfig).when(workerService).getWorkerConfig();
        doReturn(workers).when(workerService).getWorkers();
        workerServer = new WorkerServer(workerService, mock(AuthenticationService.class));
        workerServer.start();
        baseUrl = "http://localhost:" + workerServer.getListenPortHTTP().get();
        httpClient = HttpClient.newHttpClient();
    }

    @AfterClass(alwaysRun = true)
    public void cleanup() {
        if (httpClient != null) {
            httpClient.close();
        }
        if (workerServer != null) {
            workerServer.stop();
        }
    }

    @Test
    public void testRequestPathWithDotSegmentsIsRejected() throws Exception {
        assertThat(getStatus("/admin/v2/worker/cluster")).isEqualTo(200);
        // dot segments, literal or percent-encoded, are rejected before the request is routed
        assertThat(getStatus("/admin/v2/worker/other/../cluster")).isEqualTo(400);
        assertThat(getStatus("/admin/v2/worker/./cluster")).isEqualTo(400);
        assertThat(getStatus("/admin/v2/worker/other/%2e%2e/cluster")).isEqualTo(400);
    }

    private int getStatus(String path) throws Exception {
        // java.net.http.HttpClient sends the path as given, without removing dot segments
        HttpRequest request = HttpRequest.newBuilder(URI.create(baseUrl + path))
                .timeout(Duration.ofSeconds(30)).GET().build();
        return httpClient.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
    }
}
