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
package org.apache.pulsar.broker.lookup;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import lombok.Cleanup;
import org.apache.http.HttpEntity;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;
import org.apache.http.util.EntityUtils;
import org.apache.pulsar.broker.MultiBrokerBaseTest;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.loadbalance.LoadManager;
import org.apache.pulsar.broker.loadbalance.impl.ModularLoadManagerImpl;
import org.apache.pulsar.broker.loadbalance.impl.SimpleResourceUnit;
import org.apache.pulsar.broker.testcontext.PulsarTestContext;
import org.apache.pulsar.common.lookup.data.LookupData;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.testng.annotations.Test;

/**
 * HTTP topic lookup during a rolling upgrade where an upgraded broker redirects to a 4.x broker.
 */
@Test(groups = "broker")
public class LegacyHttpTopicLookupTest extends MultiBrokerBaseTest {

    private static final int LEGACY_BROKER_INDEX = 1;

    @Override
    protected int numberOfAdditionalBrokers() {
        return 2;
    }

    @Override
    protected void doInitConf() throws Exception {
        super.doInitConf();
        conf.setLoadManagerClassName(ModularLoadManagerImpl.class.getName());
    }

    @Override
    protected PulsarTestContext createAdditionalBroker(int additionalBrokerIndex) throws Exception {
        if (additionalBrokerIndex == LEGACY_BROKER_INDEX) {
            // A default 4.x broker publishes its service URLs without advertised listeners.
            return createAdditionalPulsarTestContext(createConfForAdditionalBroker(additionalBrokerIndex),
                    builder -> builder.pulsarServiceCustomizer(broker ->
                            doReturn(Map.of()).when(broker).getAdvertisedListeners()));
        }
        return super.createAdditionalBroker(additionalBrokerIndex);
    }

    @Override
    protected void additionalSetup() throws Exception {
        super.additionalSetup();
        PulsarService legacyBroker = additionalBrokers.get(LEGACY_BROKER_INDEX);
        assertTrue(pulsar.getLeaderElectionService().isLeader(), "main broker must be the leader");
        LoadManager leaderLoadManager = spy(pulsar.getLoadManager().get());
        SimpleResourceUnit legacyResourceUnit = new SimpleResourceUnit(legacyBroker.getBrokerId(), null);
        doReturn(CompletableFuture.completedFuture(Optional.of(legacyResourceUnit)))
                .when(leaderLoadManager).getLeastLoadedAsync(any());
        pulsar.getLoadManager().set(leaderLoadManager);
    }

    @Test
    public void testDefaultHttpLookupRedirectToLegacyBroker() throws Exception {
        PulsarService legacyBroker = additionalBrokers.get(LEGACY_BROKER_INDEX);
        PulsarService entryBroker = additionalBrokers.get(0);
        String topic = "legacy-http-lookup-" + System.nanoTime();
        HttpGet request = new HttpGet(entryBroker.getWebServiceAddress()
                + "/lookup/v2/topic/persistent/public/default/" + topic);

        @Cleanup
        CloseableHttpClient httpClient = HttpClients.createDefault();
        try (CloseableHttpResponse response = httpClient.execute(request)) {
            HttpEntity entity = response.getEntity();
            String body = entity != null ? EntityUtils.toString(entity) : null;
            assertEquals(response.getStatusLine().getStatusCode(), 200, "body=" + body);
            LookupData lookupData = ObjectMapperFactory.getMapper().reader()
                    .readValue(body, LookupData.class);
            assertEquals(lookupData.getBrokerUrl(), legacyBroker.getBrokerServiceUrl());
        }
    }

    @Test
    public void testExplicitInternalListenerIsStillPropagated() throws Exception {
        PulsarService entryBroker = additionalBrokers.get(0);
        String topic = "legacy-http-lookup-explicit-" + System.nanoTime();
        HttpGet request = new HttpGet(entryBroker.getWebServiceAddress()
                + "/lookup/v2/topic/persistent/public/default/" + topic);
        request.addHeader("X-Pulsar-ListenerName", "internal");

        @Cleanup
        CloseableHttpClient httpClient = HttpClients.createDefault();
        try (CloseableHttpResponse response = httpClient.execute(request)) {
            HttpEntity entity = response.getEntity();
            String body = entity != null ? EntityUtils.toString(entity) : null;
            assertEquals(response.getStatusLine().getStatusCode(), 500, "body=" + body);
            assertTrue(body != null && body.contains("does not have 'internal' listener configured"),
                    "body=" + body);
        }
    }
}
