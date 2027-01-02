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
package org.apache.pulsar.functions.utils;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import com.google.gson.Gson;
import org.apache.pulsar.common.functions.BatchingConfig;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.functions.proto.BatchingSpec;
import org.testng.annotations.Test;

public class BatchingUtilsTest {

    @Test
    public void testConvert() {
        BatchingConfig config = BatchingConfig.builder()
                .enabled(true)
                .batchingMaxPublishDelayMs(30)
                .roundRobinRouterBatchingPartitionSwitchFrequency(10)
                .batchingMaxMessages(1000)
                .batchBuilder("DEFAULT")
                .build();
        BatchingSpec spec = BatchingUtils.convert(config);
        assertEquals(spec.isEnabled(), true);
        assertEquals(spec.getBatchingMaxPublishDelayMs(), 30);
        assertEquals(spec.getRoundRobinRouterBatchingPartitionSwitchFrequency(), 10);
        assertEquals(spec.getBatchingMaxMessages(), 1000);
        assertEquals(spec.getBatchingMaxBytes(), 0);
        assertEquals(spec.getBatchBuilder(), "DEFAULT");
    }

    @Test
    public void testConvertFromSpec() {
        BatchingSpec spec = new BatchingSpec()
                .setEnabled(true)
                .setBatchingMaxPublishDelayMs(30)
                .setRoundRobinRouterBatchingPartitionSwitchFrequency(10)
                .setBatchingMaxMessages(1000)
                .setBatchBuilder("DEFAULT");
        BatchingConfig config = BatchingUtils.convertFromSpec(spec);
        assertEquals(config.isEnabled(), true);
        assertEquals(config.getBatchingMaxPublishDelayMs().intValue(), 30);
        assertEquals(config.getRoundRobinRouterBatchingPartitionSwitchFrequency().intValue(), 10);
        assertEquals(config.getBatchingMaxMessages().intValue(), 1000);
        assertEquals(config.getBatchingMaxBytes(), null);
        assertEquals(config.getBatchBuilder(), "DEFAULT");
    }

    @Test
    public void testConvertFromSpecFromNull() {
        BatchingConfig config = BatchingUtils.convertFromSpec(null);
        assertTrue(config.isEnabled());
        assertEquals(config.getBatchingMaxPublishDelayMs().intValue(), 10);
    }

    @Test
    public void testConvertAppliesRegistrationDefaults() {
        BatchingSpec spec = BatchingUtils.convert(BatchingConfig.builder().batchingMaxMessages(500).build());
        assertTrue(spec.isEnabled());
        assertEquals(spec.getBatchingMaxPublishDelayMs(), 10);
        assertEquals(spec.getBatchingMaxMessages(), 500);
    }

    @Test
    public void testPresenceRoundTrip() throws Exception {
        BatchingConfig gsonConfig = new Gson().fromJson("{\"batchingMaxMessages\":500}", BatchingConfig.class);
        assertNull(gsonConfig.getEnabled());
        assertNull(gsonConfig.getBatchingMaxPublishDelayMs());
        assertEquals(gsonConfig.getBatchingMaxMessages().intValue(), 500);
        assertEquals(new Gson().toJson(gsonConfig), "{\"batchingMaxMessages\":500}");
        assertTrue(gsonConfig.isEnabled());

        BatchingConfig jacksonConfig = ObjectMapperFactory.getMapper().reader()
                .readValue("{\"enabled\":false,\"batchingMaxPublishDelayMs\":50,\"batchingMaxMessages\":40}",
                        BatchingConfig.class);
        assertEquals(jacksonConfig.getEnabled(), Boolean.FALSE);
        assertEquals(jacksonConfig.getBatchingMaxPublishDelayMs().intValue(), 50);
        assertEquals(jacksonConfig.getBatchingMaxMessages().intValue(), 40);
        assertEquals(jacksonConfig.isEnabled(), false);
        assertEquals(ObjectMapperFactory.getMapper().getObjectMapper().valueToTree(jacksonConfig)
                .get("enabled").asBoolean(), false);

        BatchingConfig partialJacksonConfig = ObjectMapperFactory.getMapper().reader()
                .readValue("{\"batchingMaxMessages\":500}", BatchingConfig.class);
        assertNull(partialJacksonConfig.getEnabled());
        assertNull(partialJacksonConfig.getBatchingMaxPublishDelayMs());
        assertTrue(partialJacksonConfig.isEnabled());
        assertFalse(ObjectMapperFactory.getMapper().getObjectMapper()
                .valueToTree(partialJacksonConfig).has("enabled"));
    }

    @Test
    public void testMergeKeepsOmittedFields() {
        BatchingConfig existing = BatchingConfig.builder()
                .enabled(false)
                .batchingMaxPublishDelayMs(50)
                .batchingMaxMessages(40)
                .build();
        BatchingConfig merged = BatchingUtils.merge(existing,
                BatchingConfig.builder().batchingMaxMessages(500).build());
        assertEquals(merged.getEnabled(), Boolean.FALSE);
        assertEquals(merged.getBatchingMaxPublishDelayMs().intValue(), 50);
        assertEquals(merged.getBatchingMaxMessages().intValue(), 500);
    }
}
