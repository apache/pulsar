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

import static org.assertj.core.api.Assertions.assertThat;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;
import java.lang.reflect.Type;
import java.util.Map;
import org.apache.pulsar.common.functions.ConsumerConfig;
import org.apache.pulsar.common.functions.FunctionConfig;
import org.apache.pulsar.common.io.SinkConfig;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.testng.annotations.Test;

public class ConsumerConfigJsonTest {

    private static final String REGEX_PATTERN = "persistent://public/default/input-.*";

    @Test
    public void testJacksonReadsBothNamesAndWritesRegexPattern() throws Exception {
        for (ObjectMapper mapper : new ObjectMapper[]{ObjectMapperFactory.create(), new ObjectMapper()}) {
            assertThat(mapper.readValue("{\"regexPattern\":true}", ConsumerConfig.class).isRegexPattern())
                    .isTrue();
            assertThat(mapper.readValue("{\"isRegexPattern\":true}", ConsumerConfig.class).isRegexPattern())
                    .isTrue();
            String json = mapper.writeValueAsString(
                    ConsumerConfig.builder().isRegexPattern(true).build());
            assertThat(json).contains("\"regexPattern\":true").doesNotContain("isRegexPattern");
        }
    }

    @Test
    public void testJacksonConfigsReadAliasFromJsonAndYaml() throws Exception {
        String json = "{\"inputSpecs\":{\"" + REGEX_PATTERN + "\":{\"isRegexPattern\":true}}}";
        FunctionConfig functionConfig = ObjectMapperFactory.create().readValue(json, FunctionConfig.class);
        assertThat(functionConfig.getInputSpecs().get(REGEX_PATTERN).isRegexPattern()).isTrue();
        SinkConfig sinkConfig = ObjectMapperFactory.create().readValue(json, SinkConfig.class);
        assertThat(sinkConfig.getInputSpecs().get(REGEX_PATTERN).isRegexPattern()).isTrue();

        FunctionConfig strictFunctionConfig = new ObjectMapper().readValue(json, FunctionConfig.class);
        assertThat(strictFunctionConfig.getInputSpecs().get(REGEX_PATTERN).isRegexPattern()).isTrue();

        String yaml = "inputSpecs:\n  \"" + REGEX_PATTERN + "\":\n    isRegexPattern: true\n";
        FunctionConfig yamlFunctionConfig = ObjectMapperFactory.createYaml().readValue(yaml, FunctionConfig.class);
        assertThat(yamlFunctionConfig.getInputSpecs().get(REGEX_PATTERN).isRegexPattern()).isTrue();
        SinkConfig yamlSinkConfig = ObjectMapperFactory.createYaml().readValue(yaml, SinkConfig.class);
        assertThat(yamlSinkConfig.getInputSpecs().get(REGEX_PATTERN).isRegexPattern()).isTrue();
    }

    @Test
    public void testGsonReadsBothNamesAndWritesRegexPattern() {
        Gson gson = new Gson();
        ConsumerConfig config = ConsumerConfig.builder().isRegexPattern(true).build();
        assertThat(gson.toJson(config)).contains("\"regexPattern\":true").doesNotContain("isRegexPattern");
        assertThat(gson.fromJson("{\"regexPattern\":true}", ConsumerConfig.class).isRegexPattern()).isTrue();
        assertThat(gson.fromJson("{\"isRegexPattern\":true}", ConsumerConfig.class).isRegexPattern()).isTrue();

        Type type = new TypeToken<Map<String, ConsumerConfig>>() {}.getType();
        Map<String, ConsumerConfig> inputSpecs = gson.fromJson(
                "{\"regex\":{\"regexPattern\":true},\"alias\":{\"isRegexPattern\":true}}", type);
        assertThat(inputSpecs.get("regex").isRegexPattern()).isTrue();
        assertThat(inputSpecs.get("alias").isRegexPattern()).isTrue();
    }
}
