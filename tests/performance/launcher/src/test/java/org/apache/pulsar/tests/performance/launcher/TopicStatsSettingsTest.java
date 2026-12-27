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
package org.apache.pulsar.tests.performance.launcher;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import org.testng.annotations.Test;

public class TopicStatsSettingsTest {
    private static TopicStatsSettings read(String scenario, boolean scalable) throws IOException {
        return TopicStatsSettings.read(new ObjectMapper().readTree(scenario).path("topicStats"), scalable);
    }

    @Test
    public void keepsTheAdminApiForOtherThanScalableTopics() throws IOException {
        assertThat(read("{}", false).source()).isEqualTo(TopicStatsSettings.ADMIN);
        assertThat(read("{}", true)).isEqualTo(new TopicStatsSettings(TopicStatsSettings.METRICS, 5));
        assertThat(read("{\"topicStats\": {\"source\": \"metrics\", \"intervalSeconds\": 10}}", false))
                .isEqualTo(new TopicStatsSettings(TopicStatsSettings.METRICS, 10));
        assertThat(read("{\"topicStats\": {\"source\": \"none\", \"intervalSeconds\": 5}}", true).source())
                .isEqualTo(TopicStatsSettings.NONE);
    }

    @Test
    public void rejectsWhatItCantSample() throws IOException {
        assertThatThrownBy(() -> read("{\"topicStats\": {\"source\": \"admin\"}}", true))
                .hasMessageContaining("topics.scalable needs topicStats.source metrics or none");
        assertThatThrownBy(() -> read("{\"topicStats\": {\"source\": \"jmx\"}}", false))
                .hasMessageContaining("topicStats.source must be one of");
        assertThatThrownBy(() -> read("{\"topicStats\": {\"interval\": 5}}", false))
                .hasMessageContaining("topicStats.interval isn't a setting");
        assertThatThrownBy(() -> read("{\"topicStats\": {\"source\": \"metrics\", \"intervalSeconds\": 0}}", false))
                .hasMessageContaining("1 or more");
        assertThatThrownBy(() -> read("{\"topicStats\": {\"intervalSeconds\": 5}}", false))
                .hasMessageContaining("intervalSeconds needs topicStats.source: metrics");
        assertThatCode(() -> read("{}", false).check(true, true)).doesNotThrowAnyException();
        assertThatThrownBy(() -> read("{}", true).check(false, true))
                .hasMessageContaining("latestState, which needs admin");
    }
}
