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
package org.apache.pulsar.common.policies.data;

import static org.assertj.core.api.Assertions.assertThat;
import org.testng.annotations.Test;

public class FunctionStatsImplTest {

    @Test
    public void testRepeatedCalculationDoesNotAccumulateStats() {
        FunctionStatsImpl stats = statsWithOneInstance();

        stats.calculateOverall();
        stats.calculateOverall();

        assertThat(stats.getReceivedTotal()).isEqualTo(10);
        assertThat(stats.getProcessedSuccessfullyTotal()).isEqualTo(7);
        assertThat(stats.getSystemExceptionsTotal()).isEqualTo(2);
        assertThat(stats.getUserExceptionsTotal()).isEqualTo(1);
        assertThat(stats.getAvgProcessLatency()).isEqualTo(8.0);
        assertThat(stats.getLastInvocation()).isEqualTo(100L);
        assertThat(stats.getOneMin().getReceivedTotal()).isEqualTo(4);
        assertThat(stats.getOneMin().getProcessedSuccessfullyTotal()).isEqualTo(2);
        assertThat(stats.getOneMin().getSystemExceptionsTotal()).isEqualTo(1);
        assertThat(stats.getOneMin().getUserExceptionsTotal()).isEqualTo(1);
        assertThat(stats.getOneMin().getAvgProcessLatency()).isEqualTo(4.0);
    }

    @Test
    public void testRecalculateStatsWithMissingLatencySamples() {
        FunctionStatsImpl stats = statsWithOneInstance();
        // This instance processed records, but none in the last minute.
        FunctionInstanceStatsDataImpl metrics = new FunctionInstanceStatsDataImpl();
        metrics.setReceivedTotal(6);
        metrics.setProcessedSuccessfullyTotal(6);
        metrics.setAvgProcessLatency(12.0);
        metrics.setLastInvocation(90L);
        FunctionInstanceStatsImpl idle = new FunctionInstanceStatsImpl();
        idle.setInstanceId(1);
        idle.setMetrics(metrics);
        stats.addInstance(idle);

        FunctionInstanceStatsImpl unstarted = new FunctionInstanceStatsImpl();
        unstarted.setInstanceId(2);
        stats.addInstance(unstarted);

        stats.calculateOverall();

        assertThat(stats.getReceivedTotal()).isEqualTo(16);
        assertThat(stats.getProcessedSuccessfullyTotal()).isEqualTo(13);
        assertThat(stats.getAvgProcessLatency()).isEqualTo(10.0);
        assertThat(stats.getOneMin().getAvgProcessLatency()).isEqualTo(4.0);
        assertThat(stats.getLastInvocation()).isEqualTo(100L);

        stats.getInstances().remove(0);
        stats.calculateOverall();

        assertThat(stats.getReceivedTotal()).isEqualTo(6);
        assertThat(stats.getAvgProcessLatency()).isEqualTo(12.0);
        assertThat(stats.getOneMin().getAvgProcessLatency()).isNull();
        assertThat(stats.getLastInvocation()).isEqualTo(90L);
    }

    @Test
    public void testRecalculationAfterRemovingAllInstances() {
        FunctionStatsImpl stats = statsWithOneInstance();
        stats.calculateOverall();

        stats.getInstances().clear();
        stats.calculateOverall();

        assertThat(stats.getLastInvocation()).isNull();
        assertThat(stats.getReceivedTotal()).isZero();
        assertThat(stats.getAvgProcessLatency()).isNull();
        assertThat(stats.getOneMin().getReceivedTotal()).isZero();
        assertThat(stats.getOneMin().getAvgProcessLatency()).isNull();
    }

    private static FunctionStatsImpl statsWithOneInstance() {
        FunctionInstanceStatsDataImpl metrics = new FunctionInstanceStatsDataImpl();
        metrics.setReceivedTotal(10);
        metrics.setProcessedSuccessfullyTotal(7);
        metrics.setSystemExceptionsTotal(2);
        metrics.setUserExceptionsTotal(1);
        metrics.setAvgProcessLatency(8.0);
        metrics.setLastInvocation(100L);
        metrics.getOneMin().setReceivedTotal(4);
        metrics.getOneMin().setProcessedSuccessfullyTotal(2);
        metrics.getOneMin().setSystemExceptionsTotal(1);
        metrics.getOneMin().setUserExceptionsTotal(1);
        metrics.getOneMin().setAvgProcessLatency(4.0);

        FunctionInstanceStatsImpl instance = new FunctionInstanceStatsImpl();
        instance.setMetrics(metrics);
        FunctionStatsImpl stats = new FunctionStatsImpl();
        stats.addInstance(instance);
        return stats;
    }
}
