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

import org.apache.pulsar.common.functions.BatchingConfig;
import org.apache.pulsar.functions.proto.BatchingSpec;

public final class BatchingUtils {
    public static BatchingSpec convert(BatchingConfig config) {
        if (config == null) {
            return null;
        }

        BatchingSpec batchingSpec = new BatchingSpec()
                .setEnabled(config.getEnabled() == null || config.getEnabled());
        Integer batchingMaxPublishDelayMs = config.getBatchingMaxPublishDelayMs();
        if (batchingMaxPublishDelayMs == null) {
            // Keep the registration default when the field is omitted.
            batchingMaxPublishDelayMs = 10;
        }
        if (batchingMaxPublishDelayMs > 0) {
            batchingSpec.setBatchingMaxPublishDelayMs(batchingMaxPublishDelayMs);
        }
        if (config.getRoundRobinRouterBatchingPartitionSwitchFrequency() != null
                && config.getRoundRobinRouterBatchingPartitionSwitchFrequency() > 0) {
            batchingSpec.setRoundRobinRouterBatchingPartitionSwitchFrequency(
                    config.getRoundRobinRouterBatchingPartitionSwitchFrequency());
        }
        if (config.getBatchingMaxMessages() != null && config.getBatchingMaxMessages() > 0) {
            batchingSpec.setBatchingMaxMessages(config.getBatchingMaxMessages());
        }
        if (config.getBatchingMaxBytes() != null && config.getBatchingMaxBytes() > 0) {
            batchingSpec.setBatchingMaxBytes(config.getBatchingMaxBytes());
        }
        if (config.getBatchBuilder() != null && !config.getBatchBuilder().isEmpty()) {
            batchingSpec.setBatchBuilder(config.getBatchBuilder());
        }

        return batchingSpec;
    }

    public static BatchingConfig convertFromSpec(BatchingSpec spec) {
        // to keep the backward compatibility, when batchingSpec is null or empty
        // the batching is enabled by default, and the default max publish delay is 10ms
        if (spec == null) {
            return BatchingConfig.builder()
                    .enabled(true)
                    .batchingMaxPublishDelayMs(10)
                    .build();
        }

        BatchingConfig.BatchingConfigBuilder builder = BatchingConfig.builder()
                .enabled(spec.isEnabled());

        if (spec.getBatchingMaxPublishDelayMs() > 0) {
            builder.batchingMaxPublishDelayMs(spec.getBatchingMaxPublishDelayMs());
        }
        if (spec.getRoundRobinRouterBatchingPartitionSwitchFrequency() > 0) {
            builder.roundRobinRouterBatchingPartitionSwitchFrequency(
                    spec.getRoundRobinRouterBatchingPartitionSwitchFrequency());
        }
        if (spec.getBatchingMaxMessages() > 0) {
            builder.batchingMaxMessages(spec.getBatchingMaxMessages());
        }
        if (spec.getBatchingMaxBytes() > 0) {
            builder.batchingMaxBytes(spec.getBatchingMaxBytes());
        }
        if (spec.getBatchBuilder() != null && !spec.getBatchBuilder().isEmpty()) {
            builder.batchBuilder(spec.getBatchBuilder());
        }

        return builder.build();
    }

    /**
     * Applies an update to the batching configuration. Fields that the update omits keep their existing values.
     */
    public static BatchingConfig merge(BatchingConfig existing, BatchingConfig update) {
        if (existing == null) {
            return update;
        }
        if (update == null) {
            return existing;
        }
        return BatchingConfig.builder()
                .enabled(update.getEnabled() != null ? update.getEnabled() : existing.getEnabled())
                .batchingMaxPublishDelayMs(update.getBatchingMaxPublishDelayMs() != null
                        ? update.getBatchingMaxPublishDelayMs() : existing.getBatchingMaxPublishDelayMs())
                .roundRobinRouterBatchingPartitionSwitchFrequency(
                        update.getRoundRobinRouterBatchingPartitionSwitchFrequency() != null
                                ? update.getRoundRobinRouterBatchingPartitionSwitchFrequency()
                                : existing.getRoundRobinRouterBatchingPartitionSwitchFrequency())
                .batchingMaxMessages(update.getBatchingMaxMessages() != null
                        ? update.getBatchingMaxMessages() : existing.getBatchingMaxMessages())
                .batchingMaxBytes(update.getBatchingMaxBytes() != null
                        ? update.getBatchingMaxBytes() : existing.getBatchingMaxBytes())
                .batchBuilder(update.getBatchBuilder() != null
                        ? update.getBatchBuilder() : existing.getBatchBuilder())
                .build();
    }
}
