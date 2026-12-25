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
package org.apache.pulsar.broker.service;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;

@Data
@Builder
@AllArgsConstructor
public class GetStatsOptions {
    /**
     * Set to true to get precise backlog, Otherwise get imprecise backlog.
     */
    private final boolean getPreciseBacklog;

    /**
     * Whether to get backlog size for each subscription.
     */
    private final boolean subscriptionBacklogSize;

    /**
     * Whether to get the earliest time in backlog.
     */
    private final boolean getEarliestTimeInBacklog;

    /**
     * Whether to exclude publishers.
     */
    private final boolean excludePublishers;

    /**
     * Whether to exclude consumers.
     */
    private final boolean excludeConsumers;

    /**
     * Whether to exclude the last publish time, which can require reading from storage.
     */
    private final boolean excludeLastPublishTime;

    /**
     * Whether to skip collecting Key_Shared consumer hash ranges and draining hash statistics.
     */
    private final boolean skipKeySharedConsumerDetails;

    public GetStatsOptions(boolean getPreciseBacklog, boolean subscriptionBacklogSize,
                           boolean getEarliestTimeInBacklog, boolean excludePublishers, boolean excludeConsumers,
                           boolean excludeLastPublishTime) {
        this(getPreciseBacklog, subscriptionBacklogSize, getEarliestTimeInBacklog,
                excludePublishers, excludeConsumers, excludeLastPublishTime, false);
    }

    public GetStatsOptions(boolean getPreciseBacklog, boolean subscriptionBacklogSize,
                           boolean getEarliestTimeInBacklog, boolean excludePublishers, boolean excludeConsumers) {
        this(getPreciseBacklog, subscriptionBacklogSize, getEarliestTimeInBacklog,
                excludePublishers, excludeConsumers, false);
    }
}
