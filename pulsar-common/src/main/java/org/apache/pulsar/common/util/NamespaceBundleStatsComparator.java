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
package org.apache.pulsar.common.util;

import java.io.Serializable;
import java.util.Comparator;
import java.util.Map;
import org.apache.pulsar.policies.data.loadbalancer.NamespaceBundleStats;
import org.apache.pulsar.policies.data.loadbalancer.SystemResourceUsage.ResourceType;

/**
 */
public class NamespaceBundleStatsComparator implements Comparator<String>, Serializable {
    private static final long serialVersionUID = 1L;

    Map<String, NamespaceBundleStats> map;
    ResourceType resType;

    public NamespaceBundleStatsComparator(Map<String, NamespaceBundleStats> map, ResourceType resType) {
        this.map = map;
        this.resType = resType;
    }

    // sort in reverse order, maximum loaded should be on top
    public int compare(String a, String b) {
        NamespaceBundleStats statsA = map.get(a);
        NamespaceBundleStats statsB = map.get(b);
        int result = 0;
        if (this.resType == ResourceType.CPU) {
            result = statsA.compareByMsgRate(statsB);
        } else if (this.resType == ResourceType.Memory) {
            result = statsA.compareByTopicConnections(statsB);
        } else if (this.resType == ResourceType.BandwidthIn) {
            result = statsA.compareByBandwidthIn(statsB);
        } else if (this.resType == ResourceType.BandwidthOut) {
            result = statsA.compareByBandwidthOut(statsB);
        } else {
            result = statsA.compareTo(statsB);
        }

        if (result == 0) {
            result = Double.compare(statsA.msgThroughputIn + statsA.msgThroughputOut,
                    statsB.msgThroughputIn + statsB.msgThroughputOut);
        }
        return result != 0 ? -result : a.compareTo(b);
    }
}
