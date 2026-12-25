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
package org.apache.pulsar.broker.service.persistent;

import java.time.Duration;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.common.util.Backoff;

/**
 * The backoff a dispatcher applies before it retries a failed read. It is built from the
 * {@code dispatcherReadFailureBackoff*} settings, which are dynamic: when one of them has changed, the backoff is
 * rebuilt from the current values the next time it is used, so a dynamic-config update also reaches dispatchers
 * that are already running.
 */
class DispatcherReadFailureBackoff {
    private final ServiceConfiguration config;
    private Backoff backoff;

    DispatcherReadFailureBackoff(ServiceConfiguration config) {
        this.config = config;
        this.backoff = newBackoff();
    }

    private Backoff newBackoff() {
        return Backoff.builder()
                .initialDelay(Duration.ofMillis(config.getDispatcherReadFailureBackoffInitialTimeInMs()))
                .maxBackoff(Duration.ofMillis(config.getDispatcherReadFailureBackoffMaxTimeInMs()))
                .mandatoryStop(Duration.ofMillis(config.getDispatcherReadFailureBackoffMandatoryStopTimeInMs()))
                .build();
    }

    private Backoff current() {
        if (backoff.getInitial().toMillis() != config.getDispatcherReadFailureBackoffInitialTimeInMs()
                || backoff.getMax().toMillis() != config.getDispatcherReadFailureBackoffMaxTimeInMs()
                || backoff.getMandatoryStop().toMillis()
                        != config.getDispatcherReadFailureBackoffMandatoryStopTimeInMs()) {
            backoff = newBackoff();
        }
        return backoff;
    }

    synchronized Duration next() {
        return current().next();
    }

    synchronized void reduceToHalf() {
        current().reduceToHalf();
    }
}
