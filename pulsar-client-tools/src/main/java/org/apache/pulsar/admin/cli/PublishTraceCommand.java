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

package org.apache.pulsar.admin.cli;

import com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.pulsar.cli.converters.RelativeTimeUtil;
import org.apache.pulsar.common.policies.data.PublishTraceRequest;
import org.apache.pulsar.common.policies.data.PublishTraceResponse;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import picocli.CommandLine.Option;

abstract class PublishTraceCommand extends CliCommand {
    @Option(names = "--sample-rate", required = true, description = "Sampling probability (0 through 1)")
    private double rate;
    @Option(names = "--min-duration-ms", required = true, description = "Nonnegative inclusive latency threshold in ms")
    private long threshold;
    @Option(names = "--period", required = true, description = "Positive integer with a unit, for example 30s or 10m")
    private String period;

    PublishTraceRequest buildRequest(String target) {
        if (!Double.isFinite(rate) || rate < 0 || rate > 1) {
            throw new ParameterException("--sample-rate must be a finite number between 0 and 1 inclusive");
        }
        if (threshold < 0) {
            throw new ParameterException("--min-duration-ms must be nonnegative");
        }
        if (!period.matches("[0-9]+[a-zA-Z]")) {
            throw new ParameterException("--period must be a positive integer with a unit, for example 30s or 10m");
        }
        long seconds;
        try {
            seconds = RelativeTimeUtil.parseRelativeTimeInSeconds(period);
        } catch (IllegalArgumentException e) {
            throw new ParameterException("Invalid --period: " + e.getMessage(), e);
        }
        if (seconds <= 0) {
            throw new ParameterException("--period must be positive");
        }
        if (seconds > (Long.MAX_VALUE - System.currentTimeMillis()) / 1000) {
            throw new ParameterException("--period is too large");
        }
        return new PublishTraceRequest(target, rate, threshold, seconds);
    }

    void display(PublishTraceResponse response, PublishTraceRequest request, String scope)
            throws JsonProcessingException {
        boolean unconfirmed = false;
        for (var row : response.results()) {
            print(ObjectMapperFactory.getMapper().writer().writeValueAsString(row));
            if (Boolean.TRUE.equals(row.retryable())) {
                print(command(scope, row.target()));
            }
            unconfirmed |= "unconfirmed".equals(row.status());
        }
        if (unconfirmed) {
            print(command(scope, request.target()));
        }
    }

    private String command(String scope, String target) {
        String quoted = "'" + target.replace("'", "'\\''") + "'";
        return "pulsar-admin " + scope + " start-publish-trace --sample-rate " + rate
                + " --min-duration-ms " + threshold + " --period " + period
                + ("brokers".equals(scope) ? " --broker " : " ") + quoted;
    }
}
