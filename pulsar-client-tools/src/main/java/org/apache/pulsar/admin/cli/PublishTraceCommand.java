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

import org.apache.pulsar.cli.converters.RelativeTimeUtil;
import org.apache.pulsar.common.policies.data.PublishTraceRequest;
import org.apache.pulsar.common.policies.data.PublishTraceResponse;
import picocli.CommandLine.Option;

abstract class PublishTraceCommand extends CliCommand {
    @Option(names = "--sample-rate", required = true, description = "Sampling probability (0 through 1)")
    double rate;
    @Option(names = "--min-duration-ms", required = true, description = "Inclusive receipt latency threshold in ms")
    long threshold;
    @Option(names = "--period", required = true, description = "Rule lifetime, for example 10m")
    String period;

    long periodSeconds() {
        return RelativeTimeUtil.parseRelativeTimeInSeconds(period);
    }

    void display(PublishTraceResponse response, PublishTraceRequest request, String scope) {
        boolean unconfirmed = false;
        for (var row : response.results()) {
            print(row, false);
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
