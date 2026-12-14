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

package org.apache.pulsar.broker.admin.v2;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.net.ConnectException;
import java.util.concurrent.TimeoutException;
import org.apache.pulsar.broker.web.RestException;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.testng.annotations.Test;

public class PublishTraceRequestTest {
    @Test
    public void publicSchemaRejectsInternalDeadlineAndCoercion() {
        ObjectNode request = ObjectMapperFactory.getMapper().getObjectMapper().createObjectNode()
                .put("target", "persistent://t/n/example").put("sample_rate", 0).put("min_duration_ms", 0)
                .put("period_seconds", 1);
        for (String field : new String[]{"target", "sample_rate", "min_duration_ms", "period_seconds"}) {
            var missing = request.deepCopy();
            missing.remove(field);
            assertThatThrownBy(() -> PublishTrace.parse(missing, false)).isInstanceOf(RestException.class);
        }
        assertThat(PublishTrace.parse(request, false).sampleRate()).isZero();
        request.put("expires_at_epoch_ms", 0);
        assertThatThrownBy(() -> PublishTrace.parse(request, false)).isInstanceOf(RestException.class);
        assertThat(PublishTrace.parse(request, true).periodSeconds()).isOne();
        request.put("min_duration_ms", 0.5);
        assertThatThrownBy(() -> PublishTrace.parse(request, true)).isInstanceOf(RestException.class);
    }

    @Test
    public void knownRemoteRejectionAndMissingReplyHaveDifferentOutcomes() {
        var oldBroker = new PulsarAdminException.NotFoundException(null, "Unknown endpoint", 404);
        assertThat(PublishTrace.dispatchFailure("partition", oldBroker).status()).isEqualTo("failed");
        assertThat(PublishTrace.dispatchFailure("partition", new ConnectException()).status()).isEqualTo("failed");
        assertThat(PublishTrace.dispatchFailure("partition", new TimeoutException()).status()).isEqualTo("unconfirmed");
    }
}
