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
package org.apache.pulsar.client.impl.v5;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import java.time.Duration;
import java.time.Instant;
import org.testng.annotations.Test;

public class MessageBuilderV5Test {

    private static final Duration DELAY = Duration.ofSeconds(5);
    private static final Instant TIMESTAMP = Instant.parse("2030-01-01T00:00:00Z");

    @Test
    public void testLastDeliverySettingWins() throws Exception {
        ScalableTopicProducer<String> producer = mock();

        new MessageBuilderV5<>(producer).value("after").deliverAt(TIMESTAMP).deliverAfter(DELAY).send();
        new MessageBuilderV5<>(producer).value("at").deliverAfter(DELAY).deliverAt(TIMESTAMP).send();
        new MessageBuilderV5<>(producer).value("immediate").send();

        verify(producer).sendInternal(null, "after", null, null, null, DELAY, null, null, null);
        verify(producer).sendInternal(null, "at", null, null, null, null, TIMESTAMP, null, null);
        verify(producer).sendInternal(null, "immediate", null, null, null, null, null, null, null);
    }

    @Test
    public void testLastDeliverySettingWinsAsync() {
        ScalableTopicProducer<String> producer = mock();

        new AsyncMessageBuilderV5<>(producer).value("after").deliverAt(TIMESTAMP).deliverAfter(DELAY).send();
        new AsyncMessageBuilderV5<>(producer).value("at").deliverAfter(DELAY).deliverAt(TIMESTAMP).send();
        new AsyncMessageBuilderV5<>(producer).value("immediate").send();

        verify(producer).sendInternalAsync(null, "after", null, null, null, DELAY, null, null, null);
        verify(producer).sendInternalAsync(null, "at", null, null, null, null, TIMESTAMP, null, null);
        verify(producer).sendInternalAsync(null, "immediate", null, null, null, null, null, null, null);
    }
}
