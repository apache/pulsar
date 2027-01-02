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
package org.apache.pulsar.testclient;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import org.apache.pulsar.client.api.v5.Message;
import org.testng.annotations.Test;

public class PerformanceReaderMessageSizeTest {

    @Test
    public void testV4ReaderUsesMessageSizeForTombstone() {
        org.apache.pulsar.client.api.Message<byte[]> msg = mock(org.apache.pulsar.client.api.Message.class);
        when(msg.getData()).thenReturn(null);
        when(msg.size()).thenReturn(0);

        PerformanceReaderV4 reader = new PerformanceReaderV4(new PerformanceReader());

        assertThat(reader.messageSize(msg)).isZero();
    }

    @Test
    public void testV5ReaderUsesMessageSizeForTombstone() {
        Message<byte[]> msg = mock(Message.class);
        when(msg.value()).thenReturn(null);
        when(msg.size()).thenReturn(0);

        PerformanceReaderV5 reader = new PerformanceReaderV5(new PerformanceReader());

        assertThat(reader.messageSize(msg)).isZero();
    }
}
