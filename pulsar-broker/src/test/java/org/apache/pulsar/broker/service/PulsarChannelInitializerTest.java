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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import io.netty.channel.WriteBufferWaterMark;
import io.netty.channel.socket.nio.NioSocketChannel;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class PulsarChannelInitializerTest {

    private static PulsarService pulsarWithWaterMarks(int low, int high) {
        ServiceConfiguration conf = new ServiceConfiguration();
        conf.setPulsarChannelWriteBufferLowWaterMark(low);
        conf.setPulsarChannelWriteBufferHighWaterMark(high);
        PulsarService pulsar = mock(PulsarService.class);
        when(pulsar.getConfiguration()).thenReturn(conf);
        when(pulsar.getConfig()).thenReturn(conf);
        when(pulsar.getBrokerService()).thenReturn(mock(BrokerService.class));
        return pulsar;
    }

    private static PulsarChannelInitializer newInitializer(PulsarService pulsar) throws Exception {
        return new PulsarChannelInitializer(pulsar, PulsarChannelInitializer.PulsarChannelOptions.builder().build()) {
            @Override
            protected ServerCnx newServerCnx(PulsarService pulsar, String listenerName) {
                return mock(ServerCnx.class);
            }
        };
    }

    @DataProvider
    public Object[][] validWaterMarks() {
        return new Object[][] {
                {8192, 16384},
                {0, 0},
                {32768, 32768},
                {32768, 65536},
        };
    }

    @Test(dataProvider = "validWaterMarks")
    public void testInitChannelSetsConfiguredWaterMarks(int low, int high) throws Exception {
        PulsarChannelInitializer initializer = newInitializer(pulsarWithWaterMarks(low, high));
        NioSocketChannel channel = new NioSocketChannel();
        try {
            initializer.initChannel(channel);
            WriteBufferWaterMark waterMark = channel.config().getWriteBufferWaterMark();
            assertThat(waterMark.low()).isEqualTo(low);
            assertThat(waterMark.high()).isEqualTo(high);
        } finally {
            channel.unsafe().closeForcibly();
        }
    }

    @Test
    public void testInvalidWaterMarksRejectedAtStartup() {
        assertThatThrownBy(() -> newInitializer(pulsarWithWaterMarks(16384, 8192)))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
