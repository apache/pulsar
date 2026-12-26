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

import static org.assertj.core.api.Assertions.assertThat;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerConsumerBase;
import org.apache.pulsar.client.api.Reader;
import org.apache.pulsar.client.impl.ProducerImpl;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class DedupCorruptedMessageTest extends ProducerConsumerBase {
    @BeforeMethod
    @Override
    protected void setup() throws Exception {
        conf.setBrokerDeduplicationEnabled(true);
        super.internalSetup();
        super.producerBaseSetup();
    }

    @AfterMethod(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    private List<String> storedMessages(String topic) throws Exception {
        List<String> messages = new ArrayList<>();
        try (Reader<byte[]> reader = pulsarClient.newReader().topic(topic).startMessageId(MessageId.earliest)
                .create()) {
            while (reader.hasMessageAvailable()) {
                messages.add(new String(reader.readNext(5, TimeUnit.SECONDS).getData()));
            }
        }
        return messages;
    }

    @Test(timeOut = 60_000)
    public void corruptedMessageIsStored() throws Exception {
        String topic = "persistent://my-property/my-ns/corrupted";
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).enableBatching(false).create();
        producer.send("first".getBytes());

        // Damage one byte of message-2 the first time it is sent
        AtomicBoolean damaged = new AtomicBoolean();
        ((ProducerImpl<?>) producer).getClientCnx().ctx().pipeline().addFirst(new ChannelOutboundHandlerAdapter() {
            @Override
            public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) throws Exception {
                if (msg instanceof ByteBuf buf && !damaged.get()) {
                    int index = ByteBufUtil.indexOf(Unpooled.wrappedBuffer("message-2".getBytes()), buf);
                    if (index >= 0) {
                        damaged.set(true);
                        msg = ctx.alloc().buffer().writeBytes(buf, buf.readerIndex(), buf.readableBytes())
                                .setByte(index - buf.readerIndex(), 'X');
                        buf.release();
                    }
                }
                super.write(ctx, msg, promise);
            }
        });
        List<CompletableFuture<MessageId>> sends = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            sends.add(producer.sendAsync(("message-" + i).getBytes()));
        }
        // Every send succeeds
        for (CompletableFuture<MessageId> send : sends) {
            send.get(20, TimeUnit.SECONDS);
        }
        assertThat(damaged).isTrue();
        assertThat(storedMessages(topic)).containsExactly(
                "first", "message-0", "message-1", "message-2", "message-3", "message-4", "message-5");
    }
}
