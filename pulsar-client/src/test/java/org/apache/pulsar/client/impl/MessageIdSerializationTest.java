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
package org.apache.pulsar.client.impl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import java.io.IOException;
import java.util.BitSet;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.TopicMessageId;
import org.apache.pulsar.common.api.proto.MessageIdData;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class MessageIdSerializationTest {

    @Test
    public void testProtobufSerialization1() throws Exception {
        MessageId id = new MessageIdImpl(1, 2, 3);
        byte[] serializedId = id.toByteArray();
        assertEquals(MessageId.fromByteArray(serializedId), id);
        assertEquals(MessageId.fromByteArrayWithTopic(serializedId, "my-topic"), id);
    }

    @Test
    public void testProtobufSerialization2() throws Exception {
        MessageId id = new MessageIdImpl(1, 2, -1);
        byte[] serializedId = id.toByteArray();
        assertEquals(MessageId.fromByteArray(serializedId), id);
        assertEquals(MessageId.fromByteArrayWithTopic(serializedId, "my-topic"), id);
    }

    @DataProvider
    public Object[][] chunkPartitions() {
        return new Object[][] {{0}, {2}};
    }

    @Test(dataProvider = "chunkPartitions")
    public void testChunkMessageIdWithTopic(int partition) throws IOException {
        MessageIdImpl first = new MessageIdImpl(10, 1, partition);
        MessageIdImpl last = new MessageIdImpl(11, 5, partition);
        byte[] serialized = new ChunkMessageIdImpl(first, last).toByteArray();
        String topic = "persistent://public/default/my-topic";

        MessageIdAdv plain = (MessageIdAdv) MessageId.fromByteArray(serialized);
        assertThat(plain.getFirstChunkMessageId()).isEqualTo(first);
        assertThat(plain).isEqualTo(last);

        MessageIdAdv decoded = (MessageIdAdv) MessageId.fromByteArrayWithTopic(serialized, topic);
        assertThat(((TopicMessageId) decoded).getOwnerTopic()).isEqualTo(topic + "-partition-" + partition);
        assertThat(decoded).isEqualTo(last);
        assertThat(decoded.getFirstChunkMessageId()).isEqualTo(first);
        assertThat(decoded.toByteArray()).isEqualTo(serialized);
    }

    @Test
    public void testNonPartitionedChunkMessageIdWithTopic() throws IOException {
        MessageIdImpl first = new MessageIdImpl(10, 1, -1);
        MessageIdImpl last = new MessageIdImpl(10, 5, -1);
        byte[] serialized = new ChunkMessageIdImpl(first, last).toByteArray();

        MessageIdAdv decoded = (MessageIdAdv) MessageId.fromByteArrayWithTopic(serialized, "my-topic");
        assertThat(decoded).isNotInstanceOf(TopicMessageId.class);
        assertThat(decoded).isEqualTo(last);
        assertThat(decoded.getFirstChunkMessageId()).isEqualTo(first);
    }

    @Test
    public void testDecodedBatchMessageIdsHaveIndependentAckSets() throws IOException {
        // Put the last message in the second word of the acknowledgment bit set.
        int batchSize = Long.SIZE + 1;
        int lastIndex = batchSize - 1;
        byte[] serialized = new BatchMessageIdImpl(1, 2, 3, lastIndex, batchSize,
                BatchMessageIdImpl.newAckSet(batchSize)).toByteArray();

        MessageIdAdv plain = (MessageIdAdv) MessageId.fromByteArray(serialized);
        MessageIdAdv plainAgain = (MessageIdAdv) MessageId.fromByteArray(serialized);
        MessageIdAdv withTopic = (MessageIdAdv) MessageId.fromByteArrayWithTopic(serialized, "my-topic");
        MessageIdAdv withTopicAgain = (MessageIdAdv) MessageId.fromByteArrayWithTopic(serialized, "my-topic");
        BitSet pending = new BitSet();
        pending.set(0, batchSize);
        assertThat(plain.getBatchSize()).isEqualTo(batchSize);
        assertThat(withTopic.getBatchSize()).isEqualTo(batchSize);
        assertThat(withTopicAgain.getAckSet()).isEqualTo(pending);

        assertThat(MessageIdAdvUtils.acknowledge(withTopicAgain, true)).isFalse();
        assertThat(plainAgain.getAckSet()).isEqualTo(pending);
        assertThat(MessageIdAdvUtils.acknowledge(plainAgain, true)).isFalse();

        assertThat(plain.getAckSet()).isEqualTo(pending);
        assertThat(withTopic.getAckSet()).isEqualTo(pending);
        pending.clear(lastIndex);
        assertThat(plainAgain.getAckSet()).isEqualTo(pending);
        assertThat(withTopicAgain.getAckSet()).isEqualTo(pending);
    }

    @Test
    public void testBatchSizeNotSet() throws Exception {
        // A batch size of -1 omits the field, as older clients did.
        MessageId id = new BatchMessageIdImpl(1L, 2L, 3, 4, -1, null);
        byte[] serialized = id.toByteArray();

        // Message ID equality does not compare the batch size or the acknowledgment set.
        MessageIdAdv plain = (MessageIdAdv) MessageId.fromByteArray(serialized);
        assertThat(plain).isEqualTo(id);
        assertThat(plain.getBatchSize()).isZero();
        assertThat(plain.getAckSet()).isNull();

        MessageIdAdv withTopic = (MessageIdAdv) MessageId.fromByteArrayWithTopic(serialized, "my-topic");
        assertThat(withTopic).isEqualTo(id);
        assertThat(withTopic.getBatchSize()).isZero();
        assertThat(withTopic.getAckSet()).isNull();
    }

    @Test(expectedExceptions = NullPointerException.class)
    public void testProtobufSerializationNull() throws Exception {
        MessageId.fromByteArray(null);
    }

    @Test(expectedExceptions = IOException.class)
    void testProtobufSerializationEmpty() throws Exception {
        MessageId.fromByteArray(new byte[0]);
    }

    @Test
    public void testNegativeBatchSizeIsRejected() {
        byte[] serialized = serialize(
                new MessageIdData().setLedgerId(1).setEntryId(2).setBatchIndex(0).setBatchSize(-1));
        assertThrows(IOException.class, () -> MessageId.fromByteArray(serialized));
        assertThrows(IOException.class, () -> MessageId.fromByteArrayWithTopic(serialized, "my-topic"));
    }

    private static byte[] serialize(MessageIdData idData) {
        ByteBuf buf = Unpooled.buffer(idData.getSerializedSize());
        idData.writeTo(buf);
        return ByteBufUtil.getBytes(buf);
    }
}
