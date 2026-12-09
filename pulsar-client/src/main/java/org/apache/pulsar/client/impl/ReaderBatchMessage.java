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

import java.util.HashMap;
import java.util.Map;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageIdAdv;

/** A reserved queue entry and the original metadata needed after batch handoff. */
final class ReaderBatchMessage<T> {
    final Message<T> raw;
    final MessageImpl<T> message;
    final ConsumerImpl<T> owner;
    final MessageId id;
    final ClientCnx connection;
    final MessageIdImpl[] chunkIds;
    final long generation;
    final int size;
    final int redeliveryCount;
    Message<T> result;

    private ReaderBatchMessage(ConsumerBase<T> receiver, Message<T> raw, MessageImpl<T> message) {
        this.raw = raw;
        this.message = message;
        this.owner = raw instanceof TopicMessageImpl<T> topic ? topic.receivedByconsumer
                : receiver instanceof ConsumerImpl<T> single ? single : null;
        this.id = raw.getMessageId();
        this.connection = message.getCnx();
        this.chunkIds = message.readerChunkIds;
        this.generation = message.getConsumerSeekCount();
        this.size = raw.size();
        this.redeliveryCount = raw.getRedeliveryCount();
    }

    static <T> MessageImpl<T> unwrap(Message<T> raw) {
        Message<T> unwrapped = raw instanceof TopicMessageImpl<T> topic ? topic.getMessage() : raw;
        return unwrapped instanceof MessageImpl<T> message ? message : null;
    }

    static <T> ReaderBatchMessage<T> of(ConsumerBase<T> receiver, Message<T> raw) {
        MessageImpl<T> message = unwrap(raw);
        ReaderBatchMessage<T> entry = message.readerBatchMessage;
        message.readerBatchMessage = null;
        return entry == null ? new ReaderBatchMessage<>(receiver, raw, message) : entry;
    }

    void intercept(ConsumerBase<T> receiver) {
        if (result == null) {
            result = receiver.interceptBeforeConsume(raw);
        }
    }

    boolean isCurrent() {
        return owner == null || generation == owner.getSeekCount();
    }

    void release() {
        if (result != null && result != raw) {
            // An interceptor can return a wrapper whose release delegates to the original message.
            result.release();
        } else {
            raw.release();
        }
    }

    static final class Acknowledgment<T> {
        ReaderBatchMessage<T> last;
        final Map<MessageIdAdv, MessageIdImpl[]> chunks = new HashMap<>();

        void add(ReaderBatchMessage<T> entry) {
            last = entry;
            if (entry.chunkIds != null && entry.id instanceof MessageIdAdv messageId) {
                chunks.put(messageId, entry.chunkIds);
            }
        }
    }
}
