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

import static org.assertj.core.api.Assertions.assertThat;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPromise;
import io.netty.util.ReferenceCountUtil;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.api.v5.Message;
import org.apache.pulsar.client.api.v5.MessageId;
import org.apache.pulsar.client.api.v5.Producer;
import org.apache.pulsar.client.api.v5.PulsarClient;
import org.apache.pulsar.client.api.v5.StreamConsumer;
import org.apache.pulsar.client.api.v5.config.BatchingPolicy;
import org.apache.pulsar.client.api.v5.config.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.common.api.proto.BaseCommand;
import org.apache.pulsar.common.protocol.ByteBufPair;
import org.apache.pulsar.common.protocol.Commands;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Sends that are pending on a segment while it is merged or split, with message deduplication enabled.
 *
 * <p>One producer of the test's client is made slow or lossy by holding its protocol frames in the client's
 * channel, as a stalled or broken connection to the broker of that one segment would.
 */
public class V5ProducerDeduplicationAcrossMergeTest extends V5ProducerDeduplicationTestBase {

    @Test
    public void testExplicitSequenceIdsWithKeysAcrossMerge() throws Exception {
        verifyExplicitSequenceIds(true);
    }

    @Test
    public void testExplicitSequenceIdsWithoutKeysAcrossMerge() throws Exception {
        verifyExplicitSequenceIds(false);
    }

    /**
     * Many sends are in flight when the segment of some of them is merged or split, and more follow, while the
     * connection to that segment's broker stalls. No send fails, and each message must be stored once.
     */
    @Test(timeOut = 120_000, dataProvider = "layoutChanges")
    public void testManyExplicitSequenceIdsAcrossLayoutChange(boolean merge, boolean keyed) throws Exception {
        int count = 600;
        try (Fixture f = new Fixture(Duration.ofSeconds(60))) {
            Map<Long, CompletableFuture<MessageId>> sends = new TreeMap<>();
            // Both segments get some, and have a producer.
            for (long id = 1; id <= 40; id++) {
                sends.put(id, f.send(keyed ? "key-" + id : null, id));
            }
            f.awaitDone(sends);
            List<Long> parents = activeSegmentIds(f.topic);
            long stalled = segmentTopic(f.topic, parents.get(0)).getProducers().values().iterator().next()
                    .getProducerId();
            f.holdOutbound(cmd -> isSendOf(cmd, stalled) || isCloseOf(cmd, stalled));
            f.holdInbound(cmd -> isCloseOf(cmd, stalled));
            for (long id = 41; id <= count; id++) {
                if (id == count / 2) {
                    if (merge) {
                        admin.scalableTopics().mergeSegments(f.topic, parents.get(0), parents.get(1));
                    } else {
                        admin.scalableTopics().splitSegment(f.topic, parents.get(0));
                    }
                    // The producer closes a sealed segment's producer only after it applied the new layout.
                    Awaitility.await().until(() -> f.heldFrames("out CLOSE_PRODUCER") == 1);
                }
                sends.put(id, f.send(keyed ? "key-" + id % 40 : null, id));
            }
            // Those that don't wait for the stalled segment are stored first.
            Awaitility.await().during(Duration.ofMillis(500)).until(() -> true);
            f.release();
            f.awaitDone(sends);
            assertThat(sends.values()).as("sends").noneMatch(CompletableFuture::isCompletedExceptionally);
            Map<Long, Integer> once = new TreeMap<>();
            sends.keySet().forEach(id -> once.put(id, 1));
            assertThat(storedIn(f.topic)).as("times stored, by sequence ID").isEqualTo(once);
        }
    }

    @DataProvider
    public static Object[][] layoutChanges() {
        return new Object[][] {{true, true}, {false, false}};
    }

    /** How often each sequence ID is stored in the segments of a topic, active and sealed. */
    private Map<Long, Integer> storedIn(String topic) throws Exception {
        Map<Long, Integer> stored = new TreeMap<>();
        for (long segmentId : admin.scalableTopics().getMetadata(topic).getSegments().keySet()) {
            var cursor = segmentTopic(topic, segmentId).getManagedLedger()
                    .newNonDurableCursor(PositionFactory.EARLIEST);
            while (cursor.hasMoreEntries()) {
                for (Entry entry : cursor.readEntries(100)) {
                    stored.merge(Commands.parseMessageMetadata(entry.getDataBuffer()).getSequenceId(), 1,
                            Integer::sum);
                    entry.release();
                }
            }
        }
        return stored;
    }

    /** Segment B's connection recovers after the merge: it answers the pending send, which it didn't store. */
    private void verifyExplicitSequenceIds(boolean keyed) throws Exception {
        try (Fixture f = new Fixture(Duration.ofSeconds(30))) {
            Pending pending = f.sendAcrossMerge(keyed);
            // Time for the later send to be stored, if it isn't held.
            f.consumeRest(Duration.ofSeconds(2));
            f.release();
            f.awaitDone(pending.sends());
            f.assertStoredOnce(pending.sends());
        }
    }

    /**
     * The sends of {@link Fixture#sendAcrossMerge} by sequence ID, which is the message's value, and their
     * keys, null without keys. {@code idB} is pending on segment B since before the merge, and the higher
     * {@code idA}, which segment A would have owned, was sent after it.
     */
    private record Pending(Map<Long, CompletableFuture<MessageId>> sends, Map<Long, String> keys,
                           long idB, long idA) {
    }

    private static boolean isSendOf(BaseCommand cmd, long producerId) {
        return cmd.getType() == BaseCommand.Type.SEND && cmd.getSend().getProducerId() == producerId;
    }

    private static boolean isCloseOf(BaseCommand cmd, long producerId) {
        return cmd.getType() == BaseCommand.Type.CLOSE_PRODUCER
                && cmd.getCloseProducer().getProducerId() == producerId;
    }

    /** A 2-segment topic with deduplication, a consumer, and a named producer on a client of its own. */
    private final class Fixture implements AutoCloseable {
        final String topic;
        final Map<Long, Integer> timesStored = new TreeMap<>();
        private final StreamConsumer<Long> consumer;
        private final PulsarClient producerClient;
        private final Producer<Long> producer;
        private final List<FrameControl> controls = new ArrayList<>();

        Fixture(Duration sendTimeout) throws Exception {
            admin.namespaces().setDeduplicationStatus(getNamespace(), true);
            topic = newScalableTopic(2);
            consumer = v5Client.newStreamConsumer(Schema.int64())
                    .topic(topic)
                    .subscriptionName("dedup-merge-sub")
                    .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST)
                    .subscribe();
            producerClient = newV5Client();
            producer = producerClient.newProducer(Schema.int64())
                    .topic(topic)
                    .producerName("dedup-merge-producer")
                    .batchingPolicy(BatchingPolicy.ofDisabled())
                    .sendTimeout(sendTimeout)
                    .create();
        }

        CompletableFuture<MessageId> send(String key, long sequenceId) {
            var message = producer.async().newMessage().value(sequenceId).sequenceId(sequenceId);
            if (key != null) {
                message.key(key);
            }
            return message.send();
        }

        /**
         * Stores one message in each segment, sends another to segment B whose frame is kept from the
         * broker, merges the segments, and sends one that segment A would have got.
         */
        Pending sendAcrossMerge(boolean keyed) throws Exception {
            List<String> segmentKeys = keysPerActiveSegment(topic);
            List<Long> parents = activeSegmentIds(topic);
            // The hash of the ID, too, is in the range of the segment that is to get the message.
            Map<Long, String> keys = new LinkedHashMap<>();
            long[] ids = new long[4];
            long id = 0;
            for (int i = 0; i < ids.length; i++) {
                do {
                    id++;
                } while (!ownsHash(topic, parents.get(i % 2), SegmentRouter.hash(String.valueOf(id))));
                ids[i] = id;
                keys.put(id, keyed ? segmentKeys.get(i % 2) : null);
            }
            Map<Long, CompletableFuture<MessageId>> sends = new LinkedHashMap<>();
            for (int i = 0; i < 2; i++) {
                sends.put(ids[i], send(keys.get(ids[i]), ids[i]));
                sends.get(ids[i]).get(10, TimeUnit.SECONDS);
                assertThat(segmentTopic(topic, parents.get(i)).getMsgInCounter()).isEqualTo(1);
            }
            // The consumer only gets to the merged segment once it has drained both of these.
            consume(2);
            PersistentTopic topicB = segmentTopic(topic, parents.get(0));
            long producerB = topicB.getProducers().values().iterator().next().getProducerId();

            // Everything of B's producer stalls, in both directions.
            holdOutbound(cmd -> isSendOf(cmd, producerB) || isCloseOf(cmd, producerB));
            holdInbound(cmd -> isCloseOf(cmd, producerB));
            sends.put(ids[2], send(keys.get(ids[2]), ids[2]));
            Awaitility.await().until(() -> heldFrames("out SEND") == 1);

            admin.scalableTopics().mergeSegments(topic, parents.get(0), parents.get(1));
            // The producer closes a sealed segment's producer only after it applied the new layout.
            Awaitility.await().until(() -> heldFrames("out CLOSE_PRODUCER") == 1);
            assertThat(sends.get(ids[2])).isNotDone();
            assertThat(topicB.getMsgInCounter()).isEqualTo(1);

            sends.put(ids[3], send(keys.get(ids[3]), ids[3]));
            return new Pending(sends, keys, ids[2], ids[3]);
        }

        private void install() throws Exception {
            if (controls.isEmpty()) {
                for (Channel channel : connections(producerClient)) {
                    FrameControl control = new FrameControl();
                    channel.eventLoop().submit(() -> channel.pipeline().addBefore("handler", "control", control))
                            .get(10, TimeUnit.SECONDS);
                    controls.add(control);
                }
            }
        }

        void holdOutbound(Predicate<BaseCommand> hold) throws Exception {
            install();
            controls.forEach(c -> c.holdOutbound = hold);
        }

        void holdInbound(Predicate<BaseCommand> hold) throws Exception {
            install();
            controls.forEach(c -> c.holdInbound = hold);
        }

        long heldFrames(String kind) {
            return controls.stream().flatMap(c -> c.held.stream()).filter(h -> h.kind().equals(kind)).count();
        }

        /** Delivers the held frames, in their order, and holds nothing more. */
        void release() throws Exception {
            for (FrameControl control : controls) {
                control.release();
            }
        }

        /** Consumes until {@code count} different messages have arrived, or none does for a while. */
        void consume(int count) throws Exception {
            Message<Long> msg;
            while (timesStored.size() < count && (msg = consumer.receive(Duration.ofSeconds(10))) != null) {
                record(msg);
            }
        }

        void consumeRest(Duration idle) throws Exception {
            Message<Long> msg;
            while ((msg = consumer.receive(idle)) != null) {
                record(msg);
            }
        }

        private void record(Message<Long> msg) throws Exception {
            timesStored.merge(msg.value(), 1, Integer::sum);
            consumer.acknowledgeCumulative(msg.id());
        }

        void awaitDone(Map<Long, CompletableFuture<MessageId>> sends) throws Exception {
            CompletableFuture.allOf(sends.values().toArray(CompletableFuture[]::new))
                    .handle((v, e) -> null).get(60, TimeUnit.SECONDS);
        }

        void assertStoredOnce(Map<Long, CompletableFuture<MessageId>> sends) throws Exception {
            consume(sends.size());
            consumeRest(Duration.ofSeconds(2));
            assertThat(sends.values()).as("sends").allMatch(send -> !send.isCompletedExceptionally());
            Map<Long, Integer> once = new TreeMap<>();
            sends.keySet().forEach(id -> once.put(id, 1));
            assertThat(timesStored).as("times stored, by sequence ID").isEqualTo(once);
        }

        @Override
        public void close() throws Exception {
            for (FrameControl control : controls) {
                control.discard();
            }
            producer.close();
            consumer.close();
        }
    }

    private record Held(String kind, ChannelHandlerContext ctx, Object msg, ChannelPromise promise) {
    }

    /**
     * Sits before the client's connection handler and holds back the frames it is told to. Outbound frames are
     * what the handler writes, inbound frames what it is about to read.
     */
    private static final class FrameControl extends ChannelDuplexHandler {
        final List<Held> held = new CopyOnWriteArrayList<>();
        volatile Predicate<BaseCommand> holdOutbound = cmd -> false;
        volatile Predicate<BaseCommand> holdInbound = cmd -> false;
        private ChannelHandlerContext context;

        @Override
        public void handlerAdded(ChannelHandlerContext ctx) {
            context = ctx;
        }

        @Override
        public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) throws Exception {
            ByteBuf buf = msg instanceof ByteBufPair pair ? pair.getFirst() : (ByteBuf) msg;
            // total size, command size, command
            BaseCommand cmd = parse(buf, buf.readerIndex() + 4);
            boolean hold = holdOutbound.test(cmd);
            if (hold) {
                held.add(new Held("out " + cmd.getType(), ctx, msg, promise));
            } else {
                ctx.write(msg, promise);
            }
        }

        @Override
        public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
            // the frame decoder stripped the total size
            BaseCommand cmd = parse((ByteBuf) msg, ((ByteBuf) msg).readerIndex());
            boolean hold = holdInbound.test(cmd);
            if (hold) {
                held.add(new Held("in " + cmd.getType(), ctx, msg, null));
            } else {
                ctx.fireChannelRead(msg);
            }
        }

        private static BaseCommand parse(ByteBuf buf, int commandSizeIndex) {
            int size = buf.getInt(commandSizeIndex);
            BaseCommand cmd = new BaseCommand();
            cmd.parseFrom(buf.slice(commandSizeIndex + 4, size), size);
            return cmd;
        }

        void release() throws Exception {
            holdOutbound = cmd -> false;
            holdInbound = cmd -> false;
            context.executor().submit(() -> {
                for (Held frame : held) {
                    if (frame.promise() == null) {
                        frame.ctx().fireChannelRead(frame.msg());
                        frame.ctx().fireChannelReadComplete();
                    } else {
                        frame.ctx().write(frame.msg(), frame.promise());
                        frame.ctx().flush();
                    }
                }
                held.clear();
            }).get(10, TimeUnit.SECONDS);
        }

        void discard() throws Exception {
            context.executor().submit(() -> {
                held.forEach(frame -> ReferenceCountUtil.release(frame.msg()));
                held.clear();
            }).get(10, TimeUnit.SECONDS);
        }
    }
}
