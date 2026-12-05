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
package org.apache.pulsar.broker.delayed;

import com.google.common.annotations.VisibleForTesting;
import io.netty.util.Timer;
import it.unimi.dsi.fastutil.longs.Long2ObjectMap;
import it.unimi.dsi.fastutil.longs.Long2ObjectOpenHashMap;
import it.unimi.dsi.fastutil.longs.Long2ObjectSortedMap;
import java.time.Clock;
import java.util.NavigableSet;
import java.util.concurrent.CompletableFuture;
import java.util.function.Predicate;
import org.apache.bookkeeper.mledger.Position;
import org.apache.pulsar.broker.service.persistent.AbstractPersistentDispatcherMultipleConsumers;
import org.apache.pulsar.common.util.collections.LongBitmap;
import org.apache.pulsar.common.util.collections.LongBitmaps;

/**
 * Optional in-memory tracker that retains delayed positions across reconnects to skip storage reads.
 * Its membership and replay indexes trade additional heap for fewer reads after a cursor rewind.
 */
public class IndexedInMemoryDelayedDeliveryTracker extends AbstractInMemoryDelayedDeliveryTracker {
    // The same pending positions, indexed by ledger for the managed-ledger read-skip predicate. Membership reads
    // run on ledger threads, so access to all indexes is serialized on this tracker, not on the dispatcher.
    private final Long2ObjectMap<LongBitmap> delayedMessageIndex = new Long2ObjectOpenHashMap<>();

    // Positions handed to replay while a rewound normal read can still encounter them. They are no longer
    // delayed, but must remain hidden from normal reads until the cursor catches up (or rewinds again).
    private final Long2ObjectMap<LongBitmap> replayedMessageIndex = new Long2ObjectOpenHashMap<>();
    private boolean retainReplayedMessages;

    private Position rewindPosition;
    private boolean delayedDeliveryEnabled = true;

    IndexedInMemoryDelayedDeliveryTracker(AbstractPersistentDispatcherMultipleConsumers dispatcher, Timer timer,
                                          long tickTimeMillis,
                                          boolean isDelayedDeliveryDeliverAtTimeStrict,
                                          long fixedDelayDetectionLookahead) {
        super(dispatcher, timer, tickTimeMillis, Clock.systemUTC(),
                isDelayedDeliveryDeliverAtTimeStrict, fixedDelayDetectionLookahead);
    }

    @VisibleForTesting
    public IndexedInMemoryDelayedDeliveryTracker(AbstractPersistentDispatcherMultipleConsumers dispatcher, Timer timer,
                                                 long tickTimeMillis, Clock clock,
                                                 boolean isDelayedDeliveryDeliverAtTimeStrict,
                                                 long fixedDelayDetectionLookahead) {
        super(dispatcher, timer, tickTimeMillis, clock,
                isDelayedDeliveryDeliverAtTimeStrict, fixedDelayDetectionLookahead);
    }

    @Override
    public synchronized boolean addMessage(long ledgerId, long entryId, long deliverAt) {
        return containsMessage(delayedMessageIndex, ledgerId, entryId)
                || super.addMessage(ledgerId, entryId, deliverAt);
    }

    @Override
    protected void messageAdded(long ledgerId, long entryId) {
        LongBitmap index = delayedMessageIndex.computeIfAbsent(ledgerId, k -> LongBitmaps.create());
        long oldSize = index.serializedSize();
        index.add(entryId);
        memoryUsage.addAndGet(index.serializedSize() - oldSize);
    }

    @Override
    protected long beforeMessagesRemoved(long ledgerId) {
        return delayedMessageIndex.get(ledgerId).serializedSize();
    }

    @Override
    protected void afterMessagesRemoved(long ledgerId, long oldSize) {
        LongBitmap index = delayedMessageIndex.get(ledgerId);
        memoryUsage.addAndGet(index.serializedSize() - oldSize);
        if (index.isEmpty()) {
            delayedMessageIndex.remove(ledgerId);
        }
    }

    @Override
    protected void messageRemoved(long ledgerId, long entryId) {
        delayedMessageIndex.get(ledgerId).remove(entryId);
        if (retainReplayedMessages) {
            LongBitmap replayed = replayedMessageIndex.computeIfAbsent(ledgerId, k -> LongBitmaps.create());
            long oldReplayedSize = replayed.serializedSize();
            replayed.add(entryId);
            memoryUsage.addAndGet(replayed.serializedSize() - oldReplayedSize);
        }
    }

    @Override
    public synchronized boolean hasMessageAvailable() {
        return delayedDeliveryEnabled ? super.hasMessageAvailable() : getNumberOfDelayedMessages() > 0;
    }

    @Override
    public synchronized NavigableSet<Position> getScheduledMessages(int maxMessages) {
        return delayedDeliveryEnabled ? super.getScheduledMessages(maxMessages) : drainAllMessages(maxMessages);
    }

    /**
     * Release indexed messages immediately when delayed delivery is disabled, using the same replay handoff
     * as due messages so normal reads cannot dispatch a second copy.
     *
     * <p>The {@code maxMessages} limit is applied in delivery-time bucket order before sorting the returned positions.
     * A later-published message with an earlier delivery time can therefore be returned in an earlier batch.
     * Disabling delayed delivery does not restore publish order across batches.
     */
    public synchronized NavigableSet<Position> drainAllMessages(int maxMessages) {
        return getMessages(maxMessages, Long.MAX_VALUE);
    }

    @Override
    public synchronized CompletableFuture<Void> clear() {
        delayedMessageIndex.clear();
        replayedMessageIndex.clear();
        retainReplayedMessages = false;
        rewindPosition = null;
        CompletableFuture<Void> result = super.clear();
        updateTimer();
        return result;
    }

    /**
     * Whether a normal read must skip this position: it is either delayed or has been handed to replay while
     * the normal cursor is still catching up after a rewind. Replay reads do not use this predicate.
     */
    public synchronized boolean containsMessage(long ledgerId, long entryId) {
        return containsMessage(delayedMessageIndex, ledgerId, entryId)
                || containsMessage(replayedMessageIndex, ledgerId, entryId);
    }

    private static boolean containsMessage(Long2ObjectMap<LongBitmap> messages, long ledgerId, long entryId) {
        LongBitmap index = messages.get(ledgerId);
        return index != null && index.contains(entryId);
    }

    /**
     * A new rewind must allow previously replayed, unacknowledged messages to be read again.
     */
    public synchronized void startRewind() {
        endRewind();
        retainReplayedMessages = true;
    }

    /**
     * Once normal reads have caught up, their replay suppression markers are no longer needed.
     */
    public synchronized void endRewind() {
        replayedMessageIndex.values().forEach(bitmap -> {
            long oldSize = bitmap.serializedSize();
            bitmap.clear();
            memoryUsage.addAndGet(bitmap.serializedSize() - oldSize);
        });
        replayedMessageIndex.clear();
        retainReplayedMessages = false;
    }

    /**
     * Drop positions acknowledged or expired while consumers were disconnected before reusing the index.
     */
    public synchronized void removeMessagesUpTo(Position position) {
        var iterator = delayedMessageMap.values().iterator();
        while (iterator.hasNext()) {
            Long2ObjectSortedMap<LongBitmap> ledgerMap = iterator.next();
            delayedMessagesCount.addAndGet(-removeMessagesUpTo(ledgerMap, position));
            if (ledgerMap.isEmpty()) {
                iterator.remove();
            }
        }
        removeMessagesUpTo(delayedMessageIndex, position);
        removeMessagesUpTo(replayedMessageIndex, position);
        if (delayedMessageMap.isEmpty()) {
            resetFixedDelayDetection();
        }
        updateTimer();
    }

    private long removeMessagesUpTo(Long2ObjectMap<LongBitmap> index, Position position) {
        long removed = 0;
        var iterator = index.long2ObjectEntrySet().iterator();
        while (iterator.hasNext()) {
            Long2ObjectMap.Entry<LongBitmap> entry = iterator.next();
            if (entry.getLongKey() > position.getLedgerId()) {
                continue;
            }
            LongBitmap bitmap = entry.getValue();
            long oldCount = bitmap.cardinality();
            long oldSize = bitmap.serializedSize();
            if (entry.getLongKey() < position.getLedgerId() || position.getEntryId() >= bitmap.lastPresentValue()) {
                bitmap.clear();
            } else {
                bitmap.remove(0, position.getEntryId() + 1);
            }
            removed += oldCount - bitmap.cardinality();
            memoryUsage.addAndGet(bitmap.serializedSize() - oldSize);
            if (bitmap.isEmpty()) {
                iterator.remove();
            }
        }
        return removed;
    }

    @Override
    public synchronized Predicate<Position> getReadSkipCondition() {
        return getNumberOfDelayedMessages() > 0 || retainReplayedMessages
                ? position -> containsMessage(position.getLedgerId(), position.getEntryId()) : null;
    }

    @Override
    public synchronized void onRewind(Position readPosition, Position markDeletedPosition) {
        if (rewindPosition == null || readPosition.compareTo(rewindPosition) > 0) {
            rewindPosition = readPosition;
        }
        startRewind();
        removeMessagesUpTo(markDeletedPosition);
    }

    @Override
    public synchronized void onReadPositionChanged(Position readPosition, boolean havePendingRead) {
        // Replay can advance the cursor while a normal read still holds an earlier continuation.
        if (rewindPosition != null && !havePendingRead && readPosition.compareTo(rewindPosition) >= 0) {
            rewindPosition = null;
            endRewind();
        }
    }

    @Override
    public synchronized void onCursorReset() {
        clear();
    }

    @Override
    public synchronized boolean shouldPauseAllDeliveries() {
        return delayedDeliveryEnabled && rewindPosition == null && super.shouldPauseAllDeliveries();
    }

    @Override
    public synchronized void onDelayedDeliveryPolicyChanged(boolean enabled) {
        delayedDeliveryEnabled = enabled;
    }

    @Override
    @VisibleForTesting
    Object[] memoryUsageRoots() {
        return rewindPosition == null
                ? new Object[]{delayedMessageMap, delayedMessagesCount, memoryUsage,
                    delayedMessageIndex, replayedMessageIndex}
                : new Object[]{delayedMessageMap, delayedMessagesCount, memoryUsage,
                    delayedMessageIndex, replayedMessageIndex, rewindPosition};
    }

    @Override
    protected synchronized long nextDeliveryTime() {
        return super.nextDeliveryTime();
    }

    @Override
    public synchronized void close() {
        clear();
        super.close();
    }
}
