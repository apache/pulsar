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
package org.apache.pulsar.common.util.collections;

import java.util.AbstractQueue;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.StampedLock;
import java.util.function.Consumer;
import java.util.function.Predicate;
import org.jspecify.annotations.Nullable;

/**
 * This implements a {@link BlockingQueue} backed by an array with no fixed capacity.
 *
 * <p>When the capacity is reached, data will be moved to a bigger array.
 */
public class GrowableArrayBlockingQueue<T> extends AbstractQueue<T> implements BlockingQueue<T> {

    private final ReentrantLock headLock = new ReentrantLock();
    private final PaddedInt headIndex = new PaddedInt();
    private final PaddedInt tailIndex = new PaddedInt();
    private final StampedLock tailLock = new StampedLock();
    private final Condition isNotEmpty = headLock.newCondition();

    private T[] data;
    private volatile int capacity;

    @SuppressWarnings("rawtypes")
    private static final AtomicIntegerFieldUpdater<GrowableArrayBlockingQueue> SIZE_UPDATER = AtomicIntegerFieldUpdater
            .newUpdater(GrowableArrayBlockingQueue.class, "size");
    private volatile int size = 0;

    private volatile boolean terminated = false;

    private volatile Consumer<T> itemAfterTerminatedHandler;

    public GrowableArrayBlockingQueue() {
        this(64);
    }

    @SuppressWarnings("unchecked")
    public GrowableArrayBlockingQueue(int initialCapacity) {
        headIndex.value = 0;
        tailIndex.value = 0;

        int capacity = io.netty.util.internal.MathUtil.findNextPositivePowerOfTwo(initialCapacity);
        data = (T[]) new Object[capacity];
        this.capacity = capacity;
    }

    @Override
    public T remove() {
        T item = poll();
        if (item == null) {
            throw new NoSuchElementException();
        }

        return item;
    }

    @Override
    public T poll() {
        return pollIf(v -> true);
    }

    public T pollIf(Predicate<T> predicate) {
        headLock.lock();
        try {
            if (SIZE_UPDATER.get(this) > 0) {
                T item = data[headIndex.value];
                if (!predicate.test(item)) {
                    return null;
                }
                data[headIndex.value] = null;
                headIndex.value = (headIndex.value + 1) & (data.length - 1);
                SIZE_UPDATER.decrementAndGet(this);
                return item;
            } else {
                return null;
            }
        } finally {
            headLock.unlock();
        }
    }

    @Override
    public T element() {
        T item = peek();
        if (item == null) {
            throw new NoSuchElementException();
        }

        return item;
    }

    @Override
    public T peek() {
        headLock.lock();
        try {
            if (SIZE_UPDATER.get(this) > 0) {
                return data[headIndex.value];
            } else {
                return null;
            }
        } finally {
            headLock.unlock();
        }
    }

    @Override
    public boolean offer(T e) {
        // Queue is unbounded and it will never reject new items
        put(e);
        return true;
    }

    @Override
    public void put(T e) {
        Objects.requireNonNull(e);
        long stamp = tailLock.writeLock();

        boolean wasEmpty = false;

        try {
            if (terminated){
                if (itemAfterTerminatedHandler != null) {
                    itemAfterTerminatedHandler.accept(e);
                }
                return;
            }

            if (SIZE_UPDATER.get(this) == data.length) {
                expandArray();
            }

            data[tailIndex.value] = e;
            tailIndex.value = (tailIndex.value + 1) & (data.length - 1);
            if (SIZE_UPDATER.getAndIncrement(this) == 0) {
                wasEmpty = true;
            }
        } finally {
            tailLock.unlockWrite(stamp);
        }

        if (wasEmpty) {
            headLock.lock();
            try {
                isNotEmpty.signal();
            } finally {
                headLock.unlock();
            }
        }
    }

    @Override
    public boolean add(T e) {
        put(e);
        return true;
    }

    @Override
    public boolean offer(T e, long timeout, TimeUnit unit) {
        // Queue is unbounded and it will never reject new items
        put(e);
        return true;
    }

    @Override
    public T take() throws InterruptedException {
        headLock.lockInterruptibly();

        try {
            while (SIZE_UPDATER.get(this) == 0) {
                if (terminated) {
                    throw new InterruptedException("Queue is terminated");
                }
                isNotEmpty.await();
            }

            T item = data[headIndex.value];
            data[headIndex.value] = null;
            headIndex.value = (headIndex.value + 1) & (data.length - 1);
            if (SIZE_UPDATER.decrementAndGet(this) > 0) {
                // There are still entries to consume
                isNotEmpty.signal();
            }
            return item;
        } finally {
            headLock.unlock();
        }
    }

    /**
     * Like {@link #take()}, but returns {@code null} on queue termination instead of throwing
     * a synthetic {@link InterruptedException}. Any {@code InterruptedException} this method
     * throws is a real thread interrupt whose flag was cleared by the wait, so callers can
     * restore it unambiguously before translating the exception.
     */
    public T takeWithTerminationSignal() throws InterruptedException {
        headLock.lockInterruptibly();

        try {
            while (SIZE_UPDATER.get(this) == 0) {
                if (terminated) {
                    return null;
                }
                isNotEmpty.await();
            }

            T item = data[headIndex.value];
            data[headIndex.value] = null;
            headIndex.value = (headIndex.value + 1) & (data.length - 1);
            if (SIZE_UPDATER.decrementAndGet(this) > 0) {
                // There are still entries to consume
                isNotEmpty.signal();
            }
            return item;
        } finally {
            headLock.unlock();
        }
    }

    @Override
    public T poll(long timeout, TimeUnit unit) throws InterruptedException {
        headLock.lockInterruptibly();

        try {
            long timeoutNanos = unit.toNanos(timeout);
            while (SIZE_UPDATER.get(this) == 0) {
                if (timeoutNanos <= 0) {
                    return null;
                }
                if (terminated) {
                    return null;
                }

                timeoutNanos = isNotEmpty.awaitNanos(timeoutNanos);
            }

            T item = data[headIndex.value];
            data[headIndex.value] = null;
            headIndex.value = (headIndex.value + 1) & (data.length - 1);
            if (SIZE_UPDATER.decrementAndGet(this) > 0) {
                // There are still entries to consume
                isNotEmpty.signal();
            }
            return item;
        } finally {
            headLock.unlock();
        }
    }

    @Override
    public int remainingCapacity() {
        return Integer.MAX_VALUE;
    }

    @Override
    public int drainTo(Collection<? super T> c) {
        return drainTo(c, Integer.MAX_VALUE);
    }

    @Override
    public int drainTo(Collection<? super T> c, int maxElements) {
        Objects.requireNonNull(c);
        if (c == this) {
            throw new IllegalArgumentException("Cannot drain a queue to itself");
        }

        int drainedItems = 0;
        headLock.lock();

        try {
            int size = SIZE_UPDATER.get(this);

            while (size > 0 && drainedItems < maxElements) {
                T item = data[headIndex.value];
                c.add(item);

                data[headIndex.value] = null;
                headIndex.value = (headIndex.value + 1) & (data.length - 1);
                --size;
                ++drainedItems;
            }

            return drainedItems;
        } finally {
            // Account for completed transfers even if the destination throws on a later add.
            if (SIZE_UPDATER.addAndGet(this, -drainedItems) > 0) {
                // There are still entries to consume
                isNotEmpty.signal();
            }
            headLock.unlock();
        }
    }

    @Override
    public void clear() {
        headLock.lock();

        try {
            int size = SIZE_UPDATER.get(this);

            for (int i = 0; i < size; i++) {
                data[headIndex.value] = null;
                headIndex.value = (headIndex.value + 1) & (data.length - 1);
            }

            if (SIZE_UPDATER.addAndGet(this, -size) > 0) {
                // There are still entries to consume
                isNotEmpty.signal();
            }
        } finally {
            headLock.unlock();
        }
    }

    @Override
    public boolean contains(Object o) {
        if (o == null) {
            return false;
        }
        headLock.lock();
        try {
            // The head lock prevents removals and resizing. Producers can only append beyond this snapshot.
            int count = SIZE_UPDATER.get(this);
            int index = headIndex.value;
            for (int i = 0; i < count; i++) {
                if (o.equals(data[index])) {
                    return true;
                }
                index = (index + 1) & (data.length - 1);
            }
            return false;
        } finally {
            headLock.unlock();
        }
    }

    @Override
    public boolean remove(Object o) {
        long stamp = tailLock.writeLock();
        headLock.lock();

        try {
            int index = this.headIndex.value;
            int size = this.size;

            for (int i = 0; i < size; i++) {
                T item = data[index];

                if (Objects.equals(item, o)) {
                    remove(index);
                    return true;
                }

                index = (index + 1) & (data.length - 1);
            }
        } finally {
            headLock.unlock();
            tailLock.unlockWrite(stamp);
        }

        return false;
    }

    private void remove(int index) {
        int tailIndex = this.tailIndex.value;

        if (index < tailIndex) {
            System.arraycopy(data, index + 1, data, index, tailIndex - index - 1);
            this.tailIndex.value--;
        } else {
            System.arraycopy(data, index + 1, data, index, data.length - index - 1);
            data[data.length - 1] = data[0];
            if (tailIndex > 0) {
                System.arraycopy(data, 1, data, 0, tailIndex);
                this.tailIndex.value--;
            } else {
                this.tailIndex.value = data.length - 1;
            }
        }

        if (tailIndex > 0) {
            data[tailIndex - 1] = null;
        } else {
            data[data.length - 1] = null;
        }

        SIZE_UPDATER.decrementAndGet(this);
    }

    /**
     * Removes the items that match the filter, keeping the order of the other items.
     *
     * <p>The filter is called once for each item, with the queue locked. If it throws, the queue is left unchanged.
     */
    @Override
    public boolean removeIf(Predicate<? super T> filter) {
        Objects.requireNonNull(filter);
        long stamp = tailLock.writeLock();
        headLock.lock();

        try {
            int size = SIZE_UPDATER.get(this);
            int mask = data.length - 1;
            BitSet removed = new BitSet(size);
            for (int i = 0, index = headIndex.value; i < size; i++, index = (index + 1) & mask) {
                if (filter.test(data[index])) {
                    removed.set(i);
                }
            }
            if (removed.isEmpty()) {
                return false;
            }

            // Move the kept items towards the head, then clear the slots left behind them
            int writeIndex = headIndex.value;
            for (int i = 0, index = headIndex.value; i < size; i++, index = (index + 1) & mask) {
                if (!removed.get(i)) {
                    data[writeIndex] = data[index];
                    writeIndex = (writeIndex + 1) & mask;
                }
            }
            int removedCount = removed.cardinality();
            for (int i = 0, index = writeIndex; i < removedCount; i++, index = (index + 1) & mask) {
                data[index] = null;
            }
            tailIndex.value = writeIndex;
            SIZE_UPDATER.addAndGet(this, -removedCount);
            return true;
        } finally {
            headLock.unlock();
            tailLock.unlockWrite(stamp);
        }
    }

    @Override
    public int size() {
        return SIZE_UPDATER.get(this);
    }

    @Override
    public Iterator<T> iterator() {
        throw new UnsupportedOperationException();
    }

    public List<T> toList() {
        List<T> list = new ArrayList<>(size());
        forEach(list::add);
        return list;
    }

    @Override
    public Object[] toArray() {
        return toList().toArray();
    }

    @Override
    public <R> R[] toArray(R[] array) {
        return toList().toArray(array);
    }

    @Override
    public void forEach(Consumer<? super T> action) {
        long stamp = tailLock.writeLock();
        headLock.lock();

        try {
            int headIndex = this.headIndex.value;
            int size = this.size;

            for (int i = 0; i < size; i++) {
                T item = data[headIndex];

                action.accept(item);

                headIndex = (headIndex + 1) & (data.length - 1);
            }

        } finally {
            headLock.unlock();
            tailLock.unlockWrite(stamp);
        }
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();

        long stamp = tailLock.writeLock();
        headLock.lock();

        try {
            int headIndex = this.headIndex.value;
            int size = SIZE_UPDATER.get(this);

            sb.append('[');

            for (int i = 0; i < size; i++) {
                T item = data[headIndex];
                if (i > 0) {
                    sb.append(", ");
                }

                sb.append(item);

                headIndex = (headIndex + 1) & (data.length - 1);
            }

            sb.append(']');
        } finally {
            headLock.unlock();
            tailLock.unlockWrite(stamp);
        }
        return sb.toString();
    }

    /**
     * Make the queue not accept new items and waking up blocked consume.
     * if there are still new data trying to enter the queue, it will be handed
     * by {@param itemAfterTerminatedHandler}.
     */
    public void terminate(@Nullable Consumer<T> itemAfterTerminatedHandler) {
        // After wait for the in-flight item enqueue, it means the operation of terminate is finished.
        long stamp = tailLock.writeLock();
        try {
            terminated = true;
            if (itemAfterTerminatedHandler != null) {
                this.itemAfterTerminatedHandler = itemAfterTerminatedHandler;
            }
        } finally {
            tailLock.unlockWrite(stamp);
        }

        // Signal waiting consumer threads to prevent indefinite blocking after termination
        headLock.lock();
        try {
            isNotEmpty.signalAll();
        } finally {
            headLock.unlock();
        }
    }

    public boolean isTerminated() {
        return terminated;
    }

    private void expandArray() {
        // We already hold the tailLock
        headLock.lock();

        try {
            resizeArray(data.length * 2);
        } finally {
            headLock.unlock();
        }
    }

    /** Returns the current backing-array capacity, which can change concurrently. */
    public int capacity() {
        return capacity;
    }

    /**
     * Attempts to shrink a queue that is at most one-quarter full, leaving room for twice its size
     * and at least 64 elements. Does not wait for busy queue locks. No elements are discarded.
     *
     * @return the number of backing-array slots released, or zero if no shrink was performed
     */
    public int trim() {
        long stamp = tailLock.tryWriteLock();
        if (stamp == 0) {
            return 0;
        }
        try {
            if (!headLock.tryLock()) {
                return 0;
            }
            try {
                int oldCapacity = data.length;
                if (oldCapacity <= 64 || size > oldCapacity / 4) {
                    return 0;
                }
                // The occupancy check bounds size * 2 below the current capacity, avoiding overflow.
                int newCapacity = 64;
                while (newCapacity < size * 2) {
                    newCapacity *= 2;
                }
                resizeArray(newCapacity);
                return oldCapacity - newCapacity;
            } finally {
                headLock.unlock();
            }
        } finally {
            tailLock.unlockWrite(stamp);
        }
    }

    /**
     * Called with both queue locks held after resizing. Overrides must not throw or acquire other
     * queue locks. Intended for infrequent capacity accounting, not per-element notifications.
     */
    protected void capacityChanged(int newCapacity) {
    }

    @SuppressWarnings("unchecked")
    private void resizeArray(int newCapacity) {
        int size = this.size;
        T[] newData = (T[]) new Object[newCapacity];
        int oldHeadIndex = headIndex.value;
        for (int i = 0; i < size; i++) {
            newData[i] = data[oldHeadIndex];
            oldHeadIndex = (oldHeadIndex + 1) & (data.length - 1);
        }
        data = newData;
        headIndex.value = 0;
        tailIndex.value = size;
        capacity = newCapacity;
        capacityChanged(newCapacity);
    }

    static final class PaddedInt {
        private int value;

        // Padding to avoid false sharing
        public volatile int pi1 = 1;
        public volatile long p1 = 1L, p2 = 2L, p3 = 3L, p4 = 4L, p5 = 5L, p6 = 6L;

        public long exposeToAvoidOptimization() {
            return pi1 + p1 + p2 + p3 + p4 + p5 + p6;
        }
    }
}
