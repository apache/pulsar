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
package org.apache.bookkeeper.mledger;

import static org.apache.pulsar.common.util.Runnables.catchingAndLoggingThrowables;
import com.google.common.collect.Range;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Predicate;
import org.apache.bookkeeper.common.annotation.InterfaceAudience;
import org.apache.bookkeeper.common.annotation.InterfaceStability;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ClearBacklogCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.DeleteCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.FindEntryCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.MarkDeleteCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntriesCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntryCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.SkipEntriesCallback;
import org.apache.pulsar.common.policies.data.ManagedLedgerInternalStats;
import org.apache.pulsar.common.util.FutureUtil;

/**
 * A ManagedCursor is a persisted cursor inside a ManagedLedger.
 *
 * <p/>The ManagedCursor is used to read from the ManagedLedger and to signal when the consumer is done with the
 * messages that it has read before.
 *
 * <p>Only one read may advance this cursor at a time. A registered wait for new entries counts as a pending read.
 * An overlapping asynchronous read fails through {@link ReadEntriesCallback#readEntriesFailed} with a
 * {@link ManagedLedgerException.ConcurrentWaitCallbackException}, leaving the original read or wait intact.
 *
 * <p>A seek, rewind or successful reset completes a registered wait with an empty list. A read already in flight
 * returns an empty list if it succeeds after being displaced. A storage failure can still reach the caller.
 * A new read can start at the new position without waiting for the old storage request to complete.
 *
 * <p>Depending on the completion policy in {@link ManagedLedgerConfig}, successful read callbacks may run before the
 * asynchronous read method returns, including on the calling thread for a cache hit, or on another completing thread.
 * Failure callbacks can run inline regardless of that policy. Callers must coordinate reads advancing the cursor and
 * processing of their results: finish processing a result, or safely hand off its ownership, before the next read.
 * The next read may be initiated from a callback, but callers must account for reentrant completion. Do not infer
 * callback ordering or exclusive access to caller state from the order of entries within a result or the callback
 * thread. See {@link ReadEntriesCallback} for completion and entry ownership responsibilities.
 */
@InterfaceAudience.LimitedPrivate
@InterfaceStability.Stable
public interface ManagedCursor {

    String CURSOR_INTERNAL_PROPERTY_PREFIX = "#pulsar.internal.";

    @SuppressWarnings("checkstyle:javadoctype")
    enum FindPositionConstraint {
        SearchActiveEntries, SearchAllAvailableEntries
    }

    @SuppressWarnings("checkstyle:javadoctype")
    enum IndividualDeletedEntries {
        Include, Exclude
    }

    /**
     * Get the unique cursor name.
     *
     * @return the cursor name
     */
    String getName();

    /**
     * Get the last active time of the cursor.
     *
     * @return the last active time of the cursor
     */
    long getLastActive();

    /**
     * Update the last active time of the cursor.
     *
     */
    void updateLastActive();

    /**
     * Mark the cursor as idle, e.g. because its subscription has no consumers anymore. A cursor that is already idle
     * stays idle since the same time. The last active time of an idle cursor is the time since which it is idle: unlike
     * the last active time of a cursor in use, it is persisted with the cursor position and kept when the cursor is
     * recovered, until {@link #updateLastActive()} is called again.
     */
    default void markIdle() {
        updateLastActive();
    }

    /**
     * Return any properties that were associated with the last stored position.
     */
    Map<String, Long> getProperties();

    /**
     * Return any properties that were associated with the cursor.
     */
    Map<String, String> getCursorProperties();

    /**
     * Add a property associated with the cursor.
     *
     * Note: {@link ManagedLedgerException.BadVersionException} will be set in this {@link CompletableFuture},
     * if there are concurrent modification and store data has changed.
     *
     * @return a handle to the result of the operation
     */
    CompletableFuture<Void> putCursorProperty(String key, String value);

    /**
     * Set all properties associated with the cursor,
     * but internal properties(start with '#pulsar_internal.') are still preserved
     * and prohibit setting of internal properties by this method.
     *
     * Note: {@link ManagedLedgerException.BadVersionException} will be set in this {@link CompletableFuture},
     * if there are concurrent modification and store data has changed.
     *
     * @return a handle to the result of the operation
     */
    CompletableFuture<Void> setCursorProperties(Map<String, String> cursorProperties);

    /**
     * Remove a property associated with the cursor.
     *
     * Note: {@link ManagedLedgerException.BadVersionException} will be set in this {@link CompletableFuture},
     * if there are concurrent modification and store data has changed.
     *
     * @return a handle to the result of the operation
     */
    CompletableFuture<Void> removeCursorProperty(String key);

    /**
     * Modify the cursor properties with a read-modify-write function. The function receives a
     * copy of the current properties and returns the complete new map; the read it observes and
     * the write it produces are applied against the same snapshot, so a concurrent write that
     * changed the state the function observed cannot be overwritten by this update. The returned
     * map must not be {@code null} and must not contain {@code null} keys or values; a violation
     * fails the returned future with the original exception and leaves the properties untouched.
     *
     * <p>On a durable cursor, even an unchanged update can advance the metadata version
     * or fail with {@link ManagedLedgerException.BadVersionException}. Callers should be
     * prepared to retry on a version conflict. After a failed write the cursor best-effort
     * refreshes the cached snapshot from the store while it still owns the ledger, and completes
     * the call successfully when the refresh finds the write committed, which it recognizes by the
     * publication id the managed ledger's metadata store stamps on every cursor-info write. On a ledger
     * without an ownership checker only the cursor's own committed write is adopted, so a
     * conflict there is not refreshed. The refresh can itself fail or miss a write that commits
     * after it, so a caller deciding from {@link #getCursorProperties()} after a failure treats
     * the outcome as unknown. The function must be side-effect free and must not retain the
     * passed map.
     *
     * The default implementation is a best-effort, non-atomic fallback that applies the per-key
     * differences through the individual property operations; implementations with an atomic
     * variant should override it.
     *
     * @param updateFunction the read-modify-write function
     * @return a handle to the result of the operation
     */
    default CompletableFuture<Void> updateCursorProperties(
            Function<Map<String, String>, Map<String, String>> updateFunction) {
        // The diff baseline is the snapshot the closure read: an implementation can return a live
        // map, and diffing against it would turn another writer's concurrent change into a stale
        // overwrite even when the closure changed nothing.
        final Map<String, String> baseline =
                getCursorProperties() == null ? Map.of() : Map.copyOf(getCursorProperties());
        final Map<String, String> modified;
        try {
            modified = Map.copyOf(updateFunction.apply(new HashMap<>(baseline)));
        } catch (Exception e) {
            return FutureUtil.failedFuture(e);
        }
        CompletableFuture<Void> result = CompletableFuture.completedFuture(null);
        for (Map.Entry<String, String> entry : modified.entrySet()) {
            if (!entry.getValue().equals(baseline.get(entry.getKey()))) {
                result = result.thenCompose(__ -> putCursorProperty(entry.getKey(), entry.getValue()));
            }
        }
        for (String key : baseline.keySet()) {
            if (!modified.containsKey(key)) {
                result = result.thenCompose(__ -> removeCursorProperty(key));
            }
        }
        return result;
    }

    /**
     * Add a property associated with the last stored position.
     */
    boolean putProperty(String key, Long value);

    /**
     * Remove a property associated with the last stored position.
     */
    boolean removeProperty(String key);

    /**
     * Read entries from the ManagedLedger, up to the specified number. The returned list can be smaller.
     *
     * @param numberOfEntriesToRead
     *            maximum number of entries to return
     * @return the list of entries
     * @throws ManagedLedgerException.ConcurrentWaitCallbackException if another read or wait is pending
     * @throws ManagedLedgerException if the read otherwise fails
     */
    List<Entry> readEntries(int numberOfEntriesToRead) throws InterruptedException, ManagedLedgerException;

    /**
     * Asynchronously read entries from the ManagedLedger.
     *
     * @see #readEntries(int)
     * @param numberOfEntriesToRead
     *            maximum number of entries to return
     * @param callback
     *            receives {@link ManagedLedgerException.ConcurrentWaitCallbackException} if a read or wait is pending
     * @param ctx
     *            opaque context
     * @param maxPosition
     *            max position can read
     */
    void asyncReadEntries(int numberOfEntriesToRead, ReadEntriesCallback callback, Object ctx,
                          Position maxPosition);


    /**
     * Asynchronously read entries from the ManagedLedger.
     *
     * <p>The byte limit estimates the entry count using average entry sizes; it is not a strict limit on the returned
     * entries' total size. A logical read may use multiple storage requests to retrieve the requested entry range.
     *
     * @param numberOfEntriesToRead maximum number of entries to return
     * @param maxSizeBytes          estimated maximum size in bytes of the entries to return
     * @param callback
     *            receives {@link ManagedLedgerException.ConcurrentWaitCallbackException} if a read or wait is pending
     * @param ctx                   opaque context
     * @param maxPosition           max position can read
     */
    void asyncReadEntries(int numberOfEntriesToRead, long maxSizeBytes, ReadEntriesCallback callback,
                          Object ctx, Position maxPosition);

    /**
     * Asynchronously read entries from the ManagedLedger.
     *
     * @param numberOfEntriesToRead maximum number of entries to return
     * @param maxSizeBytes          max size in bytes of the entries to return
     * @param callback
     *            receives {@link ManagedLedgerException.ConcurrentWaitCallbackException} if a read or wait is pending
     * @param ctx                   opaque context
     * @param maxPosition           max position can read
     * @param skipCondition         predicate of read filter out
     */
    default void asyncReadEntriesWithSkip(int numberOfEntriesToRead, long maxSizeBytes, ReadEntriesCallback callback,
                                          Object ctx, Position maxPosition, Predicate<Position> skipCondition) {
        asyncReadEntries(numberOfEntriesToRead, maxSizeBytes, callback, ctx, maxPosition);
    }

    /**
     * Get 'N'th entry from the mark delete position in the cursor without updating any cursor positions.
     *
     * @param n
     *            entry position
     * @param deletedEntries
     *            skip individual deleted entries
     *
     * @return the entry
     *
     * @throws InterruptedException
     * @throws ManagedLedgerException
     */
    Entry getNthEntry(int n, IndividualDeletedEntries deletedEntries)
            throws InterruptedException, ManagedLedgerException;

    /**
     * Asynchronously get 'N'th entry from the mark delete position in the cursor without updating any cursor positions.
     *
     * @param n
     *            entry position
     * @param deletedEntries
     *            skip individual deleted entries
     * @param callback
     * @param ctx
     */
    void asyncGetNthEntry(int n, IndividualDeletedEntries deletedEntries, ReadEntryCallback callback,
            Object ctx);

    /**
     * Read entries from the ManagedLedger, up to the specified number. The returned list can be smaller.
     *
     * <p>If no entries are available, this method waits for a new entry. A seek, rewind or successful reset
     * can end the wait early and return an empty list.
     *
     * @param numberOfEntriesToRead
     *            maximum number of entries to return
     * @return the list of entries
     * @throws ManagedLedgerException.ConcurrentWaitCallbackException if another read or wait is pending
     * @throws ManagedLedgerException if the read otherwise fails
     */
    List<Entry> readEntriesOrWait(int numberOfEntriesToRead) throws InterruptedException, ManagedLedgerException;

    /**
     * Read entries from the ManagedLedger, up to the specified number and size.
     *
     * <p>If no entries are available, this method waits for a new entry. A seek, rewind or successful reset
     * can end the wait early and return an empty list.
     *
     * @param maxEntries
     *            maximum number of entries to return
     * @param maxSizeBytes
     *            max size in bytes of the entries to return
     * @return the list of entries
     * @throws ManagedLedgerException.ConcurrentWaitCallbackException if another read or wait is pending
     * @throws ManagedLedgerException if the read otherwise fails
     */
    List<Entry> readEntriesOrWait(int maxEntries, long maxSizeBytes)
            throws InterruptedException, ManagedLedgerException;

    /**
     * Asynchronously read entries from the ManagedLedger.
     *
     * <p>If no entries are available, the accepted read waits for a new entry. A seek, rewind or successful
     * reset can complete the wait with an empty list.
     *
     * @see #readEntriesOrWait(int)
     * @param numberOfEntriesToRead
     *            maximum number of entries to return
     * @param callback
     *            receives {@link ManagedLedgerException.ConcurrentWaitCallbackException} if a read or wait is pending
     * @param ctx
     *            opaque context
     * @param maxPosition
     *            max position can read
     */
    void asyncReadEntriesOrWait(int numberOfEntriesToRead, ReadEntriesCallback callback, Object ctx,
                                Position maxPosition);

    /**
     * Asynchronously read entries from the ManagedLedger, up to the specified number and size.
     *
     * <p>If no entries are available, the accepted read waits for a new entry. A seek, rewind or successful
     * reset can complete the wait with an empty list.
     *
     * @see #readEntriesOrWait(int, long)
     * @param maxEntries
     *            maximum number of entries to return
     * @param maxSizeBytes
     *            max size in bytes of the entries to return
     * @param callback
     *            receives {@link ManagedLedgerException.ConcurrentWaitCallbackException} if a read or wait is pending
     * @param ctx
     *            opaque context
     * @param maxPosition
     *            max position can read
     */
    void asyncReadEntriesOrWait(int maxEntries, long maxSizeBytes, ReadEntriesCallback callback, Object ctx,
                                Position maxPosition);

    /**
     * Asynchronously read entries from the ManagedLedger, up to the specified number and size.
     *
     * <p>If no entries are available, the accepted read waits for a new entry. A seek, rewind or successful
     * reset can complete the wait with an empty list.
     *
     * @see #readEntriesOrWait(int, long)
     * @param maxEntries
     *            maximum number of entries to return
     * @param callback
     *            receives {@link ManagedLedgerException.ConcurrentWaitCallbackException} if a read or wait is pending
     * @param ctx
     *            opaque context
     * @param maxPosition
     *            max position can read
     * @param skipCondition
     *            predicate of read filter out
     */
    default void asyncReadEntriesWithSkipOrWait(int maxEntries, ReadEntriesCallback callback, Object ctx,
                                                Position maxPosition, Predicate<Position> skipCondition) {
        asyncReadEntriesOrWait(maxEntries, callback, ctx, maxPosition);
    }

    /**
     * Asynchronously read entries from the ManagedLedger, up to the specified number and size.
     *
     * <p>If no entries are available, the accepted read waits for a new entry. A seek, rewind or successful
     * reset can complete the wait with an empty list.
     *
     * @see #readEntriesOrWait(int, long)
     * @param maxEntries
     *            maximum number of entries to return
     * @param maxSizeBytes
     *            max size in bytes of the entries to return
     * @param callback
     *            receives {@link ManagedLedgerException.ConcurrentWaitCallbackException} if a read or wait is pending
     * @param ctx
     *            opaque context
     * @param maxPosition
     *            max position can read
     * @param skipCondition
     *            predicate of read filter out
     */
    default void asyncReadEntriesWithSkipOrWait(int maxEntries, long maxSizeBytes, ReadEntriesCallback callback,
                                                Object ctx, Position maxPosition,
                                                Predicate<Position> skipCondition) {
        asyncReadEntriesOrWait(maxEntries, maxSizeBytes, callback, ctx, maxPosition);
    }

    /**
     * Cancel a registered wait for new entries. A read already dispatched to storage cannot be cancelled here.
     *
     * @see #asyncReadEntriesOrWait(int, ReadEntriesCallback, Object, Position)
     * @return true if this call cancelled a registered wait, false otherwise
     */
    boolean cancelPendingReadRequest();

    /**
     * Tells whether this cursor has already consumed all the available entries.
     *
     * <p/>This method is not blocking.
     *
     * @return true if there are pending entries to read, false otherwise
     */
    boolean hasMoreEntries();

    /**
     * Return the number of messages that this cursor still has to read.
     *
     * <p/>This method has linear time complexity on the number of ledgers included in the managed ledger.
     *
     * @return the number of entries
     */
    long getNumberOfEntries();

    /**
     * Return the number of non-deleted messages on this cursor.
     *
     * <p/>This will also include messages that have already been read from the cursor but not deleted or mark-deleted
     * yet.
     *
     * <p/>This method has linear time complexity on the number of ledgers included in the managed ledger.
     *
     * @param isPrecise set to true to get precise backlog count
     * @return the number of entries
     */
    long getNumberOfEntriesInBacklog(boolean isPrecise);

    /**
     * Return whether this cursor has non-deleted messages in backlog.
     *
     * @return true if there is at least one entry in backlog
     */
    default boolean hasBacklog() {
        return hasBacklog(true);
    }

    /**
     * Return whether this cursor has non-deleted messages in backlog.
     *
     * @param isPrecise set to true to get a precise backlog check
     * @return true if there is at least one entry in backlog
     */
    default boolean hasBacklog(boolean isPrecise) {
        return getNumberOfEntriesInBacklog(isPrecise) > 0;
    }

    /**
     * This signals that the reader is done with all the entries up to "position" (included). This can potentially
     * trigger a ledger deletion, if all the other cursors are done too with the underlying ledger.
     *
     * @param position
     *            the last position that have been successfully consumed
     *
     * @throws ManagedLedgerException
     */
    void markDelete(Position position) throws InterruptedException, ManagedLedgerException;

    /**
     * This signals that the reader is done with all the entries up to "position" (included). This can potentially
     * trigger a ledger deletion, if all the other cursors are done too with the underlying ledger.
     *
     * @param position
     *            the last position that have been successfully consumed
     * @param properties
     *            additional user-defined properties that can be associated with a particular cursor position
     *
     * @throws ManagedLedgerException
     */
    void markDelete(Position position, Map<String, Long> properties)
            throws InterruptedException, ManagedLedgerException;

    /**
     * Asynchronous mark delete.
     *
     * <p>The properties of the cursor are replaced with an empty map. To keep the existing properties, use
     * {@link #asyncMarkDelete(Position, Map, MarkDeleteCallback, Object)} with {@code null} properties.
     *
     * @see #markDelete(Position)
     * @param position
     *            the last position that have been successfully consumed
     * @param callback
     *            callback object
     * @param ctx
     *            opaque context
     */
    void asyncMarkDelete(Position position, MarkDeleteCallback callback, Object ctx);

    /**
     * Asynchronous mark delete.
     *
     * @see #markDelete(Position)
     * @param position
     *            the last position that have been successfully consumed
     * @param properties
     *            additional user-defined properties that can be associated with a particular cursor position;
     *            {@code null} keeps the existing properties of the cursor
     * @param callback
     *            callback object
     * @param ctx
     *            opaque context
     */
    void asyncMarkDelete(Position position, Map<String, Long> properties, MarkDeleteCallback callback, Object ctx);

    /**
     * Delete a single message.
     *
     * <p/>Mark a single message for deletion. When all the previous messages are all deleted, then markDelete() will be
     * called internally to advance the persistent acknowledged position.
     *
     * <p/>The deletion of the message is not persisted into the durable storage and cannot be recovered upon the
     * reopening of the ManagedLedger
     *
     * @param position
     *            the position of the message to be deleted
     */
    void delete(Position position) throws InterruptedException, ManagedLedgerException;

    /**
     * Delete a single message asynchronously
     *
     * <p/>Mark a single message for deletion. When all the previous messages are all deleted, then markDelete() will be
     * called internally to advance the persistent acknowledged position.
     *
     * <p/>The deletion of the message is not persisted into the durable storage and cannot be recovered upon the
     * reopening of the ManagedLedger
     *
     * @param position
     *            the position of the message to be deleted
     * @param callback
     *            callback object
     * @param ctx
     *            opaque context
     */
    void asyncDelete(Position position, DeleteCallback callback, Object ctx);


    /**
     * Delete a group of entries.
     *
     * <p/>
     * Mark multiple single messages for deletion. When all the previous messages are all deleted, then markDelete()
     * will be called internally to advance the persistent acknowledged position.
     *
     * <p/>
     * The deletion of the message is not persisted into the durable storage and cannot be recovered upon the reopening
     * of the ManagedLedger
     *
     * @param positions
     *            positions of the messages to be deleted
     */
    void delete(Iterable<Position> positions) throws InterruptedException, ManagedLedgerException;

    /**
     * Delete a group of messages asynchronously
     *
     * <p/>
     * Mark a group of messages for deletion. When all the previous messages are all deleted, then markDelete() will be
     * called internally to advance the persistent acknowledged position.
     *
     * <p/>
     * The deletion of the messages is not persisted into the durable storage and cannot be recovered upon the reopening
     * of the ManagedLedger
     *
     * @param position
     *            the positions of the messages to be deleted
     * @param callback
     *            callback object
     * @param ctx
     *            opaque context
     */
    void asyncDelete(Iterable<Position> position, DeleteCallback callback, Object ctx);

    /**
     * Get the read position. This points to the next message to be read from the cursor.
     *
     * @return the read position
     */
    Position getReadPosition();

    /**
     * Get the newest mark deleted position on this cursor.
     *
     * @return the mark deleted position
     */
    Position getMarkDeletedPosition();

    /** Local Unix time in milliseconds of the latest forward mark-delete movement, or zero if unobserved. */
    default long getLastMarkDeleteAdvancedAt() {
        return 0;
    }

    /**
     * Get the persistent newest mark deleted position on this cursor.
     *
     * @return the persistent mark deleted position
     */
    Position getPersistentMarkDeletedPosition();

    /**
     * Rewind the cursor to the mark deleted position to replay all the already read but not yet mark deleted messages.
     *
     * <p/>The next message to be read is the one after the current mark deleted message.
     */
    void rewind();

    default void rewind(boolean readCompacted) {
        rewind();
    }

    /**
     * Move the cursor to a different read position.
     *
     * <p/>If the new position happens to be before the already mark deleted position, it will be set to the mark
     * deleted position instead.
     *
     * @param newReadPosition
     *            the position where to move the cursor
     */
    default void seek(Position newReadPosition) {
        seek(newReadPosition, false);
    }

    void seek(Position newReadPosition, boolean force);

    /**
     * Clear the cursor backlog.
     *
     * <p/>Consume all the entries for this cursor.
     */
    void clearBacklog() throws InterruptedException, ManagedLedgerException;

    /**
     * Clear the cursor backlog.
     *
     * <p/>Consume all the entries for this cursor.
     *
     * @param callback
     *            callback object
     * @param ctx
     *            opaque context
     */
    void asyncClearBacklog(ClearBacklogCallback callback, Object ctx);

    /**
     * Skip n entries from the read position of this cursor.
     *
     * @param numEntriesToSkip
     *            number of entries to skip
     * @param deletedEntries
     *            skip individual deleted entries
     * @throws InterruptedException
     * @throws ManagedLedgerException
     */
    void skipEntries(int numEntriesToSkip, IndividualDeletedEntries deletedEntries)
            throws InterruptedException, ManagedLedgerException;

    /**
     * Skip n entries from the read position of this cursor.
     *
     * @param numEntriesToSkip
     *            number of entries to skip
     * @param deletedEntries
     *            skip individual deleted entries
     * @param callback
     *            callback object
     * @param ctx
     *            opaque context
     */
    void asyncSkipEntries(int numEntriesToSkip, IndividualDeletedEntries deletedEntries,
             SkipEntriesCallback callback, Object ctx);

    /**
     * Find the newest entry that matches the given predicate.  Will only search among active entries
     *
     * @param condition
     *            predicate that reads an entry an applies a condition
     * @return Position of the newest entry that matches the given predicate
     * @throws InterruptedException
     * @throws ManagedLedgerException
     */
    Position findNewestMatching(Predicate<Entry> condition) throws InterruptedException, ManagedLedgerException;

    /**
     * Scan the cursor from the current position up to the end.
     * Please note that this is an expensive operation
     * @param startingPosition the position to start from, if not provided the scan will start from
     *                         the lastDeleteMarkPosition
     * @param condition a condition to continue the scan, the condition can access the entry
     * @param batchSize number of entries to process at each read
     * @param maxEntries maximum number of entries to scan
     * @param timeOutMs maximum time to spend on this operation
     * @throws InterruptedException
     * @throws ManagedLedgerException
     */
    default CompletableFuture<ScanOutcome> scan(Optional<Position> startingPosition,
                                                Predicate<Entry> condition,
                                                int batchSize, long maxEntries, long timeOutMs) {
        return CompletableFuture.failedFuture(new UnsupportedOperationException());
    }

    /**
     * Find the newest entry that matches the given predicate.
     *
     * @param constraint
     *            search only active entries or all entries
     * @param condition
     *            predicate that reads an entry an applies a condition
     * @return Position of the newest entry that matches the given predicate
     * @throws InterruptedException
     * @throws ManagedLedgerException
     */
    Position findNewestMatching(FindPositionConstraint constraint, Predicate<Entry> condition)
            throws InterruptedException, ManagedLedgerException;

    /**
     * Find the newest entry that matches the given predicate.
     *
     * @param constraint
     *            search only active entries or all entries
     * @param condition
     *            predicate that reads an entry an applies a condition
     * @param callback
     *            callback object returning the resultant position
     * @param ctx
     *            opaque context
     */
    void asyncFindNewestMatching(FindPositionConstraint constraint, Predicate<Entry> condition,
            FindEntryCallback callback, Object ctx);

    /**
     * Find the newest entry that matches the given predicate.
     *
     * @param constraint
     *            search only active entries or all entries
     * @param condition
     *            predicate that reads an entry an applies a condition
     * @param callback
     *            callback object returning the resultant position
     * @param ctx
     *            opaque context
     * @param isFindFromLedger
     *            find the newest entry from ledger
     */
    void asyncFindNewestMatching(FindPositionConstraint constraint, Predicate<Entry> condition,
            FindEntryCallback callback, Object ctx, boolean isFindFromLedger);


    /**
     * Find the newest entry that matches the given predicate.
     *
     * @param constraint
     *            search only active entries or all entries
     * @param condition
     *            predicate that reads an entry an applies a condition
     * @param callback
     *            callback object returning the resultant position
     * @param startPosition
     *           start position to search from.
     * @param endPosition
     *          end position to search to.
     * @param ctx
     *            opaque context
     * @param isFindFromLedger
     *            find the newest entry from ledger
     */
    default void asyncFindNewestMatching(FindPositionConstraint constraint, Predicate<Entry> condition,
                                 Position startPosition, Position endPosition, FindEntryCallback callback,
                                 Object ctx, boolean isFindFromLedger) {
        asyncFindNewestMatching(constraint, condition, callback, ctx, isFindFromLedger);
    }

    /**
     * reset the cursor to specified position to enable replay of messages.
     *
     * @param position
     *            position to move the cursor to
     * @throws InterruptedException
     * @throws ManagedLedgerException
     */
    void resetCursor(Position position) throws InterruptedException, ManagedLedgerException;

    /**
     * reset the cursor to specified position to enable replay of messages.
     *
     * @param position
     *            position to move the cursor to
     * @param forceReset
     *            whether to force reset the position even if the position is no longer in the managed ledger,
     *            this is used by compacted topic which has data in the compacted ledger, to ensure the cursor can
     *            read data from the compacted ledger.
     * @param callback
     *            callback object
     */
    void asyncResetCursor(Position position, boolean forceReset, AsyncCallbacks.ResetCursorCallback callback);

    /**
     * Read the specified set of positions from ManagedLedger.
     *
     * @param positions
     *            set of positions to read
     * @return the list of entries
     * @throws InterruptedException
     * @throws ManagedLedgerException
     */
    List<Entry> replayEntries(Set<? extends Position> positions)
            throws InterruptedException, ManagedLedgerException;

    /**
     * Read the specified set of positions from ManagedLedger without ordering.
     *
     * @param positions
     *            set of positions to read
     * @param callback
     *            callback object returning the list of entries
     * @param ctx
     *            opaque context
     * @return skipped positions
     *              set of positions which are already deleted/acknowledged and skipped while replaying them
     */
    Set<? extends Position> asyncReplayEntries(
        Set<? extends Position> positions, ReadEntriesCallback callback, Object ctx);

    /**
     * Read the specified set of positions from ManagedLedger.
     *
     * @param positions
     *            set of positions to read
     * @param callback
     *            callback object returning the list of entries
     * @param ctx
     *            opaque context
     * @param sortEntries
     *            callback with sorted entry list.
     * @return skipped positions
     *              set of positions which are already deleted/acknowledged and skipped while replaying them
     */
    Set<? extends Position> asyncReplayEntries(
            Set<? extends Position> positions, ReadEntriesCallback callback, Object ctx, boolean sortEntries);

    /**
     * Close the cursor and releases the associated resources.
     *
     * @throws InterruptedException
     * @throws ManagedLedgerException
     */
    void close() throws InterruptedException, ManagedLedgerException;

    /**
     * Close the cursor asynchronously and release the associated resources.
     *
     * @param callback
     *            callback object
     * @param ctx
     *            opaque context
     */
    void asyncClose(AsyncCallbacks.CloseCallback callback, Object ctx);

    /**
     * Get the first position.
     *
     * @return the first position, or {@code null} if the managed ledger has no data ledgers
     */
    Position getFirstPosition();

    /**
     * Activate cursor: EntryCacheManager caches entries only for activated-cursors.
     *
     */
    void setActive();

    /**
     * Deactivate cursor.
     *
     */
    void setInactive();

    /**
     * A cursor that is set as always-inactive  will never trigger the caching of
     * entries.
     */
    void setAlwaysInactive();

    /**
     * Checks if cursor is active or not.
     *
     * @return
     */
    boolean isActive();

    /**
     * Tells whether the cursor is durable or just kept in memory.
     */
    boolean isDurable();

    /**
     * Returns total number of entries from the first not-acked message to current dispatching position.
     *
     * @return
     */
    long getNumberOfEntriesSinceFirstNotAckedMessage();

    /**
     * Returns number of mark-Delete range.
     *
     * @return
     */
    int getTotalNonContiguousDeletedMessagesRange();

    /**
     * Returns the serialized size of mark-Delete ranges.
     */
    int getNonContiguousDeletedMessagesRangeSerializedSize();

    /**
     * Returns the estimated size of the unacknowledged backlog for this cursor.
     *
     * @return the estimated size from the mark delete position of the cursor
     */
    long getEstimatedSizeSinceMarkDeletePosition();

    /**
     * If a ledger is lost, this ledger will be skipped after enabled "autoSkipNonRecoverableData", and the method is
     * used to delete information about this ledger in the ManagedCursor.
     */
    default void skipNonRecoverableLedger(long ledgerId){}

    /**
     * Returns cursor throttle mark-delete rate.
     *
     * @return
     */
    double getThrottleMarkDelete();

    /**
     * Update throttle mark delete rate.
     *
     */
    void setThrottleMarkDelete(double throttleMarkDelete);

    /**
     * Get {@link ManagedLedger} attached with cursor.
     *
     * @return ManagedLedger
     */
    ManagedLedger getManagedLedger();

    /**
     * Schedule a continuation of a read callback.
     *
     * <p>Implementations that deliver read callbacks on a dedicated execution context should override this method
     * to run the continuation on that same execution context.
     *
     * @param callback the callback continuation
     * @param delay the delay before executing the continuation
     * @param unit the time unit of the delay
     */
    default void scheduleReadCallback(Runnable callback, long delay, TimeUnit unit) {
        CompletableFuture.delayedExecutor(delay, unit).execute(catchingAndLoggingThrowables(callback));
    }

    /**
     * Get last individual deleted range.
     * @return range
     */
    Range<Position> getLastIndividualDeletedRange();

    /**
     * Trim delete entries for the given entries.
     */
    void trimDeletedEntries(List<Entry> entries);

    /**
     * Get deleted batch indexes list for a batch message.
     */
    long[] getDeletedBatchIndexesAsLongArray(Position position);

    /**
     * Get deleted batch indexes using ledger and entry IDs. Implementations may avoid creating a position when
     * no batch-index acknowledgements are recorded. The default preserves existing cursor implementations.
     */
    default long[] getDeletedBatchIndexesAsLongArray(long ledgerId, long entryId) {
        return getDeletedBatchIndexesAsLongArray(PositionFactory.create(ledgerId, entryId));
    }

    /**
     * @return the managed cursor stats MBean
     */
    ManagedCursorMXBean getStats();

    /**
     * Checks if read position changed since this method was called last time.
     *
     * @return if read position changed
     */
    boolean checkAndUpdateReadPositionChanged();

    /**
     * Checks if the cursor is closed.
     * @return whether this cursor is closed.
     */
    boolean isClosed();

    default boolean isCursorDataFullyPersistable() {
        return true;
    }

    /**
     * Called by the system to trigger periodic rollover in absence of activity.
     */
    default boolean periodicRollover() {
        return false;
    }

    /**
     * Get the attributes associated with the cursor.
     *
     * @return the attributes associated with the cursor
     */
    default ManagedCursorAttributes getManagedCursorAttributes() {
        return new ManagedCursorAttributes(this);
    }

    ManagedLedgerInternalStats.CursorStats getCursorStats();

    boolean isMessageDeleted(Position position);

    ManagedCursor duplicateNonDurableCursor(String nonDurableCursorName) throws ManagedLedgerException;

    long[] getBatchPositionAckSet(Position position);

    int applyMaxSizeCap(int maxEntries, long maxSizeBytes);

    void updateReadStats(int readEntriesCount, long readEntriesSize);
}
