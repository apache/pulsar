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
package org.apache.pulsar.compaction;

import io.netty.buffer.ByteBuf;
import io.netty.util.ReferenceCountUtil;
import java.time.Duration;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import lombok.CustomLog;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.client.LedgerHandle;
import org.apache.bookkeeper.mledger.impl.LedgerMetadataUtils;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.CryptoKeyReader;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Reader;
import org.apache.pulsar.client.impl.BatchMessageIdImpl;
import org.apache.pulsar.client.impl.CompactionReaderImpl;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.client.impl.MessageImpl;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.RawBatchMessageContainerImpl;
import org.apache.pulsar.common.topics.TopicCompactionStrategy;
import org.apache.pulsar.common.util.FutureUtil;

/**
 * Compaction will go through the topic in two passes. The first pass
 * selects valid message(defined in the TopicCompactionStrategy.isValid())
 * for each key in the topic. Then, the second pass writes these values
 * to a ledger.
 *
 * <p>As the first pass caches the entire message(not just offset) for each key into a map,
 * this compaction could be memory intensive if the message payload is large.
 */
@CustomLog
public class StrategicTwoPhaseCompactor extends PublishingOrderCompactor {
    private static final int MAX_OUTSTANDING = 500;
    private static final int MAX_READER_RECONNECT_WAITING_TIME_IN_MILLIS = 20 * 1000;
    private final Duration phaseOneLoopReadTimeout;

    public StrategicTwoPhaseCompactor(ServiceConfiguration conf,
                                      PulsarClient pulsar,
                                      BookKeeper bk,
                                      ScheduledExecutorService scheduler) {
        super(conf, pulsar, bk, scheduler);
        phaseOneLoopReadTimeout = Duration.ofSeconds(conf.getBrokerServiceCompactionPhaseOneLoopTimeInSeconds());
    }

    public CompletableFuture<Long> compact(String topic) {
        return FutureUtil.failedFuture(new UnsupportedOperationException());
    }

    public <T> CompletableFuture<Long> compact(String topic,
                                               TopicCompactionStrategy<T> strategy) {
        return compact(topic, strategy, null);
    }

    @SuppressWarnings("unchecked")
    public <T> CompletableFuture<Long> compact(String topic,
                                               TopicCompactionStrategy<T> strategy,
                                               CryptoKeyReader cryptoKeyReader) {
        CompletableFuture<Consumer<T>> consumerFuture = new CompletableFuture<>();
        CompactionReaderImpl reader = CompactionReaderImpl.create(
                (PulsarClientImpl) pulsar, strategy.getSchema(), topic, consumerFuture, cryptoKeyReader);

        return consumerFuture.thenComposeAsync(
                __ -> compactAndCloseReader(reader, strategy, cryptoKeyReader), scheduler);
    }

    @SuppressWarnings("unchecked")
    <T> CompletableFuture<Long> doCompaction(Reader<T> reader, TopicCompactionStrategy strategy,
                                            CryptoKeyReader cryptoKeyReader) {

        if (!(reader instanceof CompactionReaderImpl<T>)) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("reader has to be CompactionReaderImpl"));
        }
        // Batch state belongs to one attempt: a failed write must not leave messages or encryption state
        // in the next compaction, even when the same compactor instance is reused.
        RawBatchMessageContainerImpl batchMessageContainer = new RawBatchMessageContainerImpl();
        batchMessageContainer.setCryptoKeyReader(cryptoKeyReader);
        CompletableFuture<Long> compaction = reader.hasMessageAvailableAsync()
                .thenCompose(available -> {
                    if (available) {
                        return phaseOne(reader, strategy)
                                .thenCompose((result) -> phaseTwo(result, reader, bk, batchMessageContainer));
                    } else {
                        log.info().attr("topic", reader.getTopic()).log("Skip compaction of the empty topic");
                        return CompletableFuture.completedFuture(-1L);
                    }
                });
        return compaction.whenCompleteAsync((__, exception) -> {
            // This requires a single-threaded scheduler, as provided by PulsarService.getCompactorExecutor(),
            // to serialize failure cleanup with the phase-two loop. Queued loop tasks check their
            // terminal future before touching this container.
            if (exception != null) {
                batchMessageContainer.discard(new PulsarClientException(exception));
            }
        }, scheduler);
    }

    <T> CompletableFuture<Long> compactAndCloseReader(Reader<T> reader, TopicCompactionStrategy strategy,
                                                     CryptoKeyReader cryptoKeyReader) {
        CompletableFuture<Long> promise = new CompletableFuture<>();
        mxBean.addCompactionStartOp(reader.getTopic());
        doCompaction(reader, strategy, cryptoKeyReader).whenComplete(
                (ledgerId, exception) -> {
                    log.info().attr("ledgerId", ledgerId).log("Completed doCompaction");
                    reader.closeAsync().whenComplete((v, exception2) -> {
                        if (exception2 != null) {
                            log.warn()
                                    .attr("handle", reader)
                                    .attr("ignoring", exception2)
                                    .log("Error closing reader handle , ignoring");
                        }
                        if (exception != null) {
                            // complete with original exception
                            mxBean.addCompactionEndOp(reader.getTopic(), false);
                            promise.completeExceptionally(exception);
                        } else {
                            mxBean.addCompactionEndOp(reader.getTopic(), true);
                            promise.complete(ledgerId);
                        }
                    });
                });
        return promise;
    }

    private <T> boolean doCompactMessage(
            Message<T> msg, PhaseOneResult<T> result, TopicCompactionStrategy<T> strategy) {
        Map<String, Message<T>> cache = result.cache;
        String key = msg.getKey();

        if (key == null) {
            msg.release();
            return true;
        }
        T val = msg.getValue();
        Message<T> prev = cache.get(key);
        T prevVal = prev == null ? null : prev.getValue();

        if (!strategy.shouldKeepLeft(prevVal, val)) {
            if (val != null && msg.size() > 0) {
                cache.remove(key); // to reorder
                cache.put(key, msg);
            } else {
                cache.remove(key);
                msg.release();
            }

            if (prev != null) {
                prev.release();
            }

            result.validCompactionCount.incrementAndGet();
            return true;
        } else {
            msg.release();
            result.invalidCompactionCount.incrementAndGet();
            return false;
        }

    }

    private static class PhaseOneResult<T> {
        MessageId firstId;
        MessageId lastId; // last read messageId
        Map<String, Message<T>> cache;

        AtomicInteger invalidCompactionCount;

        AtomicInteger validCompactionCount;

        AtomicInteger numReadMessages;

        String topic;

        PhaseOneResult(String topic) {
            this.topic = topic;
            cache = new LinkedHashMap<>();
            invalidCompactionCount = new AtomicInteger();
            validCompactionCount = new AtomicInteger();
            numReadMessages = new AtomicInteger();
        }

        @Override
        public String toString() {
            return String.format(
                    "{Topic:%s, firstId:%s, lastId:%s, cache.size:%d, "
                            + "invalidCompactionCount:%d, validCompactionCount:%d, numReadMessages:%d}",
                    topic,
                    firstId != null ? firstId.toString() : "",
                    lastId != null ? lastId.toString() : "",
                    cache.size(),
                    invalidCompactionCount.get(),
                    validCompactionCount.get(),
                    numReadMessages.get());
        }
    }

    @SuppressWarnings("unchecked")
    private <T> CompletableFuture<PhaseOneResult> phaseOne(Reader<T> reader, TopicCompactionStrategy strategy) {
        CompletableFuture<PhaseOneResult> promise = new CompletableFuture<>();
        PhaseOneResult<T> result = new PhaseOneResult(reader.getTopic());

        ((CompactionReaderImpl<T>) reader).getLastMessageIdAsync()
                .thenAccept(lastMessageId -> {
                    log.info()
                            .attr("topic", reader.getTopic())
                            .attr("lastMessageId", lastMessageId)
                            .log("Commencing phase one of compaction");
                    result.lastId = copyMessageId(lastMessageId);
                    phaseOneLoop(reader, promise, result, strategy);
                }).exceptionally(ex -> {
                    promise.completeExceptionally(ex);
                    return null;
                });

        return promise;

    }

    private static MessageId copyMessageId(MessageId msgId) {
        if (msgId instanceof BatchMessageIdImpl) {
            BatchMessageIdImpl tempId = (BatchMessageIdImpl) msgId;
            return new BatchMessageIdImpl(tempId);
        } else if (msgId instanceof MessageIdImpl) {
            MessageIdImpl tempId = (MessageIdImpl) msgId;
            return new MessageIdImpl(tempId.getLedgerId(), tempId.getEntryId(),
                    tempId.getPartitionIndex());
        } else {
            throw new IllegalStateException("Unknown lastMessageId type");
        }
    }

    private <T> void phaseOneLoop(Reader<T> reader, CompletableFuture<PhaseOneResult> promise,
                                  PhaseOneResult<T> result, TopicCompactionStrategy<T> strategy) {

        if (promise.isDone()) {
            return;
        }

        CompletableFuture<Message<T>> future = reader.readNextAsync();
        FutureUtil.addTimeoutHandling(future,
                phaseOneLoopReadTimeout, scheduler,
                () -> FutureUtil.createTimeoutException("Timeout", getClass(),
                        "phaseOneLoop(...)"));

        future.thenAcceptAsync(msg -> {

            MessageId id = msg.getMessageId();
            boolean completed = false;
            if (result.lastId.compareTo(id) == 0) {
                completed = true;
            }

            result.numReadMessages.incrementAndGet();
            mxBean.addCompactionReadOp(reader.getTopic(), msg.size());
            if (doCompactMessage(msg, result, strategy)) {
                mxBean.addCompactionRemovedEvent(reader.getTopic());
            }
            //set ids in the result
            if (result.firstId == null) {
                result.firstId = copyMessageId(id);
                log.info().attr("firstId", result.firstId).log("Resetting cursor to firstId");
                try {
                    reader.seek(result.firstId);
                } catch (Throwable e) {
                    throw new RuntimeException(
                            String.format("Failed while resetting the cursor to firstId:%s", result.firstId), e);
                }
                // reconnect after cursor reset.
                waitForReconnection(reader);
            }
            if (completed) {
                promise.complete(result);
            } else {
                phaseOneLoop(reader, promise, result, strategy);
            }

        }, scheduler).exceptionally(ex -> {
            promise.completeExceptionally(ex);
            return null;
        });

    }

    private <T> void waitForReconnection(Reader<T> reader) {
        long started = System.currentTimeMillis();

        // initial sleep
        try {
            Thread.sleep(100);
        } catch (InterruptedException e) {
        }
        while (!reader.isConnected()) {
            long now = System.currentTimeMillis();
            if (now - started > MAX_READER_RECONNECT_WAITING_TIME_IN_MILLIS) {
                String errorMsg = String.format(
                        "Reader has not been reconnected for %d secs. Stopping the compaction.",
                        MAX_READER_RECONNECT_WAITING_TIME_IN_MILLIS / 1000);
                log.error(errorMsg);
                throw new RuntimeException(errorMsg);
            }
            log.warn()
                    .attr("elapsed", now - started)
                    .log("Reader has not been reconnected after the cursor reset. elapsed: ms. Retrying soon.");
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                log.warn().exception(e).log("The thread got interrupted while waiting. continuing");
            }
        }
    }

    private <T> CompletableFuture<Long> phaseTwo(PhaseOneResult<T> phaseOneResult, Reader<T> reader, BookKeeper bk,
                                                RawBatchMessageContainerImpl batchMessageContainer) {
        log.info().attr("result", phaseOneResult).log("Completed phase one");
        Map<String, byte[]> metadata =
                LedgerMetadataUtils.buildMetadataForCompactedLedger(
                        phaseOneResult.topic, phaseOneResult.lastId.toByteArray());
        return createLedger(bk, metadata, phaseOneResult.topic)
                .thenCompose((ledger) -> {
                    log.info()
                            .attr("topic", phaseOneResult.topic)
                            .attr("firstId", phaseOneResult.firstId)
                            .attr("lastId", phaseOneResult.lastId)
                            .attr("compactingCount", phaseOneResult.cache.size())
                            .attr("ledgerId", ledger.getId())
                            .log("Commencing phase two of compaction");
                    return runPhaseTwo(phaseOneResult, reader, ledger, bk, batchMessageContainer);
                });
    }

    private <T> CompletableFuture<Long> runPhaseTwo(
            PhaseOneResult<T> phaseOneResult, Reader<T> reader, LedgerHandle ledger, BookKeeper bk,
            RawBatchMessageContainerImpl batchMessageContainer) {
        CompletableFuture<Long> promise = new CompletableFuture<>();
        Semaphore outstanding = new Semaphore(MAX_OUTSTANDING);
        CompletableFuture<Void> loopPromise = new CompletableFuture<>();
        AtomicBoolean ackSent = new AtomicBoolean();
        phaseTwoLoop(phaseOneResult.topic, phaseOneResult.cache.values().iterator(), ledger,
                outstanding, loopPromise, batchMessageContainer);
        loopPromise.thenCompose((v) -> {
                    log.info()
                            .attr("numMessagesInBatch", batchMessageContainer.getNumMessagesInBatch())
                            .log("Flushing batch container");
                    return addToCompactedLedger(ledger, null, reader.getTopic(), outstanding, batchMessageContainer)
                            .whenComplete((res, exception2) -> {
                                if (exception2 != null) {
                                    promise.completeExceptionally(exception2);
                                    return;
                                }
                            });
                })
                // Close before publishing the ledger: a close failure must not delete a ledger
                // already referenced by the compaction subscription.
                .thenCompose(v -> closeLedger(ledger))
                .thenCompose(v -> {
                    if (!reader.isConnected()) {
                        // The acknowledgment would fail without being sent, so the ledger is safe to delete.
                        return FutureUtil.failedFuture(new PulsarClientException.NotConnectedException(
                                "Reader is not connected, cannot acknowledge the compacted ledger"));
                    }
                    log.info().attr("lastId", phaseOneResult.lastId).log("Acking ledger");
                    ackSent.set(true);
                    return ((CompactionReaderImpl<T>) reader)
                            .acknowledgeCumulativeAsync(
                                    phaseOneResult.lastId, Map.of(COMPACTED_TOPIC_LEDGER_PROPERTY,
                                            ledger.getId()));
                })
                .whenComplete((v, exception) -> {
                    if (exception != null && ackSent.get()) {
                        // A failed acknowledgment does not prove that the broker dropped the reference to this
                        // ledger. The response can be lost or late, and after a failed write the cursor keeps the
                        // ledger ID and stores it with a later flush. Deleting the ledger could then lose the
                        // compacted data.
                        log.warn()
                                .attr("topic", phaseOneResult.topic)
                                .attr("ledgerId", ledger.getId())
                                .exception(exception)
                                .log("Failed to acknowledge the compacted ledger, keeping it because the broker"
                                        + " may still reference it");
                        promise.completeExceptionally(exception);
                    } else if (exception != null) {
                        deleteLedger(bk, ledger).whenComplete((res2, exception2) -> {
                            if (exception2 != null) {
                                log.error()
                                        .attr("ledger", ledger)
                                        .exceptionMessage(exception2)
                                        .log("Cleanup of ledger failed");
                            }
                            // complete with original exception
                            promise.completeExceptionally(exception);
                        });
                    } else {
                        log.info().attr("ledgerId", ledger.getId()).log("kept ledger");
                        promise.complete(ledger.getId());
                    }
                });

        return promise;
    }

    private <T> void phaseTwoLoop(String topic, Iterator<Message<T>> reader,
                                  LedgerHandle lh, Semaphore outstanding,
                                  CompletableFuture<Void> promise, RawBatchMessageContainerImpl batchMessageContainer) {
        if (promise.isDone()) {
            return;
        }
        CompletableFuture.runAsync(() -> {
                    if (promise.isDone()) {
                        return;
                    }
                    if (reader.hasNext()) {
                        Message<T> message = reader.next();
                        mxBean.addCompactionReadOp(topic, message.size());
                        addToCompactedLedger(lh, message, topic, outstanding, batchMessageContainer)
                                .whenComplete((res, exception2) -> {
                                    if (exception2 != null) {
                                        promise.completeExceptionally(exception2);
                                    }
                                });
                        phaseTwoLoop(topic, reader, lh, outstanding, promise, batchMessageContainer);
                    } else {
                        try {
                            outstanding.acquire(MAX_OUTSTANDING);
                        } catch (InterruptedException e) {
                            promise.completeExceptionally(e);
                            return;
                        }
                        outstanding.release(MAX_OUTSTANDING);
                        promise.complete(null);
                        return;
                    }

                }, scheduler)
                .exceptionally(ex -> {
                    promise.completeExceptionally(ex);
                    return null;
                });
    }

    <T> CompletableFuture<Boolean> addToCompactedLedger(
            LedgerHandle lh, Message<T> m, String topic, Semaphore outstanding,
            RawBatchMessageContainerImpl batchMessageContainer) {
        if (m == null) {
            return flushBatchMessage(lh, topic, outstanding, batchMessageContainer);
        }
        if (batchMessageContainer.haveEnoughSpace((MessageImpl<?>) m)) {
            batchMessageContainer.add((MessageImpl<?>) m, null);
            return CompletableFuture.completedFuture(false);
        }
        CompletableFuture<Boolean> f = flushBatchMessage(lh, topic, outstanding, batchMessageContainer);
        batchMessageContainer.add((MessageImpl<?>) m, null);
        return f;
    }

    private CompletableFuture<Boolean> flushBatchMessage(LedgerHandle lh, String topic,
                                                         Semaphore outstanding,
                                                         RawBatchMessageContainerImpl batchMessageContainer) {
        if (batchMessageContainer.getNumMessagesInBatch() <= 0) {
            return CompletableFuture.completedFuture(false);
        }
        CompletableFuture<Boolean> bkf = new CompletableFuture<>();
        ByteBuf serialized = null;
        boolean acquired = false;
        try {
            serialized = batchMessageContainer.toByteBuf();
            outstanding.acquire();
            acquired = true;
            mxBean.addCompactionWriteOp(topic, serialized.readableBytes());
            long start = System.nanoTime();
            lh.asyncAddEntry(serialized,
                    (rc, ledger, eid, ctx) -> {
                        outstanding.release();
                        try {
                            mxBean.addCompactionLatencyOp(topic, System.nanoTime() - start, TimeUnit.NANOSECONDS);
                        } catch (Throwable t) {
                            // This callback can run synchronously inside asyncAddEntry: an exception escaping
                            // it would reach the caller's catch, which would release the permit and the
                            // buffer a second time - both already belong to the completed write here.
                            log.warn().exception(t).log("Failed to record the compaction write latency");
                        }
                        if (rc != BKException.Code.OK) {
                            bkf.completeExceptionally(BKException.create(rc));
                        } else {
                            bkf.complete(true);
                        }
                    }, null);
            // Ownership transferred to BookKeeper's write; it releases the buffer when done.
            serialized = null;

        } catch (Throwable t) {
            // toByteBuf() already cleared the container: nobody else holds the buffer if the hand-off
            // never happened.
            ReferenceCountUtil.safeRelease(serialized);
            // Release the permit only when it was taken: a lost one stalls the next flush on acquire(),
            // a surplus one raises the outstanding-writes limit.
            if (acquired) {
                outstanding.release();
            }
            log.error().exception(t).log("Failed to add entry");
            // discard(Exception) cannot take an Error: wrap non-Exception Throwables so the batch container is
            // always cleared here and stays reusable after a failed flush.
            batchMessageContainer.discard(t instanceof Exception ? (Exception) t : new PulsarClientException(t));
            bkf.completeExceptionally(t);
            return bkf;
        }
        return bkf;
    }

}
