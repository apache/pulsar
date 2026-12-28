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
package org.apache.pulsar.broker.transaction.pendingack.impl;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.RejectedExecutionException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.AckSetStateUtil;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.broker.transaction.pendingack.PendingAckReplyCallBack;
import org.apache.pulsar.broker.transaction.pendingack.proto.PendingAckMetadata;
import org.apache.pulsar.broker.transaction.pendingack.proto.PendingAckMetadataEntry;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.api.proto.CommandAck.AckType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * MLPendingAckStore reply call back.
 */
public class MLPendingAckReplyCallBack implements PendingAckReplyCallBack {

    private final PendingAckHandleImpl pendingAckHandle;

    public MLPendingAckReplyCallBack(PendingAckHandleImpl pendingAckHandle) {
        this.pendingAckHandle = pendingAckHandle;
    }

    @Override
    public void replayComplete() {
        try {
            pendingAckHandle.getInternalPinnedExecutor().execute(() -> {
                log.info("Topic name : [{}], SubName : [{}] pending ack state reply success!",
                        pendingAckHandle.getTopicName(), pendingAckHandle.getSubName());

                if (pendingAckHandle.changeToReadyState()) {
                    pendingAckHandle.completeHandleFuture();
                    log.info("Topic name : [{}], SubName : [{}] pending ack handle cache request success!",
                            pendingAckHandle.getTopicName(), pendingAckHandle.getSubName());
                } else {
                    log.error("Topic name : [{}], SubName : [{}] pending ack state reply fail! current state: {}",
                            pendingAckHandle.getTopicName(), pendingAckHandle.getSubName(), pendingAckHandle.state);
                    replayFailed(new BrokerServiceException.ServiceUnitNotReadyException("Failed"
                            + " to change PendingAckHandle state to Ready, current state is : "
                            + pendingAckHandle.state));
                }
                pendingAckHandle.handleCacheRequest();
            });
        } catch (RejectedExecutionException e) {
            // The transaction executor was shut down (the broker is closing) after the replay finished but
            // before the hand-off. Report the failure here, otherwise the handle future and the requests
            // queued while the handle was initializing would stay pending.
            log.error("Topic name : [{}], SubName : [{}] pending ack state reply fail, the executor rejected the "
                    + "hand-off", pendingAckHandle.getTopicName(), pendingAckHandle.getSubName(), e);
            replayFailed(e);
        }
    }

    @Override
    public void replayFailed(Throwable t) {
        synchronized (pendingAckHandle) {
            pendingAckHandle.exceptionHandleFuture(t);
        }
    }

    @Override
    public void handleMetadataEntry(PendingAckMetadataEntry pendingAckMetadataEntry) {
        TxnID txnID = new TxnID(pendingAckMetadataEntry.getTxnidMostBits(),
                pendingAckMetadataEntry.getTxnidLeastBits());
        AckType ackType = pendingAckMetadataEntry.getAckType();
        switch (pendingAckMetadataEntry.getPendingAckOp()) {
            case ABORT:
                pendingAckHandle.handleAbort(txnID, ackType);
                break;
            case COMMIT:
                pendingAckHandle.handleCommit(txnID, ackType, Collections.emptyMap());
                break;
            case ACK:
                if (ackType == AckType.Cumulative) {
                    PendingAckMetadata pendingAckMetadata =
                            pendingAckMetadataEntry.getPendingAckMetadatasList().get(0);
                    Position position;
                    if (pendingAckMetadata.getAckSetsCount() == 0) {
                        position = PositionFactory.create(pendingAckMetadata.getLedgerId(),
                                pendingAckMetadata.getEntryId());
                    } else {
                        // Only a part of the batch was acknowledged. A position without the ack set stands for the
                        // whole entry, so the commit would also acknowledge the other messages of the batch.
                        long[] ackSet = new long[pendingAckMetadata.getAckSetsCount()];
                        for (int i = 0; i < ackSet.length; i++) {
                            ackSet[i] = pendingAckMetadata.getAckSetAt(i);
                        }
                        position = AckSetStateUtil.createPositionWithAckSet(pendingAckMetadata.getLedgerId(),
                                pendingAckMetadata.getEntryId(), ackSet);
                    }
                    pendingAckHandle.handleCumulativeAckRecover(txnID, position);
                } else {
                    List<MutablePair<Position, Integer>> positions = new ArrayList<>();
                    pendingAckMetadataEntry.getPendingAckMetadatasList().forEach(pendingAckMetadata -> {
                        if (pendingAckMetadata.getAckSetsCount() == 0) {
                            positions.add(new MutablePair<>(PositionFactory.create(pendingAckMetadata.getLedgerId(),
                                    pendingAckMetadata.getEntryId()), pendingAckMetadata.getBatchSize()));
                        } else {
                            long[] ackSets = null;
                            if (pendingAckMetadata.getAckSetsCount() > 0) {
                                ackSets = new long[pendingAckMetadata.getAckSetsCount()];
                                for (int i = 0; i < pendingAckMetadata.getAckSetsCount(); i++) {
                                    ackSets[i] = pendingAckMetadata.getAckSetAt(i);
                                }
                            } else {
                                ackSets = new long[0];
                            }
                            Position position =
                                    AckSetStateUtil.createPositionWithAckSet(pendingAckMetadata.getLedgerId(),
                                            pendingAckMetadata.getEntryId(), ackSets);
                            positions.add(new MutablePair<>(position, pendingAckMetadata.getBatchSize()));
                        }
                    });
                    pendingAckHandle.handleIndividualAckRecover(txnID, positions);
                }
                break;
            default:
                throw new IllegalStateException("Transaction pending ack replay "
                        + "error with illegal state : " + pendingAckMetadataEntry.getPendingAckOp());

        }
    }

    private static final Logger log = LoggerFactory.getLogger(MLPendingAckReplyCallBack.class);
}