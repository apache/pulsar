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

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import org.testng.annotations.Test;

public class MLPendingAckReplyCallBackTest {

    @Test
    public void testReplayCompleteHandlesRejectedExecutor() {
        PendingAckHandleImpl handle = mock(PendingAckHandleImpl.class);
        ExecutorService executor = mock(ExecutorService.class);
        // The transaction executor was shut down (PulsarService#closeAsync) before the hand-off.
        doThrow(new RejectedExecutionException("executor shut down"))
                .when(executor).execute(any(Runnable.class));
        when(handle.getInternalPinnedExecutor()).thenReturn(executor);
        when(handle.getTopicName()).thenReturn("persistent://public/default/t");
        when(handle.getSubName()).thenReturn("sub");

        MLPendingAckReplyCallBack callBack = new MLPendingAckReplyCallBack(handle);

        // The rejection must be reported as a replay failure, so the handle future does not stay pending.
        callBack.replayComplete();

        verify(handle).exceptionHandleFuture(any(RejectedExecutionException.class));
        verify(handle, never()).completeHandleFuture();
    }
}
