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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import io.netty.channel.EventLoopGroup;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntriesCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.service.AbstractReplicator.State;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.persistent.PersistentReplicator.InFlightTask;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.api.ProducerBuilder;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker-replication")
public class PersistentReplicatorReadProcessingTest {

    @Test
    public void testDynamicDispatcherMaxReadSizeBytesUpdateReachesRunningReplicator() throws Exception {
        ServiceConfiguration configuration = new ServiceConfiguration();
        TestReplicatorFixture fixture = newTestReplicatorFixture(configuration);
        TestPersistentReplicator replicator = fixture.replicator;

        List<ReadRequest> requests = new ArrayList<>();
        List<Long> byteLimits = Collections.synchronizedList(new ArrayList<>());
        doAnswer(invocation -> {
            byteLimits.add(invocation.getArgument(1));
            synchronized (requests) {
                requests.add(new ReadRequest(invocation.getArgument(2), invocation.getArgument(3)));
            }
            return null;
        }).when(fixture.cursor).asyncReadEntriesOrWait(anyInt(), anyLong(), any(), any(), any());

        // The replicator is created with the fixture's 1 MB limit and issues its first read.
        replicator.readMoreEntries();
        assertThat(byteLimits).containsExactly(1024L * 1024L);

        // Simulate `pulsar-admin brokers update-dynamic-config --config dispatcherMaxReadSizeBytes`
        // while the replicator is already running. The broker applies the dynamic update in place on
        // the same ServiceConfiguration (BrokerService#configValueChanged).
        configuration.setDispatcherMaxReadSizeBytes(2 * 1024 * 1024);

        // Settle the first read; the replicator then issues the next one.
        ReadRequest firstRead;
        synchronized (requests) {
            assertThat(requests).hasSize(1);
            firstRead = requests.get(0);
        }
        firstRead.callback.readEntriesComplete(Collections.emptyList(), firstRead.context);
        fixture.runQueuedWork();

        // The next read must use the updated byte limit, like the persistent dispatchers do.
        assertThat(byteLimits).containsExactly(1024L * 1024L, 2L * 1024L * 1024L);
    }

    @Test
    public void testNonPositiveDynamicDispatcherMaxReadSizeBytesDoesNotStallRunningReplicator() throws Exception {
        ServiceConfiguration configuration = new ServiceConfiguration();
        TestReplicatorFixture fixture = newTestReplicatorFixture(configuration);
        TestPersistentReplicator replicator = fixture.replicator;

        List<ReadRequest> requests = new ArrayList<>();
        List<Long> byteLimits = Collections.synchronizedList(new ArrayList<>());
        doAnswer(invocation -> {
            byteLimits.add(invocation.getArgument(1));
            synchronized (requests) {
                requests.add(new ReadRequest(invocation.getArgument(2), invocation.getArgument(3)));
            }
            return null;
        }).when(fixture.cursor).asyncReadEntriesOrWait(anyInt(), anyLong(), any(), any(), any());

        replicator.readMoreEntries();
        assertThat(byteLimits).containsExactly(1024L * 1024L);

        // The dynamic config accepts a non-positive value; the running replicator must keep reading.
        configuration.setDispatcherMaxReadSizeBytes(0);

        ReadRequest firstRead;
        synchronized (requests) {
            assertThat(requests).hasSize(1);
            firstRead = requests.get(0);
        }
        firstRead.callback.readEntriesComplete(Collections.emptyList(), firstRead.context);
        fixture.runQueuedWork();

        assertThat(byteLimits).containsExactly(1024L * 1024L, 1L);
    }

    @DataProvider
    public Object[][] replicationQueueSizes() {
        return new Object[][] {{1}, {1000}};
    }

    @Test(dataProvider = "replicationQueueSizes")
    public void testFinalAckResumesReadsAfterBackpressure(int queueSize) throws Exception {
        ServiceConfiguration configuration = new ServiceConfiguration();
        configuration.setReplicationProducerQueueSize(queueSize);
        TestReplicatorFixture fixture = newTestReplicatorFixture(configuration);
        TestPersistentReplicator replicator = fixture.replicator;

        List<ReadRequest> requests = new ArrayList<>();
        doAnswer(invocation -> {
            requests.add(new ReadRequest(invocation.getArgument(2), invocation.getArgument(3)));
            return null;
        }).when(fixture.cursor).asyncReadEntriesOrWait(anyInt(), anyLong(), any(), any(), any());

        replicator.readMoreEntries();
        assertThat(requests).hasSize(1);
        ReadRequest read = requests.get(0);

        // The producer stops being writable, so the replicator pauses after sending the entry.
        replicator.writable = false;
        Entry entry = mock(Entry.class);
        read.callback.readEntriesComplete(List.of(entry), read.context);
        assertThat(replicator.getPermitsIfNoPendingRead()).isEqualTo(queueSize - 1);
        assertThat(requests).hasSize(1);

        // Deliver the ACK only after the batch has paused without requesting another read.
        replicator.writable = true;
        PersistentReplicator.ProducerSendCallback.create(replicator, entry, null, (InFlightTask) read.context)
                .sendComplete(null, null);
        assertThat(requests).hasSize(2);
    }

    @DataProvider
    public Object[][] stoppedProducerStates() {
        return new Object[][] {{State.Disconnected}, {State.Disconnecting}};
    }

    @Test(dataProvider = "stoppedProducerStates")
    public void testReadFailureWhileProducerStoppedRestartsProducerAndRetriesRead(State state) throws Exception {
        TestReplicatorFixture fixture = newTestReplicatorFixture(new ServiceConfiguration());
        TestPersistentReplicator replicator = fixture.replicator;
        List<ReadRequest> requests = new ArrayList<>();
        doAnswer(invocation -> {
            synchronized (requests) {
                requests.add(new ReadRequest(invocation.getArgument(2), invocation.getArgument(3)));
            }
            return null;
        }).when(fixture.cursor).asyncReadEntriesOrWait(anyInt(), anyLong(), any(), any(), any());

        replicator.readMoreEntries();
        ReadRequest failedRead;
        synchronized (requests) {
            assertThat(requests).hasSize(1);
            failedRead = requests.get(0);
        }
        replicator.markState(state);
        replicator.producerStartAction = () -> {
            replicator.markState(State.Started);
            replicator.readMoreEntries();
        };

        failedRead.callback.readEntriesFailed(new ManagedLedgerException("read failed"), failedRead.context);

        assertThat(replicator.getProducerStartCount()).isEqualTo(1);
        assertThat(replicator.getState()).isEqualTo(State.Started);
        verify(fixture.executor, never()).schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
        synchronized (requests) {
            assertThat(requests).hasSize(2);
        }
    }

    @DataProvider
    public Object[][] nonRestartingStates() {
        return new Object[][] {{State.Starting}, {State.Terminating}, {State.Terminated}};
    }

    @Test(dataProvider = "nonRestartingStates")
    public void testReadFailureWhileNotStartedDoesNotRestartProducer(State state) throws Exception {
        TestReplicatorFixture fixture = newTestReplicatorFixture(new ServiceConfiguration());
        TestPersistentReplicator replicator = fixture.replicator;
        List<ReadRequest> requests = new ArrayList<>();
        doAnswer(invocation -> {
            synchronized (requests) {
                requests.add(new ReadRequest(invocation.getArgument(2), invocation.getArgument(3)));
            }
            return null;
        }).when(fixture.cursor).asyncReadEntriesOrWait(anyInt(), anyLong(), any(), any(), any());

        replicator.readMoreEntries();
        ReadRequest failedRead;
        synchronized (requests) {
            assertThat(requests).hasSize(1);
            failedRead = requests.get(0);
        }
        replicator.markState(state);

        failedRead.callback.readEntriesFailed(new ManagedLedgerException("read failed"), failedRead.context);

        assertThat(replicator.getProducerStartCount()).isZero();
        verify(fixture.executor, never()).schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
        synchronized (requests) {
            assertThat(requests).hasSize(1);
        }
        if (state == State.Starting) {
            // The in-progress producer start resumes reads once it completes.
            replicator.markState(State.Started);
            replicator.readMoreEntries();
            synchronized (requests) {
                assertThat(requests).hasSize(2);
            }
        }
    }

    @Test
    public void testCursorClosedReadFailureWhileDisconnectedTerminatesWithoutRestart() throws Exception {
        TestReplicatorFixture fixture = newTestReplicatorFixture(new ServiceConfiguration());
        TestPersistentReplicator replicator = fixture.replicator;
        List<ReadRequest> requests = new ArrayList<>();
        doAnswer(invocation -> {
            synchronized (requests) {
                requests.add(new ReadRequest(invocation.getArgument(2), invocation.getArgument(3)));
            }
            return null;
        }).when(fixture.cursor).asyncReadEntriesOrWait(anyInt(), anyLong(), any(), any(), any());

        replicator.readMoreEntries();
        ReadRequest failedRead;
        synchronized (requests) {
            assertThat(requests).hasSize(1);
            failedRead = requests.get(0);
        }
        replicator.markState(State.Disconnected);

        failedRead.callback.readEntriesFailed(new ManagedLedgerException.CursorAlreadyClosedException("cursor closed"),
                failedRead.context);

        assertThat(replicator.getProducerStartCount()).isZero();
        assertThat(replicator.getState()).isEqualTo(State.Terminated);
        verify(fixture.executor, never()).schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
        verify(fixture.cursor).setInactive();
        synchronized (requests) {
            assertThat(requests).hasSize(1);
        }
    }

    @SuppressWarnings("unchecked")
    private static TestReplicatorFixture newTestReplicatorFixture(ServiceConfiguration configuration) throws Exception {
        configuration.setClusterName("local");
        configuration.setDispatcherMaxReadBatchSize(1000);
        configuration.setDispatcherMaxReadSizeBytes(1024 * 1024);

        PulsarService pulsar = mock(PulsarService.class);
        when(pulsar.getConfiguration()).thenReturn(configuration);
        when(pulsar.getConfig()).thenReturn(configuration);
        when(pulsar.getClient()).thenReturn(mock(PulsarClientImpl.class));
        when(pulsar.getAdminClient()).thenReturn(mock(PulsarAdmin.class));

        BrokerService brokerService = mock(BrokerService.class);
        EventLoopGroup executor = mock(EventLoopGroup.class);
        Queue<Runnable> queuedWork = new ConcurrentLinkedQueue<>();
        doAnswer(invocation -> {
            queuedWork.add(invocation.getArgument(0));
            return null;
        }).when(executor).execute(any(Runnable.class));
        when(brokerService.pulsar()).thenReturn(pulsar);
        when(brokerService.getPulsar()).thenReturn(pulsar);
        when(brokerService.executor()).thenReturn(executor);

        ProducerBuilder<byte[]> producerBuilder = mock(ProducerBuilder.class);
        when(producerBuilder.topic(any())).thenReturn(producerBuilder);
        when(producerBuilder.messageRoutingMode(any())).thenReturn(producerBuilder);
        when(producerBuilder.enableBatching(anyBoolean())).thenReturn(producerBuilder);
        when(producerBuilder.sendTimeout(anyInt(), any(TimeUnit.class))).thenReturn(producerBuilder);
        when(producerBuilder.maxPendingMessages(anyInt())).thenReturn(producerBuilder);
        when(producerBuilder.producerName(any())).thenReturn(producerBuilder);

        PulsarClientImpl replicationClient = mock(PulsarClientImpl.class);
        when(replicationClient.newProducer(any(Schema.class))).thenReturn(producerBuilder);

        PersistentTopic topic = mock(PersistentTopic.class);
        when(topic.getName()).thenReturn("persistent://prop/ns/replicator-read-processing");
        when(topic.getReplicatorPrefix()).thenReturn("pulsar.repl");
        when(topic.getBrokerService()).thenReturn(brokerService);
        when(topic.getMaxReadPosition()).thenReturn(PositionFactory.create(1, 10000));

        ManagedCursor cursor = mock(ManagedCursor.class);
        when(cursor.getName()).thenReturn("pulsar.repl.remote");
        when(cursor.getReadPosition()).thenReturn(PositionFactory.create(1, 1));

        TestPersistentReplicator replicator = new TestPersistentReplicator(topic, cursor, brokerService,
                replicationClient, mock(PulsarAdmin.class));
        return new TestReplicatorFixture(replicator, cursor, queuedWork, executor);
    }

    private record ReadRequest(ReadEntriesCallback callback, Object context) {
    }

    private static final class TestReplicatorFixture {
        private final TestPersistentReplicator replicator;
        private final ManagedCursor cursor;
        private final Queue<Runnable> queuedWork;
        private final EventLoopGroup executor;

        private TestReplicatorFixture(TestPersistentReplicator replicator, ManagedCursor cursor,
                                      Queue<Runnable> queuedWork, EventLoopGroup executor) {
            this.replicator = replicator;
            this.cursor = cursor;
            this.queuedWork = queuedWork;
            this.executor = executor;
        }

        private void runQueuedWork() {
            int executed = 0;
            Runnable runnable;
            while ((runnable = queuedWork.poll()) != null) {
                if (++executed > 10000) {
                    throw new AssertionError("Read processing kept scheduling work without becoming idle");
                }
                runnable.run();
            }
        }
    }

    private static final class TestPersistentReplicator extends PersistentReplicator {
        private volatile boolean writable = true;

        private int producerStartCount;
        private Runnable producerStartAction;

        private TestPersistentReplicator(PersistentTopic topic, ManagedCursor cursor, BrokerService brokerService,
                                         PulsarClientImpl replicationClient, PulsarAdmin replicationAdmin)
                throws PulsarServerException {
            super("local", topic, cursor, "remote", topic.getName(), brokerService, replicationClient,
                    replicationAdmin);
            // Ignore the producer start issued by the PersistentReplicator constructor.
            producerStartCount = 0;
            state = State.Started;
        }

        @Override
        protected void startProducer() {
            producerStartCount++;
            if (producerStartAction != null) {
                producerStartAction.run();
            }
        }

        private int getProducerStartCount() {
            return producerStartCount;
        }

        private void markState(State state) {
            this.state = state;
        }

        @Override
        protected String getProducerName() {
            return "test-replicator";
        }

        @Override
        protected boolean isWritable() {
            return writable;
        }

        @Override
        protected boolean replicateEntries(List<Entry> entries, InFlightTask inFlightTask) {
            return !entries.isEmpty();
        }
    }
}
