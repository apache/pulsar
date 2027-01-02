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
package org.apache.pulsar.broker.service.scalable;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import org.apache.pulsar.broker.resources.ScalableTopicResources;
import org.apache.pulsar.broker.service.scalable.SegmentOwnerMetrics.LoadReportResult;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.scalable.SegmentLoadStats;
import org.apache.pulsar.metadata.api.CacheGetResult;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.metadata.impl.LocalMemoryMetadataStore;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class SegmentLoadReporterTest {

    private static final double THRESHOLD = 0.25;
    private static final TopicName TOPIC = TopicName.get("topic://tenant/ns/my-topic");

    private MetadataStoreExtended store;
    private ScalableTopicResources resources;
    private SegmentLoadReporter reporter;

    @BeforeMethod
    public void setUp() throws Exception {
        store = new LocalMemoryMetadataStore("memory:local", MetadataStoreConfig.builder().build());
        resources = new ScalableTopicResources(store, 30);
        reporter = new SegmentLoadReporter(resources, THRESHOLD);
        // The reporter writes nothing for a topic with no record.
        resources.createScalableTopicAsync(TOPIC, ScalableTopicController.createInitialMetadata(1, 4, Map.of()))
                .get();
    }

    @AfterMethod(alwaysRun = true)
    public void tearDown() throws Exception {
        if (store != null) {
            store.close();
        }
    }

    private static SegmentLoadStats stats(double msgIn) {
        return new SegmentLoadStats(msgIn, 0, 0, 0);
    }

    @Test
    public void testReportOutcomeMetrics() throws Exception {
        SegmentOwnerMetrics metrics = mock(SegmentOwnerMetrics.class);
        var measured = new SegmentLoadReporter(resources, () -> THRESHOLD, metrics);
        assertThat(measured.reportIfChanged(TOPIC, 0, stats(1000)).get()).isTrue();
        assertThat(measured.reportIfChanged(TOPIC, 0, stats(1100)).get()).isFalse();
        measured.forget(TOPIC, 0);
        // An unchanged first sample on a new owner must also be counted as unchanged.
        assertThat(measured.reportIfChanged(TOPIC, 0, stats(1100)).get()).isFalse();
        assertThat(measured.reportIfChanged(TOPIC, 0, stats(2000)).get()).isTrue();
        verify(metrics, times(2)).recordLoadReport(LoadReportResult.WRITTEN);
        verify(metrics, times(2)).recordLoadReport(LoadReportResult.UNCHANGED);
        verifyNoMoreInteractions(metrics);
    }

    @Test
    public void testFailedReadAndWriteCountOnceAndAllowRetry() throws Exception {
        SegmentOwnerMetrics metrics = mock(SegmentOwnerMetrics.class);
        ScalableTopicResources failing = spy(resources);
        var measured = new SegmentLoadReporter(failing, () -> THRESHOLD, metrics);
        doReturn(CompletableFuture.failedFuture(new IllegalStateException("read failed")),
                CompletableFuture.completedFuture(Optional.empty()))
                .when(failing).getSegmentLoadAsync(TOPIC, 0);
        assertThatThrownBy(() -> measured.reportIfChanged(TOPIC, 0, stats(1000)).join())
                .hasRootCauseMessage("read failed");
        doReturn(CompletableFuture.failedFuture(new IllegalStateException("write failed")),
                CompletableFuture.completedFuture(null))
                .when(failing).reportSegmentLoadAsync(any(), anyLong(), any());
        assertThatThrownBy(() -> measured.reportIfChanged(TOPIC, 0, stats(1000)).join())
                .hasRootCauseMessage("write failed");
        assertThat(measured.reportIfChanged(TOPIC, 0, stats(1000)).get()).isTrue();
        assertThat(measured.reportIfChanged(TOPIC, 0, stats(1000)).get()).isFalse();
        verify(metrics, times(2)).recordLoadReport(LoadReportResult.FAILED);
        verify(metrics).recordLoadReport(LoadReportResult.WRITTEN);
        verify(metrics).recordLoadReport(LoadReportResult.UNCHANGED);
        verifyNoMoreInteractions(metrics);
    }

    @Test
    public void testSynchronousSamplingFailureIsReturnedAndCounted() {
        SegmentOwnerMetrics metrics = mock(SegmentOwnerMetrics.class);
        var measured = new SegmentLoadReporter(resources, () -> {
            throw new IllegalStateException("threshold failed");
        }, metrics);
        CompletableFuture<Boolean> report = measured.reportIfChanged(TOPIC, 0, stats(1));
        assertThatThrownBy(report::join).hasRootCauseMessage("threshold failed");
        verify(metrics).recordLoadReport(LoadReportResult.FAILED);
        verifyNoMoreInteractions(metrics);
    }

    // --- isMaterialChange (pure) ---

    @Test
    public void testMaterialChangeRelativeThreshold() {
        // +30% on msgRateIn exceeds the 25% threshold.
        assertTrue(SegmentLoadReporter.isMaterialChange(stats(1000), stats(1300), THRESHOLD));
        // +10% does not.
        assertFalse(SegmentLoadReporter.isMaterialChange(stats(1000), stats(1100), THRESHOLD));
        // -30% (drop) is symmetric and material.
        assertTrue(SegmentLoadReporter.isMaterialChange(stats(1000), stats(700), THRESHOLD));
    }

    @Test
    public void testMaterialChangeCrossingZero() {
        assertTrue(SegmentLoadReporter.isMaterialChange(stats(0), stats(1), THRESHOLD));
        assertTrue(SegmentLoadReporter.isMaterialChange(stats(1), stats(0), THRESHOLD));
        assertFalse(SegmentLoadReporter.isMaterialChange(stats(0), stats(0), THRESHOLD));
    }

    @Test
    public void testMaterialChangeAnyMetric() {
        SegmentLoadStats last = new SegmentLoadStats(1000, 1000, 1000, 1000);
        // Only byteRateOut moves materially; still counts.
        SegmentLoadStats current = new SegmentLoadStats(1000, 1000, 1000, 2000);
        assertTrue(SegmentLoadReporter.isMaterialChange(last, current, THRESHOLD));
    }

    // --- reportIfChanged (against an in-memory store) ---

    @Test
    public void testFirstReportAlwaysWrites() throws Exception {
        assertTrue(reporter.reportIfChanged(TOPIC, 0, stats(500)).get());
        Optional<CacheGetResult<SegmentLoadStats>> got =
                resources.getSegmentLoadAsync(TOPIC, 0).get();
        assertTrue(got.isPresent());
        assertEquals(got.get().getValue().msgRateIn(), 500.0);
    }

    @Test
    public void testImmaterialSecondReportSkipped() throws Exception {
        assertTrue(reporter.reportIfChanged(TOPIC, 0, stats(1000)).get());
        long firstModified = resources.getSegmentLoadAsync(TOPIC, 0).get()
                .get().getStat().getModificationTimestamp();

        // +10% is immaterial → no write → stored value and timestamp unchanged.
        assertFalse(reporter.reportIfChanged(TOPIC, 0, stats(1100)).get());
        CacheGetResult<SegmentLoadStats> after = resources.getSegmentLoadAsync(TOPIC, 0).get().get();
        assertEquals(after.getValue().msgRateIn(), 1000.0);
        assertEquals(after.getStat().getModificationTimestamp(), firstModified);
    }

    @Test
    public void testMaterialSecondReportWrites() throws Exception {
        assertTrue(reporter.reportIfChanged(TOPIC, 0, stats(1000)).get());
        // +50% is material → write.
        assertTrue(reporter.reportIfChanged(TOPIC, 0, stats(1500)).get());
        assertEquals(resources.getSegmentLoadAsync(TOPIC, 0).get().get().getValue().msgRateIn(),
                1500.0);
    }

    @Test
    public void testForgetReSeedsBaselineFromStore() throws Exception {
        assertTrue(reporter.reportIfChanged(TOPIC, 0, stats(1000)).get());
        // Without forget, an immaterial sample is skipped.
        assertFalse(reporter.reportIfChanged(TOPIC, 0, stats(1050)).get());
        // After forget (unload + re-acquire), the baseline re-seeds from the stored record:
        // an immaterial sample is still skipped (so the merge window isn't reset)...
        reporter.forget(TOPIC, 0);
        assertFalse(reporter.reportIfChanged(TOPIC, 0, stats(1050)).get());
        // ...while a material one writes.
        assertTrue(reporter.reportIfChanged(TOPIC, 0, stats(2000)).get());
    }

    @Test
    public void testForgetDuringLoadWrite() throws Exception {
        ScalableTopicResources delayed = spy(resources);
        CompletableFuture<Void> write = new CompletableFuture<>();
        doReturn(write).doCallRealMethod().when(delayed).reportSegmentLoadAsync(TOPIC, 0, stats(1000));
        var owner = new SegmentLoadReporter(delayed, THRESHOLD);

        var report = owner.reportIfChanged(TOPIC, 0, stats(1000));
        verify(delayed, timeout(5000)).reportSegmentLoadAsync(TOPIC, 0, stats(1000));
        owner.forget(TOPIC, 0);
        write.complete(null);
        assertThat(report.get()).isTrue();

        // Another owner reports an idle segment before it comes back to this broker.
        resources.reportSegmentLoadAsync(TOPIC, 0, stats(0)).get();
        assertThat(owner.reportIfChanged(TOPIC, 0, stats(1000)).get()).isTrue();
        assertThat(resources.getSegmentLoadAsync(TOPIC, 0).get().orElseThrow().getValue()).isEqualTo(stats(1000));
    }

    @Test
    public void testForgetDuringBaselineRead() throws Exception {
        resources.reportSegmentLoadAsync(TOPIC, 0, stats(1000)).get();
        var previous = resources.getSegmentLoadAsync(TOPIC, 0).get();
        ScalableTopicResources delayed = spy(resources);
        var read = new CompletableFuture<Optional<CacheGetResult<SegmentLoadStats>>>();
        doReturn(read).doCallRealMethod().when(delayed).getSegmentLoadAsync(TOPIC, 0);
        var owner = new SegmentLoadReporter(delayed, THRESHOLD);

        var report = owner.reportIfChanged(TOPIC, 0, stats(1000));
        owner.forget(TOPIC, 0);
        read.complete(previous);
        assertThat(report.get()).isFalse();

        resources.reportSegmentLoadAsync(TOPIC, 0, stats(0)).get();
        assertThat(owner.reportIfChanged(TOPIC, 0, stats(1000)).get()).isTrue();
        assertThat(resources.getSegmentLoadAsync(TOPIC, 0).get().orElseThrow().getValue()).isEqualTo(stats(1000));
    }

    @Test
    public void testSweepOfUnloadedTopicCannotReportForNewOwner() throws Exception {
        ScalableTopicResources observed = spy(resources);
        var owner = new SegmentLoadReporter(observed, THRESHOLD);

        // The sweep collected stats from an old topic instance before the unload.
        assertThat(owner.reportIfChanged(TOPIC, 0, stats(1000), () -> false).get()).isFalse();
        verify(observed, never()).getSegmentLoadAsync(TOPIC, 0);

        // The same stale sample must also be ignored if the replacement has already reported.
        assertThat(owner.reportIfChanged(TOPIC, 0, stats(0)).get()).isTrue();
        assertThat(owner.reportIfChanged(TOPIC, 0, stats(1000), () -> false).get()).isFalse();
        assertThat(resources.getSegmentLoadAsync(TOPIC, 0).get().orElseThrow().getValue()).isEqualTo(stats(0));
    }

    @Test
    public void testNewOwnerSeedsBaselineFromStore() throws Exception {
        // Old owner writes a record.
        assertTrue(reporter.reportIfChanged(TOPIC, 0, stats(1000)).get());
        long modified = resources.getSegmentLoadAsync(TOPIC, 0).get()
                .get().getStat().getModificationTimestamp();

        // Ownership moves: a fresh reporter (empty lastWritten cache) samples a rate within
        // the materiality band of the STORED value. It must seed its baseline from the store
        // and skip the write — otherwise every rebalance would reset the record's
        // modification time and starve the controller's merge window.
        SegmentLoadReporter newOwner = new SegmentLoadReporter(resources, THRESHOLD);
        assertFalse(newOwner.reportIfChanged(TOPIC, 0, stats(1100)).get());
        assertEquals(resources.getSegmentLoadAsync(TOPIC, 0).get()
                .get().getStat().getModificationTimestamp(), modified);

        // A materially different sample still writes.
        assertTrue(newOwner.reportIfChanged(TOPIC, 0, stats(2000)).get());
    }

    @Test
    public void testIdenticalValueDoesNotBumpModificationTime() throws Exception {
        assertTrue(reporter.reportIfChanged(TOPIC, 0, stats(1000)).get());
        long modified = resources.getSegmentLoadAsync(TOPIC, 0).get()
                .get().getStat().getModificationTimestamp();

        // Bit-identical re-report through the resources layer is a no-op write.
        resources.reportSegmentLoadAsync(TOPIC, 0, stats(1000)).get();
        assertEquals(resources.getSegmentLoadAsync(TOPIC, 0).get()
                .get().getStat().getModificationTimestamp(), modified);
    }

    @Test
    public void testDeleteSegmentLoadToleratesMissing() throws Exception {
        // No record yet — delete must not fail.
        resources.deleteSegmentLoadAsync(TOPIC, 7).get();
        reporter.reportIfChanged(TOPIC, 7, stats(100)).get();
        resources.deleteSegmentLoadAsync(TOPIC, 7).get();
        assertFalse(resources.getSegmentLoadAsync(TOPIC, 7).get().isPresent());
    }

    // --- deleted topic ---

    @Test
    public void testNoReportAfterTopicRecordDeleted() throws Exception {
        assertTrue(reporter.reportIfChanged(TOPIC, 0, stats(1000)).get());
        // The topic delete deletes the record before the segment topics, which stay loaded until then.
        resources.deleteScalableTopicAsync(TOPIC).get();

        // Neither the broker that reported before nor one whose segment topic just loaded writes.
        boolean written = reporter.reportIfChanged(TOPIC, 0, stats(2000)).get();
        boolean writtenByNewOwner =
                new SegmentLoadReporter(resources, THRESHOLD).reportIfChanged(TOPIC, 1, stats(0)).get();

        // A write would have brought the topic back, with no record.
        assertThat(resources.listScalableTopicsAsync(TOPIC.getNamespaceObject()).get()).isEmpty();
        assertFalse(written);
        assertFalse(writtenByNewOwner);
    }

    @Test
    public void testNoReportForTopicMarkedDeleted() throws Exception {
        assertTrue(reporter.reportIfChanged(TOPIC, 0, stats(1000)).get());
        // The topic delete marks the topic deleted before it deletes the record.
        resources.markScalableTopicDeletedAsync(TOPIC).get();

        boolean written = reporter.reportIfChanged(TOPIC, 0, stats(2000)).get();
        boolean writtenByNewOwner =
                new SegmentLoadReporter(resources, THRESHOLD).reportIfChanged(TOPIC, 1, stats(0)).get();

        assertThat(resources.getSegmentLoadAsync(TOPIC, 0).get()).hasValueSatisfying(
                stored -> assertThat(stored.getValue()).isEqualTo(stats(1000)));
        assertThat(resources.getSegmentLoadAsync(TOPIC, 1).get()).isEmpty();
        assertFalse(written);
        assertFalse(writtenByNewOwner);
    }
}
