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
package org.apache.pulsar.functions.windowing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import static org.testng.internal.junit.ArrayAsserts.assertArrayEquals;
import com.google.gson.Gson;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.TypedMessageBuilder;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.common.functions.WindowConfig;
import org.apache.pulsar.functions.api.Context;
import org.apache.pulsar.functions.api.Record;
import org.apache.pulsar.functions.api.WindowContext;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Unit tests for {@link WindowFunctionExecutor}.
 */
public class WindowFunctionExecutorTest {

    private static class TestWindowFunctionExecutor extends WindowFunctionExecutor<Long, Long> {

        List<Window<Record<Long>>> windows = new ArrayList<>();
        Long result;

        @Override
        public Long process(Window<Record<Long>> inputWindow, WindowContext context) throws Exception {
            windows.add(inputWindow);
            return result;
        }
    }

    private static class TestFunction implements Function<Collection<Long>, Long> {

        @Override
        public Long apply(Collection<Long> longs) {
            return null;
        }
    }

    private static class TestWrongFunction implements Function<Long, Long> {

        @Override
        public Long apply(Long aLong) {
            return null;
        }
    }

    private static class TestTimestampExtractor implements TimestampExtractor<Long> {
        @Override
        public long extractTimestamp(Long input) {
            return input;
        }
    }

    private static class TestWrongTimestampExtractor implements TimestampExtractor<String> {
        @Override
        public long extractTimestamp(String input) {
            return Long.parseLong(input);
        }
    }


    private TestWindowFunctionExecutor testWindowedPulsarFunction;
    private Context context;
    private WindowConfig windowConfig;

    @BeforeMethod
    public void setUp() {
        testWindowedPulsarFunction = new TestWindowFunctionExecutor();
        context = mock(Context.class);
        doReturn("test-function").when(context).getFunctionName();
        doReturn("test-namespace").when(context).getNamespace();
        doReturn("test-tenant").when(context).getTenant();

        Record<?> record = mock(Record.class);
        doReturn(Optional.of("test-topic")).when(record).getTopicName();
        doReturn(record).when(context).getCurrentRecord();

        windowConfig = new WindowConfig();
        windowConfig.setTimestampExtractorClassName(TestTimestampExtractor.class.getName());
        windowConfig.setWindowLengthDurationMs(20L);
        windowConfig.setSlidingIntervalDurationMs(10L);
        windowConfig.setMaxLagMs(5L);
        // trigger manually to avoid timing issues
        windowConfig.setWatermarkEmitIntervalMs(100000L);
        windowConfig.setActualWindowFunctionClassName(TestFunction.class.getName());
        doReturn(Optional.of(new Gson().fromJson(new Gson().toJson(windowConfig), Map.class))).when(context)
                .getUserConfigValue(WindowConfig.WINDOW_CONFIG_KEY);

        doReturn(Collections.singleton("test-source-topic")).when(context).getInputTopics();
        doReturn("test-sink-topic").when(context).getOutputTopic();
    }

    @AfterMethod(alwaysRun = true)
    public void cleanUp() {
        testWindowedPulsarFunction.shutdown();
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testWindowFunctionWithAtmostOnce() throws Exception {
        windowConfig.setProcessingGuarantees(WindowConfig.ProcessingGuarantees.ATMOST_ONCE);
        doReturn(Optional.of(new Gson().fromJson(new Gson().toJson(windowConfig), Map.class))).when(context)
                .getUserConfigValue(WindowConfig.WINDOW_CONFIG_KEY);
        @SuppressWarnings("rawtypes")
        Record record = mock(Record.class);
        when(context.getCurrentRecord()).thenReturn(record);
        doReturn(Optional.of("test-topic")).when(record).getTopicName();
        doReturn(record).when(context).getCurrentRecord();
        doReturn(100L).when(record).getValue();
        testWindowedPulsarFunction.process(10L, context);
        verify(record, times(1)).ack();
    }

    @SuppressWarnings({"deprecation", "unchecked"})
    @Test
    public void testWindowFunctionWithAtleastOnce() throws Exception {

        WindowConfig config = new WindowConfig();
        config.setProcessingGuarantees(WindowConfig.ProcessingGuarantees.ATLEAST_ONCE);
        @SuppressWarnings("rawtypes")
        WindowFunctionExecutor windowFunctionExecutor = spy(WindowFunctionExecutor.class);
        windowFunctionExecutor.windowConfig = config;
        doNothing().when(windowFunctionExecutor).initialize(any());
        doReturn(new Object()).when(windowFunctionExecutor).process(any(Window.class), any(WindowContext.class));
        doReturn(CompletableFuture.completedFuture(null)).when(context).publish(any(), any(), any());

        List<Event<Record<Long>>> tuples = new ArrayList<>();
        tuples.add(new EventImpl<>(mock(Record.class), 0L, mock(Record.class)));
        WindowLifecycleListener<Event<Record<Long>>> eventWindowLifecycleListener =
                windowFunctionExecutor.newWindowLifecycleListener(context);

        eventWindowLifecycleListener.onExpiry(tuples);
        for (Event<Record<Long>> tuple : tuples) {
            verify(tuple.getRecord(), times(0)).ack();
        }

        eventWindowLifecycleListener.onActivation(tuples, new ArrayList<>(), new ArrayList<>(), 0L);
        for (Event<Record<Long>> tuple : tuples) {
            verify(tuple.get(), times(1)).ack();
        }
    }

    @Test
    public void testIsOverlappingCountWindow() {
        assertTrue(isOverlappingCountWindow(new WindowConfig()
                .setWindowLengthCount(2)
                .setSlidingIntervalCount(1)));
        assertFalse(isOverlappingCountWindow(new WindowConfig()
                .setWindowLengthCount(2)
                .setSlidingIntervalCount(2)));
        assertFalse(isOverlappingCountWindow(new WindowConfig()
                .setWindowLengthCount(2)
                .setSlidingIntervalCount(3)));
        assertFalse(isOverlappingCountWindow(new WindowConfig()
                .setWindowLengthDurationMs(20L)
                .setSlidingIntervalDurationMs(10L)));
        assertTrue(isOverlappingCountWindow(new WindowConfig()
                .setWindowLengthCount(2)
                .setSlidingIntervalDurationMs(10L)));
    }

    private static boolean isOverlappingCountWindow(WindowConfig config) {
        Context context = mock(Context.class);
        doReturn(Optional.of(new Gson().fromJson(new Gson().toJson(config), Map.class)))
                .when(context).getUserConfigValue(WindowConfig.WINDOW_CONFIG_KEY);
        return WindowFunctionExecutor.isOverlappingCountWindow(context);
    }

    @SuppressWarnings({"deprecation", "unchecked"})
    @Test
    public void testMessagesAreFailedWhenPublishingResultFails() throws Exception {
        WindowConfig config = new WindowConfig();
        config.setProcessingGuarantees(WindowConfig.ProcessingGuarantees.ATLEAST_ONCE);
        WindowFunctionExecutor<Long, Long> windowFunctionExecutor = spy(WindowFunctionExecutor.class);
        windowFunctionExecutor.windowConfig = config;
        doReturn(1L).when(windowFunctionExecutor).process(any(Window.class), any(WindowContext.class));
        CompletableFuture<Void> publishFuture = new CompletableFuture<>();
        doReturn(publishFuture).when(context).publish(any(), any(), any());

        List<Event<Record<Long>>> tuples = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
            Record<Long> record = mock(Record.class);
            tuples.add(new EventImpl<>(record, 0L, record));
        }
        windowFunctionExecutor.newWindowLifecycleListener(context)
                .onActivation(tuples, new ArrayList<>(), new ArrayList<>(), 0L);
        for (Event<Record<Long>> tuple : tuples) {
            verify(tuple.get(), never()).ack();
            verify(tuple.get(), never()).fail();
        }

        publishFuture.completeExceptionally(new RuntimeException("publish failed"));
        for (Event<Record<Long>> tuple : tuples) {
            verify(tuple.get(), never()).ack();
            verify(tuple.get(), times(1)).fail();
        }
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testEventTimeMessagesAreNotFailedWhenPublishingResultFails() throws Exception {
        windowConfig.setProcessingGuarantees(WindowConfig.ProcessingGuarantees.ATLEAST_ONCE);
        doReturn(Optional.of(new Gson().fromJson(new Gson().toJson(windowConfig), Map.class))).when(context)
                .getUserConfigValue(WindowConfig.WINDOW_CONFIG_KEY);
        testWindowedPulsarFunction.result = 1L;
        doReturn(CompletableFuture.failedFuture(new RuntimeException("publish failed")))
                .when(context).publish(any(), any(), any());

        List<Record<Long>> records = new ArrayList<>();
        for (long ts : new long[]{603, 605, 636}) {
            records.add(processMessage(ts));
        }
        testWindowedPulsarFunction.waterMarkEventGenerator.run();

        assertThat(testWindowedPulsarFunction.windows).as("windows").isNotEmpty();
        verify(context, times(testWindowedPulsarFunction.windows.size())).publish(any(), any(), any());
        for (Record<Long> record : records) {
            verify(record, never()).ack();
            verify(record, never()).fail();
        }
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testMessageRedeliveredIntoSameWindowIsProcessedOnce() throws Exception {
        WindowConfig config = new WindowConfig();
        config.setProcessingGuarantees(WindowConfig.ProcessingGuarantees.ATLEAST_ONCE);
        config.setWindowLengthCount(4);
        config.setSlidingIntervalCount(2);
        config.setActualWindowFunctionClassName(TestFunction.class.getName());
        doReturn(Optional.of(new Gson().fromJson(new Gson().toJson(config), Map.class))).when(context)
                .getUserConfigValue(WindowConfig.WINDOW_CONFIG_KEY);
        testWindowedPulsarFunction.result = 1L;
        doReturn(CompletableFuture.failedFuture(new RuntimeException("publish failed")),
                CompletableFuture.completedFuture(null)).when(context).publish(any(), any(), any());

        List<Record<Long>> firstDelivery = List.of(processMessage(1), processMessage(2));
        for (Record<Long> record : firstDelivery) {
            verify(record, times(1)).fail();
        }

        // The window still holds the first delivery of both messages.
        List<Record<Long>> redelivery = List.of(processMessage(1), processMessage(2));
        assertWindow(1, List.of(1L, 2L), List.of(), List.of());
        for (int i = 0; i < 2; i++) {
            verify(firstDelivery.get(i), times(1)).ack();
            verify(redelivery.get(i), times(1)).ack();
        }

        // The first delivery leaves the window, but the redelivered copies are still in it.
        processMessage(3);
        processMessage(4);
        assertWindow(2, List.of(1L, 2L, 3L, 4L), List.of(3L, 4L), List.of());

        processMessage(5);
        processMessage(6);
        assertWindow(3, List.of(3L, 4L, 5L, 6L), List.of(5L, 6L), List.of(1L, 2L));
    }

    private void assertWindow(int index, List<Long> messages, List<Long> newMessages, List<Long> expiredMessages) {
        assertThat(testWindowedPulsarFunction.windows).as("windows").hasSize(index + 1);
        Window<Record<Long>> window = testWindowedPulsarFunction.windows.get(index);
        assertThat(window.get()).as("messages").extracting(Record::getValue).isEqualTo(messages);
        assertThat(window.getNew()).as("new messages").extracting(Record::getValue).isEqualTo(newMessages);
        assertThat(window.getExpired()).as("expired messages").extracting(Record::getValue)
                .isEqualTo(expiredMessages);
    }

    /** Delivers a message to the function. The value is also the entry id of the message. */
    @SuppressWarnings("unchecked")
    private Record<Long> processMessage(long value) throws Exception {
        Message<Long> message = mock(Message.class);
        doReturn(new MessageIdImpl(1, value, -1)).when(message).getMessageId();
        Record<Long> record = mock(Record.class);
        doReturn(Optional.of(message)).when(record).getMessage();
        doReturn(Optional.of("test-source-topic")).when(record).getTopicName();
        doReturn(value).when(record).getValue();
        doReturn(record).when(context).getCurrentRecord();
        testWindowedPulsarFunction.process(value, context);
        return record;
    }

    @Test(expectedExceptions = RuntimeException.class)
    public void testExecuteWithWrongWrongTimestampExtractorType() throws Exception {
        WindowConfig windowConfig = new WindowConfig();
        windowConfig.setTimestampExtractorClassName(TestWrongTimestampExtractor.class.getName());
        doReturn(Optional.of(new Gson().fromJson(new Gson().toJson(windowConfig), Map.class)))
                .when(context).getUserConfigValue(WindowConfig.WINDOW_CONFIG_KEY);

        testWindowedPulsarFunction.process(10L, context);
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testExecuteWithWrongJavaWindowFunctionType() throws Exception {
        WindowConfig windowConfig = new WindowConfig();
        windowConfig.setActualWindowFunctionClassName(TestWrongFunction.class.getName());
        doReturn(Optional.of(new Gson().fromJson(new Gson().toJson(windowConfig), Map.class)))
                .when(context).getUserConfigValue(WindowConfig.WINDOW_CONFIG_KEY);

        testWindowedPulsarFunction.process(10L, context);
    }

    @Test
    public void testExecuteWithTs() throws Exception {
        long[] timestamps = {603, 605, 607, 618, 626, 636};
        for (long ts : timestamps) {
            Record<?> record = mock(Record.class);
            doReturn(Optional.of("test-topic")).when(record).getTopicName();
            doReturn(record).when(context).getCurrentRecord();
            doReturn(ts).when(record).getValue();
            testWindowedPulsarFunction.process(ts, context);
        }
        testWindowedPulsarFunction.waterMarkEventGenerator.run();
        assertEquals(3, testWindowedPulsarFunction.windows.size());
        Window<Record<Long>> first = testWindowedPulsarFunction.windows.get(0);
        assertArrayEquals(
                new long[]{603, 605, 607},
                new long[]{first.get().get(0).getValue(), first.get().get(1).getValue(),
                        first.get().get(2).getValue()});

        Window<Record<Long>> second = testWindowedPulsarFunction.windows.get(1);
        assertArrayEquals(
                new long[]{603, 605, 607, 618},
                new long[]{second.get().get(0).getValue(), second.get().get(1).getValue(),
                        second.get().get(2).getValue(), second.get().get(3).getValue()});

        Window<Record<Long>> third = testWindowedPulsarFunction.windows.get(2);
        assertArrayEquals(new long[]{618, 626},
                new long[]{third.get().get(0).getValue(), third.get().get(1).getValue()});
    }

    @Test
    public void testPrepareLateTupleStreamWithoutTs() throws Exception {
        context = mock(Context.class);
        doReturn("test-function").when(context).getFunctionName();
        doReturn("test-namespace").when(context).getNamespace();
        doReturn("test-tenant").when(context).getTenant();
        doReturn(Collections.singleton("test-source-topic")).when(context).getInputTopics();
        doReturn("test-sink-topic").when(context).getOutputTopic();
        WindowConfig windowConfig = new WindowConfig();
        windowConfig.setWindowLengthDurationMs(20L);
        windowConfig.setSlidingIntervalDurationMs(10L);
        windowConfig.setLateDataTopic("$late");
        windowConfig.setMaxLagMs(5L);
        windowConfig.setWatermarkEmitIntervalMs(10L);
        windowConfig.setActualWindowFunctionClassName(TestFunction.class.getName());
        doReturn(Optional.of(new Gson().fromJson(new Gson().toJson(windowConfig), Map.class)))
                .when(context).getUserConfigValue(WindowConfig.WINDOW_CONFIG_KEY);

        try {
            testWindowedPulsarFunction.process(10L, context);
            fail();
        } catch (IllegalArgumentException e) {
            assertEquals(e.getMessage(), "Late data topic can be defined only when specifying a "
                    + "timestamp extractor class");
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testExecuteWithLateTupleStream() throws Exception {

        windowConfig.setLateDataTopic("$late");
        doReturn(Optional.of(new Gson().fromJson(new Gson().toJson(windowConfig), Map.class)))
                .when(context).getUserConfigValue(WindowConfig.WINDOW_CONFIG_KEY);
        @SuppressWarnings("rawtypes")
        TypedMessageBuilder typedMessageBuilder = mock(TypedMessageBuilder.class);
        when(typedMessageBuilder.value(any())).thenReturn(typedMessageBuilder);
        when(typedMessageBuilder.sendAsync()).thenReturn(CompletableFuture.anyOf());
        when(context.newOutputMessage(anyString(), any())).thenReturn(typedMessageBuilder);

        long[] timestamps = {603, 605, 607, 618, 626, 636, 600};
        List<Long> events = new ArrayList<>(timestamps.length);

        for (long ts : timestamps) {
            events.add(ts);
            Record<?> record = mock(Record.class);
            doReturn(Optional.of("test-topic")).when(record).getTopicName();
            doReturn(record).when(context).getCurrentRecord();
            doReturn(ts).when(record).getValue();
            testWindowedPulsarFunction.process(ts, context);

            //Update the watermark to this timestamp
            testWindowedPulsarFunction.waterMarkEventGenerator.run();
        }
        System.out.println(testWindowedPulsarFunction.windows);
        long event = events.get(events.size() - 1);
    }
}
