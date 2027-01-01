/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.connector.base.source.reader;

import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceSplit;
import org.apache.flink.api.connector.source.mocks.MockSourceSplit;
import org.apache.flink.api.connector.source.mocks.MockSourceSplitSerializer;
import org.apache.flink.api.connector.source.util.ratelimit.DynamicRateLimiter;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.api.connector.source.util.ratelimit.SupportsDynamicRateLimit;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.source.reader.fetcher.SingleThreadFetcherManager;
import org.apache.flink.connector.base.source.reader.mocks.MockSourceReader;
import org.apache.flink.connector.base.source.reader.mocks.MockSplitReader;
import org.apache.flink.connector.base.source.reader.mocks.PassThroughRecordEmitter;
import org.apache.flink.connector.base.source.reader.mocks.TestingRecordsWithSplitIds;
import org.apache.flink.connector.base.source.reader.mocks.TestingSourceSplit;
import org.apache.flink.connector.base.source.reader.mocks.TestingSplitReader;
import org.apache.flink.connector.base.source.reader.splitreader.SplitReader;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsChange;
import org.apache.flink.connector.testutils.source.reader.SourceReaderTestBase;
import org.apache.flink.connector.testutils.source.reader.TestingReaderContext;
import org.apache.flink.connector.testutils.source.reader.TestingReaderOutput;
import org.apache.flink.core.io.InputStatus;
import org.apache.flink.core.testutils.CommonTestUtils;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.testutils.MetricListener;
import org.apache.flink.runtime.event.WatermarkEvent;
import org.apache.flink.runtime.metrics.MetricNames;
import org.apache.flink.runtime.metrics.groups.InternalSourceReaderMetricGroup;
import org.apache.flink.runtime.source.event.AddSplitEvent;
import org.apache.flink.streaming.api.operators.SourceOperator;
import org.apache.flink.streaming.runtime.io.PushingAsyncDataInput;
import org.apache.flink.streaming.runtime.streamrecord.LatencyMarker;
import org.apache.flink.streaming.runtime.streamrecord.RecordAttributes;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.runtime.watermarkstatus.WatermarkStatus;
import org.apache.flink.util.concurrent.ExecutorThreadFactory;

import org.apache.flink.shaded.guava33.com.google.common.util.concurrent.RateLimiter;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.flink.streaming.api.operators.source.TestingSourceOperator.createTestOperator;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** A unit test class for {@link SourceReaderBase}. */
class SourceReaderBaseTest extends SourceReaderTestBase<MockSourceSplit> {

    private static final Logger LOG = LoggerFactory.getLogger(SourceReaderBaseTest.class);

    @Test
    void testExceptionInSplitReader() {
        assertThatThrownBy(
                        () -> {
                            final String errMsg = "Testing Exception";

                            // We have to handle split changes first, otherwise fetch will not be
                            // called.
                            try (MockSourceReader reader =
                                    new MockSourceReader(
                                            () ->
                                                    new SplitReader<int[], MockSourceSplit>() {
                                                        @Override
                                                        public RecordsWithSplitIds<int[]> fetch() {
                                                            throw new RuntimeException(errMsg);
                                                        }

                                                        @Override
                                                        public void handleSplitsChanges(
                                                                SplitsChange<MockSourceSplit>
                                                                        splitsChanges) {}

                                                        @Override
                                                        public void wakeUp() {}

                                                        @Override
                                                        public void close() {}
                                                    },
                                            getConfig(),
                                            new TestingReaderContext())) {
                                ValidatingSourceOutput output = new ValidatingSourceOutput();
                                reader.addSplits(
                                        Collections.singletonList(
                                                getSplit(
                                                        0,
                                                        NUM_RECORDS_PER_SPLIT,
                                                        Boundedness.CONTINUOUS_UNBOUNDED)));
                                reader.notifyNoMoreSplits();
                                // This is not a real infinite loop, it is supposed to throw
                                // exception after
                                // two polls.
                                while (true) {
                                    InputStatus inputStatus = reader.pollNext(output);
                                    assertThat(inputStatus).isNotEqualTo(InputStatus.END_OF_INPUT);
                                    // Add a sleep to avoid tight loop.
                                    Thread.sleep(1);
                                }
                            }
                        })
                .isInstanceOf(RuntimeException.class)
                .hasMessage("One or more fetchers have encountered exception");
    }

    @ParameterizedTest(name = "Empty batch queued before the failure: {0}")
    @ValueSource(booleans = {false, true})
    void testExceptionInSplitReaderBetweenErrorCheckAndPoll(boolean emptyBatchQueued)
            throws Exception {
        final CompletableFuture<Void> failFetch = new CompletableFuture<>();
        final AtomicInteger fetchCalls = new AtomicInteger();
        final AfterErrorCheckSplitFetcherManager<int[], MockSourceSplit> fetcherManager =
                new AfterErrorCheckSplitFetcherManager<>(
                        () ->
                                new SplitReader<int[], MockSourceSplit>() {
                                    @Override
                                    public RecordsWithSplitIds<int[]> fetch() {
                                        if (emptyBatchQueued && fetchCalls.getAndIncrement() == 0) {
                                            return new RecordsBySplits<>(
                                                    Collections.emptyMap(), Collections.emptySet());
                                        }
                                        failFetch.join();
                                        throw new RuntimeException("Testing Exception");
                                    }

                                    @Override
                                    public void handleSplitsChanges(
                                            SplitsChange<MockSourceSplit> splitsChanges) {}

                                    @Override
                                    public void wakeUp() {}

                                    @Override
                                    public void close() {}
                                },
                        getConfig());

        try (MockSourceReader reader =
                new MockSourceReader(fetcherManager, getConfig(), new TestingReaderContext())) {
            ValidatingSourceOutput output = new ValidatingSourceOutput();
            reader.addSplits(
                    Collections.singletonList(
                            getSplit(0, NUM_RECORDS_PER_SPLIT, Boundedness.CONTINUOUS_UNBOUNDED)));
            if (emptyBatchQueued) {
                CommonTestUtils.waitUtil(
                        () -> fetcherManager.getQueue().size() == 1,
                        Duration.ofSeconds(30),
                        "The empty batch was not queued.");
            } else {
                assertThat(reader.pollNext(output)).isEqualTo(InputStatus.NOTHING_AVAILABLE);
            }

            fetcherManager.runAfterNextErrorCheck(
                    () -> {
                        failFetch.complete(null);
                        try {
                            CommonTestUtils.waitUtil(
                                    () ->
                                            fetcherManager.hasFetcherError()
                                                    && fetcherManager
                                                            .getQueue()
                                                            .getAvailabilityFuture()
                                                            .isDone(),
                                    Duration.ofSeconds(30),
                                    "The fetcher failure was not recorded and notified.");
                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                    });

            assertThatThrownBy(() -> reader.pollNext(output))
                    .isInstanceOf(RuntimeException.class)
                    .hasMessage("One or more fetchers have encountered exception");
        }
    }

    @Test
    void testRecordsWithSplitsNotRecycledWhenRecordsLeft() throws Exception {
        final TestingRecordsWithSplitIds<String> records =
                new TestingRecordsWithSplitIds<>("test-split", "value1", "value2");
        final SourceReader<?, ?> reader =
                createReaderAndAwaitAvailable(
                        Collections.singletonList("test-split"),
                        Collections.singletonList(records),
                        RateLimiterStrategy.noOp());

        reader.pollNext(new TestingReaderOutput<>());

        assertThat(records.isRecycled()).isFalse();
    }

    @Test
    void testLimitingRateInSplitReader() throws Exception {
        String[] recordArr = new String[60];
        for (int i = 0; i < recordArr.length; i++) {
            recordArr[i] = "value" + i;
        }
        final TestingRecordsWithSplitIds<String> records =
                new TestingRecordsWithSplitIds<>("test-split", recordArr);
        final SourceReader<?, ?> reader =
                createReaderAndAwaitAvailable(
                        Collections.singletonList("test-split"),
                        Collections.singletonList(records),
                        RateLimiterStrategy.perSecond(2));
        TestingReaderOutput testingReaderOutput = new TestingReaderOutput<>();
        long startTime = System.currentTimeMillis();
        while (testingReaderOutput.getEmittedRecords().size() < recordArr.length) {
            reader.pollNext(testingReaderOutput);
        }
        // Expected time: 60/2 ("test-split1") = 30 seconds.
        // The first few seconds require preheating, there may be a deviation of a few seconds.
        assertThat(System.currentTimeMillis() - startTime)
                .isGreaterThan(Duration.ofSeconds(25).toMillis())
                .isLessThan(Duration.ofSeconds(35).toMillis());
    }

    @Test
    void testUpdateTargetRateReachesDynamicRateLimiter() throws Exception {
        final AtomicReference<Double> updatedRate = new AtomicReference<>();
        final RateLimiterStrategy<TestingSourceSplit> strategy =
                parallelism -> new RecordingDynamicRateLimiter(updatedRate);
        final SourceReader<?, ?> reader =
                createReaderAndAwaitAvailable(
                        Collections.singletonList("test-split"),
                        Collections.singletonList(
                                new TestingRecordsWithSplitIds<>("test-split", "value")),
                        strategy);

        assertThat(reader).isInstanceOf(SupportsDynamicRateLimit.class);
        ((SupportsDynamicRateLimit) reader).updateTargetRate(42.0);

        assertThat(updatedRate).hasValue(42.0);
    }

    @Test
    void testUpdateTargetRateIgnoredForStaticRateLimiter() throws Exception {
        final SourceReader<?, ?> reader =
                createReaderAndAwaitAvailable(
                        Collections.singletonList("test-split"),
                        Collections.singletonList(
                                new TestingRecordsWithSplitIds<>("test-split", "value")),
                        RateLimiterStrategy.perSecond(2));

        assertThatCode(() -> ((SupportsDynamicRateLimit) reader).updateTargetRate(42.0))
                .doesNotThrowAnyException();
    }

    @Test
    void testCurrentRateLimitGaugeReflectsDynamicRate() throws Exception {
        final MetricListener metricListener = new MetricListener();
        final TestingReaderContext readerContext =
                new TestingReaderContext(
                        new Configuration(),
                        InternalSourceReaderMetricGroup.mock(metricListener.getMetricGroup()));
        final AtomicReference<Double> rate = new AtomicReference<>();
        final SourceReader<?, ?> reader =
                createReaderAndAwaitAvailable(
                        Collections.singletonList("test-split"),
                        Collections.singletonList(
                                new TestingRecordsWithSplitIds<>("test-split", "value")),
                        parallelism -> new RecordingDynamicRateLimiter(rate),
                        readerContext);

        final Gauge<Double> gauge =
                metricListener
                        .getGauge(MetricNames.CURRENT_RATE_LIMIT_METRIC)
                        .map(g -> (Gauge<Double>) (Gauge<?>) g)
                        .orElseThrow(AssertionError::new);
        assertThat(gauge.getValue()).isNaN();

        ((SupportsDynamicRateLimit) reader).updateTargetRate(42.0);
        assertThat(gauge.getValue()).isEqualTo(42.0);
    }

    @Test
    void testCurrentRateLimitGaugeNotRegisteredWithoutRateLimiter() throws Exception {
        final MetricListener metricListener = new MetricListener();
        final TestingReaderContext readerContext =
                new TestingReaderContext(
                        new Configuration(),
                        InternalSourceReaderMetricGroup.mock(metricListener.getMetricGroup()));
        createReaderAndAwaitAvailable(
                Collections.singletonList("test-split"),
                Collections.singletonList(new TestingRecordsWithSplitIds<>("test-split", "value")),
                null,
                readerContext);

        assertThat(metricListener.getGauge(MetricNames.CURRENT_RATE_LIMIT_METRIC)).isEmpty();
    }

    @Test
    void testLimitingRatePerCheckpointInSplitReader() throws Exception {
        String[] recordArr = new String[30];
        for (int i = 0; i < recordArr.length; i++) {
            recordArr[i] = "value" + i;
        }
        final TestingRecordsWithSplitIds<String> records =
                new TestingRecordsWithSplitIds<>("test-split", recordArr);
        int recordsPerCheckpoint = 2;
        final SourceReader<?, ?> reader =
                createReaderAndAwaitAvailable(
                        Collections.singletonList("test-split"),
                        Collections.singletonList(records),
                        RateLimiterStrategy.perCheckpoint(recordsPerCheckpoint));
        TestingReaderOutput testingReaderOutput = new TestingReaderOutput<>();
        for (int i = 1; i <= recordArr.length / recordsPerCheckpoint; i++) {
            long startTime = System.currentTimeMillis();
            while (System.currentTimeMillis() - startTime < Duration.ofSeconds(2).toMillis()) {
                reader.pollNext(testingReaderOutput);
            }
            assertThat(testingReaderOutput.getEmittedRecords().size())
                    .isGreaterThanOrEqualTo(1 + recordsPerCheckpoint * (i - 1))
                    .isLessThanOrEqualTo(1 + recordsPerCheckpoint * i);
            reader.notifyCheckpointComplete(i);
        }
    }

    @Test
    void testLimitingRateWithAddingSplitInSplitReader() throws Exception {
        String[] recordArr = new String[60];
        for (int i = 0; i < recordArr.length; i++) {
            recordArr[i] = "value" + i;
        }
        final TestingRecordsWithSplitIds<String> firstRecords =
                new TestingRecordsWithSplitIds<>("test-split1", recordArr);
        final TestingRecordsWithSplitIds<String> secondRecords =
                new TestingRecordsWithSplitIds<>("test-split2", recordArr);
        int maxPerSecond = 2;
        // SplitAwaredRateLimiter will reduce the maxPerSecond for splits whose splitId is not
        // "test-split1".
        final SourceReader<?, ?> reader =
                createReaderAndAwaitAvailable(
                        Arrays.asList("test-split1", "test-split2"),
                        Arrays.asList(firstRecords, secondRecords),
                        parallelism ->
                                new SplitAwaredRateLimiter((double) maxPerSecond / parallelism));
        TestingReaderOutput testingReaderOutput = new TestingReaderOutput<>();
        long startTime = System.currentTimeMillis();
        while (testingReaderOutput.getEmittedRecords().size() < 2 * recordArr.length) {
            reader.pollNext(testingReaderOutput);
        }
        // Expected time: 60/2 ("test-split1") + 60/1 ("test-split2") = 90 seconds.
        // The first few seconds require preheating, there may be a deviation of a few seconds.
        assertThat(System.currentTimeMillis() - startTime)
                .isGreaterThan(Duration.ofSeconds(85).toMillis())
                .isLessThan(Duration.ofSeconds(95).toMillis());
    }

    @Test
    void testWaitsForRateLimiterPermitInsteadOfPolling() throws Exception {
        final TestingRecordsWithSplitIds<String> records =
                new TestingRecordsWithSplitIds<>("test-split", "value1", "value2");
        final CompletableFuture<Void> permit = new CompletableFuture<>();
        final SourceReader<String, ?> reader =
                createReaderAndAwaitAvailable(
                        Collections.singletonList("test-split"),
                        Collections.singletonList(records),
                        parallelism -> numberOfEvents -> permit);
        final TestingReaderOutput<String> output = new TestingReaderOutput<>();

        // The first poll emits a record and asks for the permit of the next one, so the second
        // poll finds no permit and the reader is not polled again until it gets one.
        assertThat(pollLikeSourceTask(reader, output, 100)).isEqualTo(2);
        assertThat(output.getEmittedRecords()).containsExactly("value1");

        // With the permit, one poll emits the last record and the next finds nothing left.
        permit.complete(null);
        assertThat(pollLikeSourceTask(reader, output, 100)).isEqualTo(2);
        assertThat(output.getEmittedRecords()).containsExactly("value1", "value2");
    }

    /**
     * Polls the reader as a source task does, at most {@code maxPolls} times: again at once after
     * {@code MORE_AVAILABLE}, otherwise only once {@code isAvailable()} has completed. Returns the
     * number of polls.
     */
    private static int pollLikeSourceTask(
            SourceReader<String, ?> reader, ReaderOutput<String> output, int maxPolls)
            throws Exception {
        int polls = 0;
        InputStatus status = InputStatus.MORE_AVAILABLE;
        while (polls < maxPolls
                && (status == InputStatus.MORE_AVAILABLE || reader.isAvailable().isDone())) {
            status = reader.pollNext(output);
            polls++;
        }
        return polls;
    }

    /** A rate limiter that reduce the maxPerSecond for specific splits. */
    private static class SplitAwaredRateLimiter
            implements org.apache.flink.api.connector.source.util.ratelimit.RateLimiter<
                    TestingSourceSplit> {

        private final Executor limiter =
                Executors.newSingleThreadExecutor(new ExecutorThreadFactory("flink-rate-limiter"));
        private RateLimiter rateLimiter;
        private final double maxPerSecond;

        public SplitAwaredRateLimiter(double maxPerSecond) {
            this.maxPerSecond = maxPerSecond;
            this.rateLimiter = RateLimiter.create(maxPerSecond);
        }

        @Override
        public CompletionStage<Void> acquire(int numberOfEvents) {
            return CompletableFuture.runAsync(() -> rateLimiter.acquire(numberOfEvents), limiter);
        }

        @Override
        public void notifyAddingSplit(TestingSourceSplit split) {
            if (!split.splitId().equals("test-split1")) {
                this.rateLimiter = RateLimiter.create(maxPerSecond / 2);
            }
        }
    }

    @Test
    void testRecordsWithSplitsRecycledWhenEmpty() throws Exception {
        final TestingRecordsWithSplitIds<String> records =
                new TestingRecordsWithSplitIds<>("test-split", "value1", "value2");
        final SourceReader<?, ?> reader =
                createReaderAndAwaitAvailable(
                        Collections.singletonList("test-split"),
                        Collections.singletonList(records),
                        RateLimiterStrategy.noOp());

        // poll thrice: twice to get all records, one more to trigger recycle and moving to the next
        // split
        reader.pollNext(new TestingReaderOutput<>());
        reader.pollNext(new TestingReaderOutput<>());
        reader.pollNext(new TestingReaderOutput<>());

        assertThat(records.isRecycled()).isTrue();
    }

    @Test
    void testMultipleSplitsWithDifferentFinishingMoments() throws Exception {
        MockSplitReader mockSplitReader =
                MockSplitReader.newBuilder()
                        .setNumRecordsPerSplitPerFetch(2)
                        .setSeparatedFinishedRecord(false)
                        .setBlockingFetch(false)
                        .build();
        MockSourceReader reader =
                new MockSourceReader(
                        () -> mockSplitReader, getConfig(), new TestingReaderContext());

        reader.start();

        List<MockSourceSplit> splits =
                Arrays.asList(
                        getSplit(0, 10, Boundedness.BOUNDED), getSplit(1, 12, Boundedness.BOUNDED));
        reader.addSplits(splits);
        reader.notifyNoMoreSplits();

        while (true) {
            InputStatus status = reader.pollNext(new TestingReaderOutput<>());
            if (status == InputStatus.END_OF_INPUT) {
                break;
            }
            if (status == InputStatus.NOTHING_AVAILABLE) {
                reader.isAvailable().get();
            }
        }
    }

    @Test
    void testMultipleSplitsWithSeparatedFinishedRecord() throws Exception {
        MockSplitReader mockSplitReader =
                MockSplitReader.newBuilder()
                        .setNumRecordsPerSplitPerFetch(2)
                        .setSeparatedFinishedRecord(true)
                        .setBlockingFetch(false)
                        .build();
        MockSourceReader reader =
                new MockSourceReader(
                        () -> mockSplitReader, getConfig(), new TestingReaderContext());

        reader.start();

        List<MockSourceSplit> splits =
                Arrays.asList(
                        getSplit(0, 10, Boundedness.BOUNDED), getSplit(1, 10, Boundedness.BOUNDED));
        reader.addSplits(splits);
        reader.notifyNoMoreSplits();

        while (true) {
            InputStatus status = reader.pollNext(new TestingReaderOutput<>());
            if (status == InputStatus.END_OF_INPUT) {
                break;
            }
            if (status == InputStatus.NOTHING_AVAILABLE) {
                reader.isAvailable().get();
            }
        }
    }

    @Test
    void testPollNextReturnMoreAvailableWhenAllSplitFetcherCloseWithLeftoverElementInQueue()
            throws Exception {

        MockSplitReader mockSplitReader =
                MockSplitReader.newBuilder()
                        .setNumRecordsPerSplitPerFetch(1)
                        .setBlockingFetch(true)
                        .build();
        BlockingShutdownSplitFetcherManager<int[], MockSourceSplit> splitFetcherManager =
                new BlockingShutdownSplitFetcherManager<>(() -> mockSplitReader, getConfig());
        final MockSourceReader sourceReader =
                new MockSourceReader(splitFetcherManager, getConfig(), new TestingReaderContext());

        // Create and add a split that only contains one record
        final MockSourceSplit split = new MockSourceSplit(0, 0, 1);
        sourceReader.addSplits(Collections.singletonList(split));
        sourceReader.notifyNoMoreSplits();

        // Add the last record to the split when the splitFetcherManager shutting down SplitFetchers
        splitFetcherManager.getInShutdownSplitFetcherFuture().thenRun(() -> split.addRecord(1));
        assertThat(sourceReader.pollNext(new TestingReaderOutput<>()))
                .isEqualTo(InputStatus.MORE_AVAILABLE);
    }

    @ParameterizedTest(name = "Emit record before split addition: {0}")
    @ValueSource(booleans = {true, false})
    void testPerSplitWatermark(boolean emitRecordBeforeSplitAddition) throws Exception {
        MockSplitReader mockSplitReader =
                MockSplitReader.newBuilder()
                        .setNumRecordsPerSplitPerFetch(3)
                        .setBlockingFetch(true)
                        .build();

        MockSourceReader reader =
                new MockSourceReader(
                        () -> mockSplitReader, new Configuration(), new TestingReaderContext());

        SourceOperator<Integer, MockSourceSplit> sourceOperator =
                createTestOperator(
                        reader,
                        WatermarkStrategy.forGenerator(
                                (context) -> new OnEventWatermarkGenerator()),
                        true);

        MockSourceSplit splitA = new MockSourceSplit(0, 0, 3);
        splitA.addRecord(100);
        splitA.addRecord(200);
        splitA.addRecord(300);

        MockSourceSplit splitB = new MockSourceSplit(1, 0, 3);
        splitB.addRecord(150);
        splitB.addRecord(250);
        splitB.addRecord(350);

        WatermarkCollectingDataOutput output = new WatermarkCollectingDataOutput();

        if (emitRecordBeforeSplitAddition) {
            sourceOperator.emitNext(output);
        }

        AddSplitEvent<MockSourceSplit> addSplitsEvent =
                new AddSplitEvent<>(Arrays.asList(splitA, splitB), new MockSourceSplitSerializer());
        sourceOperator.handleOperatorEvent(addSplitsEvent);

        // First 3 records from split A should not generate any watermarks
        CommonTestUtils.waitUtil(
                () -> {
                    try {
                        sourceOperator.emitNext(output);
                    } catch (Exception e) {
                        LOG.warn("Exception caught at emitting records", e);
                        return false;
                    }
                    return output.numRecords == 3;
                },
                Duration.ofSeconds(10),
                String.format(
                        "%d out of 3 records are received within timeout", output.numRecords));
        assertThat(output.watermarks).isEmpty();

        CommonTestUtils.waitUtil(
                () -> {
                    try {
                        sourceOperator.emitNext(output);
                    } catch (Exception e) {
                        LOG.warn("Exception caught at emitting records", e);
                        return false;
                    }
                    return output.numRecords == 6;
                },
                Duration.ofSeconds(10),
                String.format(
                        "%d out of 6 records are received within timeout", output.numRecords));

        assertThat(output.watermarks).hasSize(3);
        assertThat(output.watermarks).containsExactly(150L, 250L, 300L);
    }

    @Test
    void testMultipleSplitsAndFinishedByRecordEvaluator() throws Exception {
        int split0End = 7;
        int split1End = 15;
        MockSplitReader mockSplitReader =
                MockSplitReader.newBuilder()
                        .setNumRecordsPerSplitPerFetch(2)
                        .setSeparatedFinishedRecord(false)
                        .setBlockingFetch(false)
                        .build();
        MockSourceReader reader =
                new MockSourceReader(
                        new SingleThreadFetcherManager<>(() -> mockSplitReader, getConfig()),
                        getConfig(),
                        new TestingReaderContext(),
                        i -> i == split0End || i == split1End);
        reader.start();

        List<MockSourceSplit> splits =
                Arrays.asList(
                        getSplit(0, NUM_RECORDS_PER_SPLIT, Boundedness.BOUNDED),
                        getSplit(1, NUM_RECORDS_PER_SPLIT, Boundedness.BOUNDED));
        reader.addSplits(splits);
        reader.notifyNoMoreSplits();

        TestingReaderOutput<Integer> output = new TestingReaderOutput<>();
        while (true) {
            InputStatus status = reader.pollNext(output);
            if (status == InputStatus.END_OF_INPUT) {
                break;
            }
            if (status == InputStatus.NOTHING_AVAILABLE) {
                reader.isAvailable().get();
            }
        }
        List<Integer> excepted =
                IntStream.concat(
                                IntStream.range(0, split0End),
                                IntStream.range(NUM_RECORDS_PER_SPLIT, split1End))
                        .boxed()
                        .collect(Collectors.toList());
        assertThat(output.getEmittedRecords())
                .containsExactlyInAnyOrder(excepted.toArray(new Integer[excepted.size()]));
    }

    // ---------------- helper methods -----------------

    @Override
    protected MockSourceReader createReader() {
        MockSplitReader mockSplitReader =
                MockSplitReader.newBuilder()
                        .setNumRecordsPerSplitPerFetch(2)
                        .setBlockingFetch(true)
                        .build();
        return new MockSourceReader(() -> mockSplitReader, getConfig(), new TestingReaderContext());
    }

    @Override
    protected List<MockSourceSplit> getSplits(
            int numSplits, int numRecordsPerSplit, Boundedness boundedness) {
        List<MockSourceSplit> mockSplits = new ArrayList<>();
        for (int i = 0; i < numSplits; i++) {
            mockSplits.add(getSplit(i, numRecordsPerSplit, boundedness));
        }
        return mockSplits;
    }

    @Override
    protected MockSourceSplit getSplit(int splitId, int numRecords, Boundedness boundedness) {
        MockSourceSplit mockSplit;
        if (boundedness == Boundedness.BOUNDED) {
            mockSplit = new MockSourceSplit(splitId, 0, numRecords);
        } else {
            mockSplit = new MockSourceSplit(splitId);
        }
        for (int j = 0; j < numRecords; j++) {
            mockSplit.addRecord(splitId * 10 + j);
        }
        return mockSplit;
    }

    @Override
    protected long getNextRecordIndex(MockSourceSplit split) {
        return split.index();
    }

    private Configuration getConfig() {
        Configuration config = new Configuration();
        config.set(SourceReaderOptions.ELEMENT_QUEUE_CAPACITY, 1);
        config.set(SourceReaderOptions.SOURCE_READER_CLOSE_TIMEOUT, 30000L);
        return config;
    }

    private static class RecordingDynamicRateLimiter
            implements DynamicRateLimiter<TestingSourceSplit> {
        private final AtomicReference<Double> updatedRate;

        private RecordingDynamicRateLimiter(AtomicReference<Double> updatedRate) {
            this.updatedRate = updatedRate;
        }

        @Override
        public CompletionStage<Void> acquire(int numberOfEvents) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void updateRate(double recordsPerSecond) {
            updatedRate.set(recordsPerSecond);
        }

        @Override
        public double getRate() {
            final Double rate = updatedRate.get();
            return rate == null ? Double.NaN : rate;
        }
    }

    // ------------------------------------------------------------------------
    //  Testing Setup Helpers
    // ------------------------------------------------------------------------

    private static <E> SourceReader<E, ?> createReaderAndAwaitAvailable(
            final List<String> splitIds,
            final List<RecordsWithSplitIds<E>> records,
            RateLimiterStrategy<TestingSourceSplit> rateLimiterStrategy)
            throws Exception {
        return createReaderAndAwaitAvailable(
                splitIds, records, rateLimiterStrategy, new TestingReaderContext());
    }

    private static <E> SourceReader<E, ?> createReaderAndAwaitAvailable(
            final List<String> splitIds,
            final List<RecordsWithSplitIds<E>> records,
            RateLimiterStrategy<TestingSourceSplit> rateLimiterStrategy,
            TestingReaderContext readerContext)
            throws Exception {

        final SourceReader<E, TestingSourceSplit> reader =
                new SingleThreadMultiplexSourceReaderBase<
                        E, E, TestingSourceSplit, TestingSourceSplit>(
                        () -> new TestingSplitReader<>(records.toArray(new RecordsWithSplitIds[0])),
                        new PassThroughRecordEmitter<>(),
                        new Configuration(),
                        readerContext,
                        rateLimiterStrategy) {

                    @Override
                    public void notifyCheckpointComplete(long checkpointId) throws Exception {
                        super.notifyCheckpointComplete(checkpointId);
                    }

                    @Override
                    protected void onSplitFinished(
                            Map<String, TestingSourceSplit> finishedSplitIds) {}

                    @Override
                    protected TestingSourceSplit initializedState(TestingSourceSplit split) {
                        return split;
                    }

                    @Override
                    protected TestingSourceSplit toSplitType(
                            String splitId, TestingSourceSplit splitState) {
                        return splitState;
                    }
                };

        reader.start();

        final List<TestingSourceSplit> splits =
                splitIds.stream().map(TestingSourceSplit::new).collect(Collectors.toList());
        reader.addSplits(splits);

        reader.isAvailable().get();

        return reader;
    }

    // ------------------ Test helper classes -------------------

    /**
     * When maybeShutdownFinishedFetchers is invoke, BlockingShutdownSplitFetcherManager will
     * complete the inShutdownSplitFetcherFuture and ensures that all the split fetchers are
     * shutdown.
     */
    private static class BlockingShutdownSplitFetcherManager<E, SplitT extends SourceSplit>
            extends SingleThreadFetcherManager<E, SplitT> {

        private final CompletableFuture<Void> inShutdownSplitFetcherFuture;

        public BlockingShutdownSplitFetcherManager(
                Supplier<SplitReader<E, SplitT>> splitReaderSupplier, Configuration configuration) {
            super(splitReaderSupplier, configuration);
            this.inShutdownSplitFetcherFuture = new CompletableFuture<>();
        }

        @Override
        public boolean maybeShutdownFinishedFetchers() {
            shutdownAllSplitFetcher();
            return true;
        }

        public CompletableFuture<Void> getInShutdownSplitFetcherFuture() {
            return inShutdownSplitFetcherFuture;
        }

        private void shutdownAllSplitFetcher() {
            inShutdownSplitFetcherFuture.complete(null);
            while (!super.maybeShutdownFinishedFetchers()) {
                try {
                    // avoid tight loop
                    Thread.sleep(1);
                } catch (InterruptedException e) {
                    e.printStackTrace();
                }
            }
        }
    }

    private static class AfterErrorCheckSplitFetcherManager<E, SplitT extends SourceSplit>
            extends SingleThreadFetcherManager<E, SplitT> {

        private final AtomicReference<Runnable> afterNextErrorCheck = new AtomicReference<>();

        AfterErrorCheckSplitFetcherManager(
                Supplier<SplitReader<E, SplitT>> splitReaderSupplier, Configuration configuration) {
            super(splitReaderSupplier, configuration);
        }

        void runAfterNextErrorCheck(Runnable action) {
            afterNextErrorCheck.set(action);
        }

        boolean hasFetcherError() {
            try {
                super.checkErrors();
                return false;
            } catch (RuntimeException e) {
                return true;
            }
        }

        @Override
        public void checkErrors() {
            super.checkErrors();
            final Runnable action = afterNextErrorCheck.getAndSet(null);
            if (action != null) {
                action.run();
            }
        }
    }

    private static class OnEventWatermarkGenerator implements WatermarkGenerator<Integer> {

        @Override
        public void onEvent(Integer event, long eventTimestamp, WatermarkOutput output) {
            output.emitWatermark(new org.apache.flink.api.common.eventtime.Watermark(event));
        }

        @Override
        public void onPeriodicEmit(WatermarkOutput output) {}
    }

    private static class WatermarkCollectingDataOutput
            implements PushingAsyncDataInput.DataOutput<Integer> {
        int numRecords = 0;
        final List<Long> watermarks = new ArrayList<>();

        @Override
        public void emitRecord(StreamRecord<Integer> streamRecord) {
            numRecords++;
        }

        @Override
        public void emitWatermark(org.apache.flink.streaming.api.watermark.Watermark watermark)
                throws Exception {
            watermarks.add(watermark.getTimestamp());
        }

        @Override
        public void emitWatermarkStatus(WatermarkStatus watermarkStatus) {}

        @Override
        public void emitLatencyMarker(LatencyMarker latencyMarker) {}

        @Override
        public void emitRecordAttributes(RecordAttributes recordAttributes) throws Exception {}

        @Override
        public void emitWatermark(WatermarkEvent watermark) throws Exception {}
    }
}
