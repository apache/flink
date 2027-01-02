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

package org.apache.flink.table.runtime.operators.join;

import org.apache.flink.api.common.operators.MailboxExecutor;
import org.apache.flink.streaming.api.functions.async.AsyncRetryStrategy;
import org.apache.flink.streaming.runtime.tasks.StreamTaskActionExecutor;
import org.apache.flink.streaming.runtime.tasks.TestProcessingTimeService;
import org.apache.flink.streaming.runtime.tasks.mailbox.MailboxExecutorImpl;
import org.apache.flink.streaming.runtime.tasks.mailbox.TaskMailboxImpl;
import org.apache.flink.streaming.util.MockStreamingRuntimeContext;
import org.apache.flink.streaming.util.retryable.AsyncRetryStrategies;
import org.apache.flink.streaming.util.retryable.RetryPredicates;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.functions.AsyncLookupFunction;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.runtime.operators.join.lookup.LookupRetryTestUtils;
import org.apache.flink.table.runtime.operators.join.lookup.ResultRetryStrategy;
import org.apache.flink.table.runtime.operators.join.lookup.RetryableAsyncLookupFunctionDelegator;
import org.apache.flink.table.runtime.util.RowDataHarnessAssertor;
import org.apache.flink.table.types.logical.LogicalType;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledFuture;

import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.flink.table.data.StringData.fromString;
import static org.assertj.core.api.Assertions.assertThat;

/** Harness tests for {@link RetryableAsyncLookupFunctionDelegator}. */
class RetryableAsyncLookupFunctionDelegatorTest {

    private static final long BACKOFF_MILLIS = MINUTES.toMillis(1);

    private final AsyncLookupFunction userLookupFunc = new TestingAsyncLookupFunction();

    private final ResultRetryStrategy retryStrategy =
            ResultRetryStrategy.fixedDelayRetry(3, 10, RetryPredicates.EMPTY_RESULT_PREDICATE);

    private static final Map<RowData, Collection<RowData>> data = new HashMap<>();

    static {
        data.put(
                GenericRowData.of(1),
                Collections.singletonList(GenericRowData.of(1, fromString("Julian"))));
        data.put(
                GenericRowData.of(3),
                Arrays.asList(
                        GenericRowData.of(3, fromString("Jark")),
                        GenericRowData.of(3, fromString("Jackson"))));
        data.put(
                GenericRowData.of(4),
                Collections.singletonList(GenericRowData.of(4, fromString("Fabian"))));
    }

    private RetryableAsyncLookupFunctionDelegator createDelegator(
            ResultRetryStrategy retryStrategy) {
        RetryableAsyncLookupFunctionDelegator delegator =
                new RetryableAsyncLookupFunctionDelegator(userLookupFunc, retryStrategy);
        if (retryStrategy != ResultRetryStrategy.NO_RETRY_STRATEGY) {
            LookupRetryTestUtils.setProcessingTimeService(
                    delegator, new TestProcessingTimeService());
        }
        return delegator;
    }

    private final RowDataHarnessAssertor assertor =
            new RowDataHarnessAssertor(
                    new LogicalType[] {
                        DataTypes.INT().getLogicalType(), DataTypes.STRING().getLogicalType()
                    });

    @Test
    void testLookupWithRetry() throws Exception {
        final RetryableAsyncLookupFunctionDelegator delegator = createDelegator(retryStrategy);
        delegator.open(new FunctionContext(new MockStreamingRuntimeContext(1, 0)));
        for (int i = 1; i <= 5; i++) {
            RowData key = GenericRowData.of(i);
            assertor.assertOutputEquals(
                    "output wrong",
                    Collections.singleton(data.get(key)),
                    Collections.singleton(delegator.asyncLookup(key)));
        }
        delegator.close();
    }

    @Test
    void testLookupWithRetryDisabled() throws Exception {
        final RetryableAsyncLookupFunctionDelegator delegator =
                createDelegator(ResultRetryStrategy.NO_RETRY_STRATEGY);
        delegator.open(new FunctionContext(new MockStreamingRuntimeContext(1, 0)));
        for (int i = 1; i <= 5; i++) {
            RowData key = GenericRowData.of(i);
            assertor.assertOutputEquals(
                    "output wrong",
                    Collections.singleton(data.get(key)),
                    Collections.singleton(delegator.asyncLookup(key)));
        }
        delegator.close();
    }

    @Test
    void testLookupWithCustomRetry() throws Exception {
        AsyncRetryStrategy retryStrategy =
                new AsyncRetryStrategies.ExponentialBackoffDelayRetryStrategyBuilder<>(
                                3, 1, 100, 1.1d)
                        .build();
        final RetryableAsyncLookupFunctionDelegator delegator =
                createDelegator(new ResultRetryStrategy(retryStrategy));
        delegator.open(new FunctionContext(new MockStreamingRuntimeContext(1, 0)));
        for (int i = 1; i <= 5; i++) {
            RowData key = GenericRowData.of(i);
            assertor.assertOutputEquals(
                    "output wrong",
                    Collections.singleton(data.get(key)),
                    Collections.singleton(delegator.asyncLookup(key)));
        }
        delegator.close();
    }

    @Test
    void testRetryBackoffDoesNotBlockLookupCompletionExecutor() throws Exception {
        try (LookupTestContext test = new LookupTestContext()) {
            final CompletableFuture<Collection<RowData>> result = test.lookup(1);
            for (int i = 0; i < 2; i++) {
                test.completeMiss(i);
                assertThat(result).isNotDone();
                assertThat(test.timers.getActiveTimerTimestamps())
                        .containsExactly((i + 1) * BACKOFF_MILLIS);
                test.timers.advance(BACKOFF_MILLIS);
            }
            test.completeMiss(2);
            assertThat(result).isCompletedWithValue(Collections.emptyList());
            assertThat(test.timers.getNumActiveTimers()).isZero();
        }
    }

    @Test
    void testCloseCancelsAllPendingRetryTimers() throws Exception {
        try (LookupTestContext test = new LookupTestContext()) {
            test.lookup(1);
            test.lookup(2);
            test.completeMiss(0);
            test.completeMiss(1);
            assertThat(test.timers.getNumActiveTimers()).isEqualTo(2);

            test.closeDelegator();
            assertThat(test.timers.getNumActiveTimers()).isZero();
            test.timers.advance(BACKOFF_MILLIS);
            assertThat(test.attempts).hasSize(2);
        }
    }

    @Test
    void testCloseIgnoresRetryAlreadyQueuedInMailbox() throws Exception {
        final MailboxExecutor mailbox =
                new MailboxExecutorImpl(
                        new TaskMailboxImpl(), 0, StreamTaskActionExecutor.IMMEDIATE);
        final TestProcessingTimeService timers =
                new TestProcessingTimeService() {
                    @Override
                    public ScheduledFuture<?> registerTimer(
                            long timestamp, ProcessingTimeCallback callback) {
                        return super.registerTimer(
                                timestamp,
                                time ->
                                        mailbox.execute(
                                                () -> callback.onProcessingTime(time),
                                                "lookup retry"));
                    }
                };
        try (LookupTestContext test = new LookupTestContext(timers)) {
            test.lookup(1);
            test.completeMiss(0);
            timers.advance(BACKOFF_MILLIS);

            test.closeDelegator();
            assertThat(mailbox.tryYield()).isTrue();
            assertThat(test.attempts).hasSize(1);
        }
    }

    @Test
    void testMissAfterCloseDoesNotScheduleRetry() throws Exception {
        try (LookupTestContext test = new LookupTestContext()) {
            test.lookup(1);
            test.closeDelegator();

            test.completeMiss(0);
            assertThat(test.timers.getNumActiveTimers()).isZero();
            test.timers.advance(BACKOFF_MILLIS);
            assertThat(test.attempts).hasSize(1);
        }
    }

    private static final class LookupTestContext implements AutoCloseable {
        private final ExecutorService completionExecutor = Executors.newSingleThreadExecutor();
        private final TestProcessingTimeService timers;
        private final List<CompletableFuture<Collection<RowData>>> attempts = new ArrayList<>();
        private RetryableAsyncLookupFunctionDelegator delegator;

        LookupTestContext() throws Exception {
            this(new TestProcessingTimeService());
        }

        LookupTestContext(TestProcessingTimeService timers) throws Exception {
            this.timers = timers;
            timers.setCurrentTime(0);
            final AsyncLookupFunction lookup =
                    new AsyncLookupFunction() {
                        @Override
                        public CompletableFuture<Collection<RowData>> asyncLookup(RowData keyRow) {
                            final CompletableFuture<Collection<RowData>> attempt =
                                    LookupRetryTestUtils.newLookupFuture(completionExecutor);
                            attempts.add(attempt);
                            return attempt;
                        }
                    };
            delegator =
                    new RetryableAsyncLookupFunctionDelegator(
                            lookup,
                            ResultRetryStrategy.fixedDelayRetry(
                                    2, BACKOFF_MILLIS, RetryPredicates.EMPTY_RESULT_PREDICATE));
            LookupRetryTestUtils.setProcessingTimeService(delegator, timers);
            delegator.open(new FunctionContext(null));
        }

        CompletableFuture<Collection<RowData>> lookup(int key) {
            return delegator.asyncLookup(GenericRowData.of(key));
        }

        void completeMiss(int attempt) throws Exception {
            assertThat(attempts.get(attempt).complete(Collections.emptyList())).isTrue();
            // The single worker must finish the miss callback before the backoff elapses.
            completionExecutor.submit(() -> {}).get(10, SECONDS);
        }

        void closeDelegator() throws Exception {
            delegator.close();
            delegator = null;
        }

        @Override
        public void close() throws Exception {
            try {
                if (delegator != null) {
                    closeDelegator();
                }
            } finally {
                completionExecutor.shutdownNow();
            }
        }
    }

    /** The {@link TestingAsyncLookupFunction} is a {@link AsyncLookupFunction} for testing. */
    private static final class TestingAsyncLookupFunction extends AsyncLookupFunction {

        private static final long serialVersionUID = 1L;

        private final Random random = new Random();
        private transient ExecutorService executor;

        @Override
        public void open(FunctionContext context) throws Exception {
            super.open(context);
            this.executor = Executors.newFixedThreadPool(2);
        }

        @Override
        public CompletableFuture<Collection<RowData>> asyncLookup(RowData keyRow) {
            return CompletableFuture.supplyAsync(
                    () -> {
                        try {
                            Thread.sleep(random.nextInt(5));
                        } catch (InterruptedException e) {
                            throw new RuntimeException(e);
                        }
                        return data.get(keyRow);
                    },
                    executor);
        }

        @Override
        public void close() throws Exception {
            if (null != executor && !executor.isShutdown()) {
                executor.shutdown();
            }
            super.close();
        }
    }
}
