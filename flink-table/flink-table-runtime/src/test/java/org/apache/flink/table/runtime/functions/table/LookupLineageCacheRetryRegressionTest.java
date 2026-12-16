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

package org.apache.flink.table.runtime.functions.table;

import org.apache.flink.streaming.api.functions.async.AsyncRetryPredicate;
import org.apache.flink.streaming.api.functions.async.AsyncRetryStrategy;
import org.apache.flink.streaming.util.MockStreamingRuntimeContext;
import org.apache.flink.table.connector.source.lookup.cache.DefaultLookupCache;
import org.apache.flink.table.connector.source.lookup.cache.LookupCache;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.functions.AsyncLookupFunction;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.functions.LookupFunction;
import org.apache.flink.table.runtime.functions.table.lookup.CachingAsyncLookupFunction;
import org.apache.flink.table.runtime.functions.table.lookup.CachingLookupFunction;
import org.apache.flink.table.runtime.functions.table.lookup.LookupCacheManager;
import org.apache.flink.table.runtime.operators.join.lookup.ResultRetryStrategy;
import org.apache.flink.table.runtime.operators.join.lookup.RetryableAsyncLookupFunctionDelegator;
import org.apache.flink.table.runtime.operators.join.lookup.RetryableLookupFunctionDelegator;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;

import static org.apache.flink.table.data.StringData.fromString;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Protects lookup cache and result retry semantics independently of lineage metadata. */
@Execution(ExecutionMode.SAME_THREAD)
class LookupLineageCacheRetryRegressionTest {

    @ParameterizedTest(name = "sync C0{0}")
    @ValueSource(ints = {1, 2, 3, 4, 5, 6})
    void testSyncCache(int scenario) throws Exception {
        CacheCase test = new CacheCase(scenario);
        ScriptedLookup delegate = new ScriptedLookup("sync-C0" + scenario, 0);
        LookupFunction function =
                test.cached ? new CachingLookupFunction(cache(test.missing), delegate) : delegate;
        String identifier = function.functionIdentifier();
        assertUnregistered(identifier);
        try {
            function.open(context());
            for (int i = 0; i < test.keys.length; i++) {
                int key = test.keys[i];
                assertThat(function.lookup(GenericRowData.of(key)))
                        .containsExactlyElementsOf(cacheRows(key));
                assertThat(delegate.calls).hasValue(test.prefix[i]);
                if (test.cached) {
                    assertCache(((CachingLookupFunction) function).getCache(), key, test.missing);
                }
            }
            assertKeyCounts(delegate.keys, test);
            if (test.cached) {
                assertCacheSize(((CachingLookupFunction) function).getCache(), test);
            }
            assertThat(delegate.opens).isEqualTo(1);
        } finally {
            function.close();
            assertUnregistered(identifier);
            assertThat(delegate.closes).isEqualTo(1);
        }
    }

    @ParameterizedTest(name = "async C0{0}")
    @ValueSource(ints = {1, 2, 3, 4, 5, 6})
    void testAsyncCache(int scenario) throws Exception {
        CacheCase test = new CacheCase(scenario);
        ControlledLookup delegate = new ControlledLookup("async-C0" + scenario);
        AsyncLookupFunction function =
                test.cached
                        ? new CachingAsyncLookupFunction(cache(test.missing), delegate)
                        : delegate;
        String identifier = function.functionIdentifier();
        List<CompletableFuture<Collection<RowData>>> outer = new ArrayList<>();
        assertUnregistered(identifier);
        try {
            function.open(context());
            int previous = 0;
            for (int i = 0; i < test.keys.length; i++) {
                int key = test.keys[i];
                CompletableFuture<Collection<RowData>> result =
                        function.asyncLookup(GenericRowData.of(key));
                outer.add(result);
                if (test.prefix[i] > previous) {
                    Request request = delegate.next();
                    assertThat(request.key).isEqualTo(key);
                    assertThat(delegate.calls).hasValue(previous + 1);
                    assertThat(result).isNotDone();
                    assertThat(delegate.requests).isEmpty();
                    request.future.complete(cacheRows(key));
                }
                // This is the wrapper future, including its cache.put completion stage.
                assertThat(result.get(5, TimeUnit.SECONDS))
                        .containsExactlyElementsOf(cacheRows(key));
                assertThat(delegate.calls).hasValue(test.prefix[i]);
                if (test.cached) {
                    assertCache(
                            ((CachingAsyncLookupFunction) function).getCache(), key, test.missing);
                }
                previous = test.prefix[i];
            }
            assertKeyCounts(delegate.keys, test);
            if (test.cached) {
                assertCacheSize(((CachingAsyncLookupFunction) function).getCache(), test);
            }
            delegate.assertDrained();
            assertThat(delegate.opens).isEqualTo(1);
        } finally {
            try {
                delegate.finishPending(outer);
            } finally {
                function.close();
                assertUnregistered(identifier);
                assertThat(delegate.closes).isEqualTo(1);
            }
        }
    }

    @ParameterizedTest(name = "sync R0{0}")
    @ValueSource(ints = {1, 2, 3, 4, 5})
    void testSyncRetry(int scenario) throws Exception {
        RetryCase test = new RetryCase(scenario);
        ScriptedLookup delegate = new ScriptedLookup("sync-R0" + scenario, scenario);
        TraceStrategy trace = new TraceStrategy(test.strategy());
        LookupFunction function =
                new RetryableLookupFunctionDelegator(delegate, new ResultRetryStrategy(trace));
        try {
            function.open(context());
            assertThat(function.lookup(GenericRowData.of(test.key)))
                    .containsExactlyElementsOf(test.expected());
            assertThat(delegate.calls).hasValue(test.attempts);
            assertThat(delegate.keys).containsOnly(test.key).hasSize(test.attempts);
            trace.assertTrace(test);
            assertThat(delegate.opens).isEqualTo(1);
        } finally {
            function.close();
            assertThat(delegate.closes).isEqualTo(1);
        }
    }

    @ParameterizedTest(name = "async R0{0}")
    @ValueSource(ints = {1, 2, 3, 4, 5})
    void testAsyncRetry(int scenario) throws Exception {
        RetryCase test = new RetryCase(scenario);
        ControlledLookup delegate = new ControlledLookup("async-R0" + scenario);
        TraceStrategy trace = new TraceStrategy(test.strategy());
        AsyncLookupFunction function =
                new RetryableAsyncLookupFunctionDelegator(delegate, new ResultRetryStrategy(trace));
        List<CompletableFuture<Collection<RowData>>> outer = new ArrayList<>();
        try {
            function.open(context());
            CompletableFuture<Collection<RowData>> result =
                    function.asyncLookup(GenericRowData.of(test.key));
            outer.add(result);
            for (int attempt = 1; attempt <= test.attempts; attempt++) {
                Request request = delegate.next();
                assertThat(request.key).isEqualTo(test.key);
                assertThat(delegate.calls).hasValue(attempt);
                assertThat(result).isNotDone();
                request.future.complete(retryRows(scenario, attempt, test.key));
            }
            assertThat(result.get(5, TimeUnit.SECONDS)).containsExactlyElementsOf(test.expected());
            assertThat(delegate.calls).hasValue(test.attempts);
            assertThat(delegate.keys).containsOnly(test.key).hasSize(test.attempts);
            trace.assertTrace(test);
            delegate.assertDrained();
            assertThat(delegate.opens).isEqualTo(1);
        } finally {
            try {
                delegate.finishPending(outer);
            } finally {
                function.close();
                assertThat(delegate.closes).isEqualTo(1);
            }
        }
    }

    @Test
    void testR06RejectsInvalidRetryParametersBeforeLookup() {
        ScriptedLookup delegate = new ScriptedLookup("R06", 6);
        assertThatThrownBy(() -> ResultRetryStrategy.fixedDelayRetry(0, 1, Collection::isEmpty))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("maxAttempts should be greater than zero.");
        assertThatThrownBy(() -> ResultRetryStrategy.fixedDelayRetry(1, 0, Collection::isEmpty))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("backoffTimeMillis should be greater than zero.");
        assertThat(delegate.calls).hasValue(0);
    }

    @Test
    void testR07PropagatesTheSameSyncIOExceptionWithoutRetry() throws Exception {
        ScriptedLookup delegate = new ScriptedLookup("R07", 7);
        TraceStrategy trace =
                new TraceStrategy(ResultRetryStrategy.fixedDelayRetry(2, 1, Collection::isEmpty));
        LookupFunction function =
                new RetryableLookupFunctionDelegator(delegate, new ResultRetryStrategy(trace));
        try {
            function.open(context());
            assertThatThrownBy(() -> function.lookup(GenericRowData.of(11)))
                    .isSameAs(delegate.failure)
                    .hasMessage("FIXTURE_IO")
                    .hasNoCause();
            assertThat(delegate.calls).hasValue(1);
            assertThat(delegate.keys).containsExactly(11);
            assertThat(trace.canRetry).isEmpty();
            assertThat(trace.backoffs).isEmpty();
            assertThat(trace.delays).isEmpty();
        } finally {
            function.close();
            assertThat(delegate.closes).isEqualTo(1);
        }
    }

    private static FunctionContext context() {
        return new FunctionContext(new MockStreamingRuntimeContext(1, 0));
    }

    private static LookupCache cache(boolean missing) {
        return DefaultLookupCache.newBuilder().maximumSize(16).cacheMissingKey(missing).build();
    }

    private static void assertUnregistered(String identifier) {
        assertThat(LookupCacheManager.getInstance().getManagedCaches())
                .doesNotContainKey(identifier);
    }

    private static Collection<RowData> rows(int key, String value) {
        return Collections.singletonList(GenericRowData.of(key, fromString(value)));
    }

    private static Collection<RowData> cacheRows(int key) {
        return key == 1 ? rows(1, "one") : Collections.emptyList();
    }

    private static void assertCache(LookupCache cache, int key, boolean missing) {
        if (key == 1) {
            assertThat(cache.getIfPresent(GenericRowData.of(1)))
                    .containsExactlyElementsOf(rows(1, "one"));
        } else if (missing) {
            assertThat(cache.getIfPresent(GenericRowData.of(2))).isNotNull().isEmpty();
        } else {
            assertThat(cache.getIfPresent(GenericRowData.of(2))).isNull();
        }
    }

    private static void assertCacheSize(LookupCache cache, CacheCase test) {
        long expected = (test.ones > 0 ? 1 : 0) + (test.twos > 0 && test.missing ? 1 : 0);
        assertThat(cache.size()).isEqualTo(expected);
    }

    private static void assertKeyCounts(List<Integer> keys, CacheCase test) {
        assertThat(Collections.frequency(keys, 1)).isEqualTo(test.ones);
        assertThat(Collections.frequency(keys, 2)).isEqualTo(test.twos);
    }

    private static Collection<RowData> retryRows(int scenario, int attempt, int key) {
        if ((scenario == 1 && attempt == 3)
                || (scenario == 3 && attempt == 1)
                || (scenario == 5 && attempt == 2)) {
            return rows(key, scenario == 1 ? "seven" : scenario == 3 ? "nine" : "ten");
        }
        if (scenario == 4 && attempt > 1) {
            return rows(7, "seven");
        }
        if ((scenario == 1 && attempt > 3)
                || (scenario == 2 && attempt >= 4)
                || (scenario == 3 && attempt > 1)
                || (scenario == 5 && attempt > 2)) {
            return rows(key, "must-not-read");
        }
        return Collections.emptyList();
    }

    private static final class CacheCase {
        private final boolean cached;
        private final boolean missing;
        private final int[] keys;
        private final int[] prefix;
        private final int ones;
        private final int twos;

        private CacheCase(int scenario) {
            cached = scenario != 6;
            missing = scenario != 3 && scenario != 5;
            keys =
                    scenario == 1
                            ? new int[] {1, 1}
                            : scenario <= 3 ? new int[] {2, 2} : new int[] {1, 2, 1, 2};
            int[][] prefixes = {{1, 1}, {1, 1}, {1, 2}, {1, 2, 2, 2}, {1, 2, 2, 3}, {1, 2, 3, 4}};
            prefix = prefixes[scenario - 1];
            ones = scenario == 2 || scenario == 3 ? 0 : scenario == 6 ? 2 : 1;
            twos = scenario == 1 ? 0 : scenario == 3 || scenario >= 5 ? 2 : 1;
        }
    }

    private static final class RetryCase {
        private final int scenario;
        private final int key;
        private final int attempts;
        private final Integer[] canRetry;
        private final Integer[] backoffs;

        private RetryCase(int scenario) {
            this.scenario = scenario;
            key = scenario <= 2 ? scenario + 6 : scenario == 3 ? 9 : scenario == 4 ? 7 : 10;
            attempts = scenario <= 2 ? 3 : scenario == 5 ? 2 : 1;
            canRetry =
                    scenario == 1
                            ? new Integer[] {1, 2}
                            : scenario == 2
                                    ? new Integer[] {1, 2, 3}
                                    : scenario == 5 ? new Integer[] {1} : new Integer[0];
            backoffs =
                    scenario <= 2
                            ? new Integer[] {1, 2}
                            : scenario == 5 ? new Integer[] {1} : new Integer[0];
        }

        private ResultRetryStrategy strategy() {
            return scenario == 4
                    ? ResultRetryStrategy.NO_RETRY_STRATEGY
                    : ResultRetryStrategy.fixedDelayRetry(
                            scenario == 5 ? 1 : 2, 1, Collection::isEmpty);
        }

        private Collection<RowData> expected() {
            if (scenario == 1) {
                return rows(7, "seven");
            }
            if (scenario == 3) {
                return rows(9, "nine");
            }
            if (scenario == 5) {
                return rows(10, "ten");
            }
            return Collections.emptyList();
        }
    }

    private static final class TraceStrategy implements AsyncRetryStrategy<RowData> {
        private final ResultRetryStrategy delegate;
        private final List<Integer> canRetry = new CopyOnWriteArrayList<>();
        private final List<Integer> backoffs = new CopyOnWriteArrayList<>();
        private final List<Long> delays = new CopyOnWriteArrayList<>();

        private TraceStrategy(ResultRetryStrategy delegate) {
            this.delegate = delegate;
        }

        @Override
        public boolean canRetry(int attempt) {
            canRetry.add(attempt);
            return delegate.canRetry(attempt);
        }

        @Override
        public long getBackoffTimeMillis(int attempt) {
            long delay = delegate.getBackoffTimeMillis(attempt);
            backoffs.add(attempt);
            delays.add(delay);
            return delay;
        }

        @Override
        public AsyncRetryPredicate<RowData> getRetryPredicate() {
            return delegate.getRetryPredicate();
        }

        private void assertTrace(RetryCase test) {
            assertThat(canRetry).containsExactly(test.canRetry);
            assertThat(backoffs).containsExactly(test.backoffs);
            assertThat(delays).hasSize(test.backoffs.length).allMatch(delay -> delay == 1L);
        }
    }

    private static final class ScriptedLookup extends LookupFunction {
        // Serialized identity prevents cache sharing across scenarios and sync/async variants.
        private final String caseId;
        private final int scenario;
        private final transient AtomicInteger calls = new AtomicInteger();
        private final transient List<Integer> keys = new ArrayList<>();
        private final transient IOException failure = new IOException("FIXTURE_IO");
        private transient int opens;
        private transient int closes;

        private ScriptedLookup(String caseId, int scenario) {
            this.caseId = caseId;
            this.scenario = scenario;
        }

        @Override
        public void open(FunctionContext context) {
            opens++;
        }

        @Override
        public Collection<RowData> lookup(RowData key) throws IOException {
            int attempt = calls.incrementAndGet();
            keys.add(key.getInt(0));
            if (scenario == 7) {
                throw failure;
            }
            return scenario == 0
                    ? cacheRows(key.getInt(0))
                    : retryRows(scenario, attempt, key.getInt(0));
        }

        @Override
        public void close() {
            closes++;
        }
    }

    private static final class Request {
        private final int key;
        private final CompletableFuture<Collection<RowData>> future;

        private Request(int key, CompletableFuture<Collection<RowData>> future) {
            this.key = key;
            this.future = future;
        }
    }

    private static final class ControlledLookup extends AsyncLookupFunction {
        private final String caseId;
        private final transient AtomicInteger calls = new AtomicInteger();
        private final transient BlockingQueue<Request> requests = new LinkedBlockingQueue<>();
        private final transient List<Integer> keys = new CopyOnWriteArrayList<>();
        private final transient List<CompletableFuture<Collection<RowData>>> pending =
                new CopyOnWriteArrayList<>();
        private final transient List<CompletableFuture<Collection<RowData>>> callbacks =
                new CopyOnWriteArrayList<>();
        private transient boolean finishing;
        private transient int opens;
        private transient int closes;

        private ControlledLookup(String caseId) {
            this.caseId = caseId;
        }

        @Override
        public void open(FunctionContext context) {
            opens++;
        }

        @Override
        public synchronized CompletableFuture<Collection<RowData>> asyncLookup(RowData key) {
            CompletableFuture<Collection<RowData>> future = controlledFuture();
            if (finishing) {
                future.cancel(false);
                return future;
            }
            calls.incrementAndGet();
            keys.add(key.getInt(0));
            pending.add(future);
            requests.add(new Request(key.getInt(0), future));
            return future;
        }

        private CompletableFuture<Collection<RowData>> controlledFuture() {
            return new CompletableFuture<Collection<RowData>>() {
                @Override
                public CompletableFuture<Collection<RowData>> whenCompleteAsync(
                        BiConsumer<? super Collection<RowData>, ? super Throwable> action) {
                    synchronized (ControlledLookup.this) {
                        CompletableFuture<Collection<RowData>> stage =
                                super.whenCompleteAsync(
                                        (result, error) -> {
                                            // Cancellation is teardown, not an async error-retry
                                            // oracle.
                                            if (!isCancelled()) {
                                                action.accept(result, error);
                                            }
                                        });
                        callbacks.add(stage);
                        return stage;
                    }
                }
            };
        }

        private Request next() throws InterruptedException {
            Request request = requests.poll(5, TimeUnit.SECONDS);
            assertThat(request).as("%s: expected delegate request", caseId).isNotNull();
            return request;
        }

        private void assertDrained() {
            assertThat(requests).isEmpty();
            assertThat(pending).allMatch(CompletableFuture::isDone);
        }

        private void finishPending(List<CompletableFuture<Collection<RowData>>> outer)
                throws Exception {
            synchronized (this) {
                finishing = true;
                outer.forEach(future -> future.cancel(false));
                pending.forEach(future -> future.cancel(false));
            }
            while (true) {
                for (CompletableFuture<Collection<RowData>> callback : callbacks) {
                    callback.handle((result, error) -> null).get(5, TimeUnit.SECONDS);
                }
                synchronized (this) {
                    if (callbacks.stream().allMatch(CompletableFuture::isDone)) {
                        break;
                    }
                }
            }
            assertThat(pending).allMatch(CompletableFuture::isDone);
            requests.clear();
        }

        @Override
        public void close() {
            closes++;
        }
    }
}
