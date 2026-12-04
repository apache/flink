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

package org.apache.flink.table.runtime.operators.correlate.async;

import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.TaskInfoImpl;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RuntimeContext;
import org.apache.flink.api.common.functions.util.RuntimeUDFContext;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.apache.flink.streaming.api.functions.async.AsyncFunction;
import org.apache.flink.streaming.api.functions.async.CollectionSupplier;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.conversion.DataStructureConverter;
import org.apache.flink.table.data.conversion.DataStructureConverters;
import org.apache.flink.table.data.utils.JoinedRowData;
import org.apache.flink.table.runtime.generated.GeneratedFunctionWrapper;
import org.apache.flink.table.runtime.operators.correlate.async.AsyncCorrelateRunner.NullPaddedRowData;
import org.apache.flink.table.runtime.operators.join.FlinkJoinType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.flink.table.types.utils.TypeConversions;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

import static org.apache.flink.table.runtime.operators.correlate.async.AsyncCorrelateRunner.EMPTY_OR_NULL_PADDED_RESPONSE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests {@link AsyncCorrelateRunner}. */
class AsyncCorrelateRunnerTest {

    @Test
    void testRows() throws Exception {
        TestResultFuture resultFuture = new TestResultFuture();
        RowType resultType = RowType.of(new IntType());
        AsyncCorrelateRunner runner =
                new AsyncCorrelateRunner(
                        new GeneratedFunctionWrapper<>(new ImmediateCallbackFunction()),
                        createConverter(resultType),
                        FlinkJoinType.INNER,
                        resultType);
        runner.setRuntimeContext(createRuntimeContext());
        runner.open((OpenContext) null);
        runner.asyncInvoke(GenericRowData.of(0), resultFuture);
        Collection<RowData> rows = resultFuture.getResult().get();
        assertThat(rows).containsExactly();

        resultFuture = new TestResultFuture();
        runner.asyncInvoke(GenericRowData.of(1), resultFuture);
        rows = resultFuture.getResult().get();
        assertThat(rows)
                .containsExactly(new JoinedRowData(GenericRowData.of(1), GenericRowData.of(1)));

        resultFuture = new TestResultFuture();
        runner.asyncInvoke(GenericRowData.of(2), resultFuture);
        rows = resultFuture.getResult().get();
        assertThat(rows)
                .containsExactly(
                        new JoinedRowData(GenericRowData.of(2), GenericRowData.of(10)),
                        new JoinedRowData(GenericRowData.of(2), GenericRowData.of(20)));
    }

    @Test
    void testException() throws Exception {
        TestResultFuture resultFuture = new TestResultFuture();
        RowType resultType = RowType.of(new IntType());
        AsyncCorrelateRunner runner =
                new AsyncCorrelateRunner(
                        new GeneratedFunctionWrapper<>(new ExceptionFunction()),
                        createConverter(resultType),
                        FlinkJoinType.INNER,
                        resultType);
        runner.setRuntimeContext(createRuntimeContext());
        runner.open((OpenContext) null);
        runner.asyncInvoke(GenericRowData.of(0), resultFuture);

        assertThatThrownBy(() -> resultFuture.getResult().get())
                .isInstanceOf(ExecutionException.class)
                .cause()
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("Error!!!");

        TestResultFuture otherResultFuture = new TestResultFuture();
        runner.asyncInvoke(GenericRowData.of(1), otherResultFuture);
        assertThatThrownBy(() -> otherResultFuture.getResult().get())
                .isInstanceOf(ExecutionException.class)
                .cause()
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("Other Error!");
    }

    @Test
    void testConvertsOnThreadRunningSupplier() throws Exception {
        ThreadRecordingConverter converter =
                new ThreadRecordingConverter(createConverter(RowType.of(new IntType())));
        AsyncCorrelateRunner runner =
                new AsyncCorrelateRunner(
                        new GeneratedFunctionWrapper<>(new OtherThreadCallbackFunction()),
                        converter,
                        FlinkJoinType.INNER,
                        RowType.of(new IntType()));
        runner.setRuntimeContext(createRuntimeContext());
        runner.open((OpenContext) null);

        DeferringResultFuture resultFuture = new DeferringResultFuture();
        runner.asyncInvoke(GenericRowData.of(1), resultFuture);

        CollectionSupplier<RowData> supplier = resultFuture.getSupplier().get();
        assertThat(converter.getThreads()).isEmpty();
        assertThat(supplier.get())
                .containsExactly(new JoinedRowData(GenericRowData.of(1), GenericRowData.of(1)));
        assertThat(converter.getThreads()).containsExactly(Thread.currentThread());
    }

    @Test
    void testTimeoutForwardsToFetcher() throws Exception {
        TestResultFuture resultFuture = new TestResultFuture();
        AsyncCorrelateRunner runner =
                new AsyncCorrelateRunner(
                        new GeneratedFunctionWrapper<>(new TimeoutFallbackFunction()),
                        createConverter(RowType.of(new IntType())),
                        FlinkJoinType.INNER,
                        RowType.of(new IntType()));
        runner.setRuntimeContext(createRuntimeContext());
        runner.open((OpenContext) null);

        runner.timeout(GenericRowData.of(7), resultFuture);

        Collection<RowData> rows = resultFuture.getResult().get();
        assertThat(rows)
                .containsExactly(new JoinedRowData(GenericRowData.of(7), GenericRowData.of(99)));
    }

    @Test
    void testTimeoutWithoutOverrideUsesDefaultTimeoutException() throws Exception {
        TestResultFuture resultFuture = new TestResultFuture();
        AsyncCorrelateRunner runner =
                new AsyncCorrelateRunner(
                        new GeneratedFunctionWrapper<>(new ImmediateCallbackFunction()),
                        createConverter(RowType.of(new IntType())),
                        FlinkJoinType.INNER,
                        RowType.of(new IntType()));
        runner.setRuntimeContext(createRuntimeContext());
        runner.open((OpenContext) null);

        // ImmediateCallbackFunction does not override timeout(), so the default AsyncFunction
        // implementation propagates TimeoutException to the result future.
        runner.timeout(GenericRowData.of(1), resultFuture);

        assertThatThrownBy(() -> resultFuture.getResult().get())
                .isInstanceOf(ExecutionException.class)
                .cause()
                .isInstanceOf(TimeoutException.class);
    }

    @Test
    void testTimeoutFetcherException() throws Exception {
        TestResultFuture resultFuture = new TestResultFuture();
        AsyncCorrelateRunner runner =
                new AsyncCorrelateRunner(
                        new GeneratedFunctionWrapper<>(new TimeoutThrowingFunction()),
                        createConverter(RowType.of(new IntType())),
                        FlinkJoinType.INNER,
                        RowType.of(new IntType()));
        runner.setRuntimeContext(createRuntimeContext());
        runner.open((OpenContext) null);

        runner.timeout(GenericRowData.of(1), resultFuture);

        assertThatThrownBy(() -> resultFuture.getResult().get())
                .isInstanceOf(ExecutionException.class)
                .cause()
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("timeout boom");
    }

    @Test
    void testLeftJoin() throws Exception {
        TestResultFuture resultFuture = new TestResultFuture();
        RowType resultType = RowType.of(new IntType(), new VarCharType(1000));
        AsyncCorrelateRunner runner =
                new AsyncCorrelateRunner(
                        new GeneratedFunctionWrapper<>(new ImmediateCallbackFunction()),
                        createConverter(resultType),
                        FlinkJoinType.LEFT,
                        resultType);
        runner.setRuntimeContext(createRuntimeContext());
        runner.open((OpenContext) null);
        runner.asyncInvoke(GenericRowData.ofKind(RowKind.UPDATE_BEFORE, 0), resultFuture);
        Collection<RowData> rows = resultFuture.getResult().get();
        assertThat(rows)
                .singleElement()
                .satisfies(
                        row -> {
                            assertThat(row).isInstanceOf(NullPaddedRowData.class);
                            assertThat(row.getRowKind()).isEqualTo(RowKind.UPDATE_BEFORE);
                            assertThat(row.getInt(0)).isZero();
                            assertThat(row.isNullAt(1)).isTrue();
                            assertThat(row.isNullAt(2)).isTrue();
                        });
        assertThat(EMPTY_OR_NULL_PADDED_RESPONSE).accepts(rows);
    }

    @Test
    void testRetryPredicateOnlyTreatsPaddedRowAsEmpty() {
        assertThat(EMPTY_OR_NULL_PADDED_RESPONSE.test(null)).isTrue();
        assertThat(EMPTY_OR_NULL_PADDED_RESPONSE)
                .accepts(
                        Collections.emptyList(),
                        Collections.singletonList(
                                new NullPaddedRowData(
                                        RowKind.INSERT,
                                        GenericRowData.of(0),
                                        new GenericRowData(1))))
                .rejects(
                        Collections.singletonList(
                                new JoinedRowData(GenericRowData.of(0), GenericRowData.of(1))),
                        // a function may return a row of nulls itself, which is a match
                        Collections.singletonList(
                                new JoinedRowData(
                                        GenericRowData.of(0), GenericRowData.of((Object) null))));
    }

    @Test
    void testOtherJoin() throws Exception {
        RowType resultType = RowType.of(new IntType(), new VarCharType(1000));
        assertThatThrownBy(
                        () ->
                                new AsyncCorrelateRunner(
                                        new GeneratedFunctionWrapper<>(
                                                new ImmediateCallbackFunction()),
                                        createConverter(resultType),
                                        FlinkJoinType.RIGHT,
                                        resultType))
                .hasMessageContaining("Only LEFT and INNER join types are supported");
    }

    private RuntimeContext createRuntimeContext() {
        return new RuntimeUDFContext(
                new TaskInfoImpl("", 1, 0, 1, 0),
                getClass().getClassLoader(),
                new ExecutionConfig(),
                new HashMap<>(),
                new HashMap<>(),
                UnregisteredMetricsGroup.createOperatorMetricGroup());
    }

    private DataStructureConverter<RowData, Object> createConverter(LogicalType logicalType) {
        return cast(
                DataStructureConverters.getConverter(
                        TypeConversions.fromLogicalToDataType(logicalType)));
    }

    @SuppressWarnings("unchecked")
    private DataStructureConverter<RowData, Object> cast(
            DataStructureConverter<Object, Object> converter) {
        return (DataStructureConverter<RowData, Object>) (Object) converter;
    }

    /** Test Function. */
    public static class ImmediateCallbackFunction implements AsyncFunction<RowData, Object> {
        public ImmediateCallbackFunction() {}

        @Override
        public void asyncInvoke(RowData input, ResultFuture<Object> resultFuture) throws Exception {
            List<Object> result = new ArrayList<>();
            int val = input.getInt(0);
            if (val == 1) {
                result.add(Row.of(1));
            } else if (val > 1) {
                result.add(Row.of(10));
                result.add(Row.of(20));
            }
            resultFuture.complete(result);
        }
    }

    /** Error Function. */
    public static class ExceptionFunction implements AsyncFunction<RowData, Object> {

        @Override
        public void asyncInvoke(RowData input, ResultFuture<Object> resultFuture) throws Exception {
            int val = input.getInt(0);

            if (val == 0) {
                throw new RuntimeException("Error!!!!");
            } else {
                resultFuture.completeExceptionally(new RuntimeException("Other Error!"));
            }
        }
    }

    /** Function that completes its future on a thread of its own, as async clients usually do. */
    public static class OtherThreadCallbackFunction implements AsyncFunction<RowData, Object> {

        @Override
        public void asyncInvoke(RowData input, ResultFuture<Object> resultFuture) throws Exception {
            int val = input.getInt(0);
            Thread thread =
                    new Thread(() -> resultFuture.complete(Collections.singletonList(Row.of(val))));
            thread.start();
            thread.join();
        }
    }

    /** Delegating converter that records which threads it converted on. */
    private static final class ThreadRecordingConverter
            implements DataStructureConverter<RowData, Object> {
        private static final long serialVersionUID = 1L;

        private final DataStructureConverter<RowData, Object> delegate;
        private final transient List<Thread> threads =
                Collections.synchronizedList(new ArrayList<>());

        private ThreadRecordingConverter(DataStructureConverter<RowData, Object> delegate) {
            this.delegate = delegate;
        }

        @Override
        public void open(ClassLoader classLoader) {
            delegate.open(classLoader);
        }

        @Override
        public RowData toInternal(Object external) {
            threads.add(Thread.currentThread());
            return delegate.toInternal(external);
        }

        @Override
        public Object toExternal(RowData internal) {
            return delegate.toExternal(internal);
        }

        List<Thread> getThreads() {
            return threads;
        }
    }

    /** Result future that keeps the supplier instead of running it, like the mailbox would. */
    private static final class DeferringResultFuture implements ResultFuture<RowData> {

        private final CompletableFuture<CollectionSupplier<RowData>> supplier =
                new CompletableFuture<>();

        @Override
        public void complete(Collection<RowData> result) {
            supplier.complete(() -> result);
        }

        @Override
        public void completeExceptionally(Throwable error) {
            supplier.completeExceptionally(error);
        }

        @Override
        public void complete(CollectionSupplier<RowData> supplier) {
            this.supplier.complete(supplier);
        }

        CompletableFuture<CollectionSupplier<RowData>> getSupplier() {
            return supplier;
        }
    }

    /** Function whose timeout(...) override completes the future with a fallback row. */
    public static class TimeoutFallbackFunction implements AsyncFunction<RowData, Object> {

        @Override
        public void asyncInvoke(RowData input, ResultFuture<Object> resultFuture) {
            // Never completes — the test only drives timeout() so this branch is unused.
        }

        @Override
        public void timeout(RowData input, ResultFuture<Object> resultFuture) {
            resultFuture.complete(Collections.singletonList(Row.of(99)));
        }
    }

    /** Function whose timeout(...) override throws — verifies the catch in timeout(). */
    public static class TimeoutThrowingFunction implements AsyncFunction<RowData, Object> {

        @Override
        public void asyncInvoke(RowData input, ResultFuture<Object> resultFuture) {}

        @Override
        public void timeout(RowData input, ResultFuture<Object> resultFuture) {
            throw new RuntimeException("timeout boom");
        }
    }

    /** Test result future. */
    public static final class TestResultFuture implements ResultFuture<RowData> {

        CompletableFuture<Collection<RowData>> data = new CompletableFuture<>();

        @Override
        public void complete(Collection<RowData> result) {
            data.complete(result);
        }

        @Override
        public void completeExceptionally(Throwable error) {
            data.completeExceptionally(error);
        }

        public CompletableFuture<Collection<RowData>> getResult() {
            return data;
        }

        @Override
        public void complete(CollectionSupplier<RowData> supplier) {
            try {
                data.complete(supplier.get());
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }
    }
}
