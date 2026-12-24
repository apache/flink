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

import org.apache.flink.api.common.functions.AbstractRichFunction;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.functions.Function;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeutils.base.ListSerializer;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.runtime.state.VoidNamespace;
import org.apache.flink.runtime.state.VoidNamespaceSerializer;
import org.apache.flink.streaming.api.datastream.AsyncDataStream;
import org.apache.flink.streaming.api.functions.async.AsyncFunction;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.api.operators.async.AsyncWaitOperatorFactory;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.conversion.DataStructureConverter;
import org.apache.flink.table.data.utils.JoinedRowData;
import org.apache.flink.table.runtime.collector.ListenableCollector;
import org.apache.flink.table.runtime.generated.FilterCondition;
import org.apache.flink.table.runtime.generated.GeneratedCollectorWrapper;
import org.apache.flink.table.runtime.generated.GeneratedFunction;
import org.apache.flink.table.runtime.generated.GeneratedFunctionWrapper;
import org.apache.flink.table.runtime.generated.GeneratedResultFutureWrapper;
import org.apache.flink.table.runtime.keyselector.RowDataKeySelector;
import org.apache.flink.table.runtime.operators.join.lookup.AsyncLookupJoinRunner;
import org.apache.flink.table.runtime.operators.join.lookup.KeyedLookupJoinWrapper;
import org.apache.flink.table.runtime.operators.join.lookup.LookupJoinRunner;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.runtime.util.RowDataHarnessAssertor;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.flink.table.utils.HandwrittenSelectorUtil;
import org.apache.flink.types.RowKind;
import org.apache.flink.util.Collector;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;

import static org.apache.flink.table.data.StringData.fromString;
import static org.apache.flink.table.runtime.util.StreamRecordUtils.deleteRecord;
import static org.apache.flink.table.runtime.util.StreamRecordUtils.insertRecord;
import static org.apache.flink.table.runtime.util.StreamRecordUtils.updateAfterRecord;
import static org.apache.flink.table.runtime.util.StreamRecordUtils.updateBeforeRecord;
import static org.assertj.core.api.Assertions.assertThat;

/** Lookup result and keyed-state regression coverage independent of lineage graph construction. */
class LookupLineageStateRestoreRegressionTest {
    private static final LogicalType[] INPUT_TYPES = {new IntType(), new IntType()};
    private static final LogicalType[] RIGHT_TYPES = {new IntType(), VarCharType.STRING_TYPE};
    private static final RowDataHarnessAssertor OUTPUT =
            new RowDataHarnessAssertor(
                    new LogicalType[] {
                        new IntType(), new IntType(), new IntType(), VarCharType.STRING_TYPE
                    });

    @ParameterizedTest(name = "G2 restore, left={0}")
    @ValueSource(booleans = {false, true})
    void testG2RestoresLookupResultBeforeRetraction(boolean left) throws Exception {
        OperatorSubtaskState snapshot;
        CountingFetcher first = new CountingFetcher();
        try (KeyedOneInputStreamOperatorTestHarness<RowData, RowData, RowData> harness =
                harness(first, left)) {
            harness.open();
            harness.processElement(insertRecord(1, 10));
            OUTPUT.assertOutputEquals(
                    "initial result",
                    Collections.singletonList(insertRecord(1, 10, 10, "ten")),
                    harness.getOutput());
            assertThat(first.calls).isEqualTo(1);
            assertThat(harness.numKeyedStateEntries()).isEqualTo(1);
            assertStoredRow(harness, 10, "ten");
            snapshot = harness.snapshot(1L, 1L);
        }

        CountingFetcher restored = new CountingFetcher();
        try (KeyedOneInputStreamOperatorTestHarness<RowData, RowData, RowData> harness =
                harness(restored, left)) {
            harness.initializeState(snapshot);
            harness.open();
            assertThat(harness.numKeyedStateEntries()).isEqualTo(1);
            assertStoredRow(harness, 10, "ten");
            StreamRecord<RowData> before = updateBeforeRecord(1, 10);
            assertThat(before.getValue().getRowKind()).isEqualTo(RowKind.UPDATE_BEFORE);
            harness.processElement(before);
            // Materialization emits DELETE for retractions; it must reuse restored state.
            OUTPUT.assertOutputEquals(
                    "restored retraction",
                    Collections.singletonList(deleteRecord(1, 10, 10, "ten")),
                    harness.getOutput());
            assertThat(restored.calls).isZero();
            assertThat(harness.numKeyedStateEntries()).isZero();

            StreamRecord<RowData> after = updateAfterRecord(1, 11);
            assertThat(after.getValue().getRowKind()).isEqualTo(RowKind.UPDATE_AFTER);
            harness.processElement(after);
            OUTPUT.assertOutputEquals(
                    "post-restore changelog",
                    Arrays.asList(
                            deleteRecord(1, 10, 10, "ten"), updateAfterRecord(1, 11, 11, "eleven")),
                    harness.getOutput());
            assertThat(restored.calls).isEqualTo(1);
            assertThat(harness.numKeyedStateEntries()).isEqualTo(1);
            assertStoredRow(harness, 11, "eleven");
            List<StreamRecord<? extends RowData>> records = harness.extractOutputStreamRecords();
            assertThat(records)
                    .extracting(record -> record.getValue().getRowKind())
                    .containsExactly(RowKind.DELETE, RowKind.UPDATE_AFTER);
            RowData finalRow = records.get(1).getValue();
            assertThat(finalRow.getInt(0)).isEqualTo(1);
            assertThat(finalRow.getString(3)).isEqualTo(fromString("eleven"));
        } finally {
            snapshot.discardState();
        }
    }

    @ParameterizedTest(name = "G1 sync, left={0}")
    @ValueSource(booleans = {false, true})
    void testG1SyncResults(boolean left) throws Exception {
        CountingFetcher fetcher = new CountingFetcher();
        try (KeyedOneInputStreamOperatorTestHarness<RowData, RowData, RowData> harness =
                harness(fetcher, left)) {
            harness.open();
            harness.processElement(insertRecord(1, 1));
            harness.processElement(insertRecord(2, 2));
            harness.processElement(insertRecord(1, 1));
            OUTPUT.assertOutputEqualsSorted(
                    "G1 sync multiset", expectedG1(left), harness.getOutput());
            assertThat(fetcher.calls).isEqualTo(3);
        }
    }

    @ParameterizedTest(name = "G1 async, left={0}")
    @ValueSource(booleans = {false, true})
    void testG1AsyncResults(boolean left) throws Exception {
        CountingAsyncFetcher fetcher = new CountingAsyncFetcher();
        AsyncLookupJoinRunner runner =
                new AsyncLookupJoinRunner(
                        generated(fetcher),
                        new IdentityConverter(),
                        new GeneratedResultFutureWrapper<>(
                                new AsyncLookupJoinHarnessTest.TestingFetcherResultFuture()),
                        new GeneratedFunctionWrapper<>(new AcceptAll()),
                        new RowDataSerializer(RIGHT_TYPES),
                        left,
                        3);
        try (OneInputStreamOperatorTestHarness<RowData, RowData> harness =
                new OneInputStreamOperatorTestHarness<>(
                        new AsyncWaitOperatorFactory<>(
                                runner, 5000, 3, AsyncDataStream.OutputMode.ORDERED),
                        new RowDataSerializer(INPUT_TYPES))) {
            harness.open();
            harness.processElement(insertRecord(1, 1));
            harness.processElement(insertRecord(2, 2));
            harness.processElement(insertRecord(1, 1));
            harness.endInput();
            OUTPUT.assertOutputEqualsSorted(
                    "G1 async multiset", expectedG1(left), harness.getOutput());
            assertThat(fetcher.calls).isEqualTo(3);
        }
    }

    private static Collection<Object> expectedG1(boolean left) {
        List<Object> expected = new ArrayList<>();
        expected.add(insertRecord(1, 1, 1, "one"));
        if (left) {
            expected.add(insertRecord(2, 2, null, null));
        }
        expected.add(insertRecord(1, 1, 1, "one"));
        return expected;
    }

    private static KeyedOneInputStreamOperatorTestHarness<RowData, RowData, RowData> harness(
            CountingFetcher fetcher, boolean left) throws Exception {
        LookupJoinRunner runner =
                new LookupJoinRunner(
                        generated(fetcher),
                        new GeneratedCollectorWrapper<>(new KindPreservingCollector()),
                        new GeneratedFunctionWrapper<>(new AcceptAll()),
                        left,
                        2);
        KeyedLookupJoinWrapper wrapper =
                new KeyedLookupJoinWrapper(
                        runner, StateTtlConfig.DISABLED, new RowDataSerializer(RIGHT_TYPES), false);
        RowDataKeySelector selector =
                HandwrittenSelectorUtil.getRowDataSelector(new int[] {0}, INPUT_TYPES);
        return new KeyedOneInputStreamOperatorTestHarness<>(
                new KeyedProcessOperator<>(wrapper), selector, selector.getProducedType());
    }

    private static void assertStoredRow(
            KeyedOneInputStreamOperatorTestHarness<RowData, RowData, RowData> harness,
            int key,
            String label)
            throws Exception {
        AbstractStreamOperator<RowData> operator = harness.getOperator();
        RowDataKeySelector selector =
                HandwrittenSelectorUtil.getRowDataSelector(new int[] {0}, INPUT_TYPES);
        operator.setCurrentKey(selector.getKey(GenericRowData.of(1, key)));
        ValueState<List<RowData>> state =
                operator.getKeyedStateBackend()
                        .getPartitionedState(
                                VoidNamespace.INSTANCE,
                                VoidNamespaceSerializer.INSTANCE,
                                new ValueStateDescriptor<>(
                                        "values",
                                        new ListSerializer<>(new RowDataSerializer(RIGHT_TYPES))));
        assertThat(state.value()).hasSize(1);
        RowData row = state.value().get(0);
        assertThat(row.getInt(0)).isEqualTo(key);
        assertThat(row.getString(1)).isEqualTo(fromString(label));
        assertThat(row.getRowKind()).isEqualTo(RowKind.INSERT);
    }

    // Keep the supplied counting instance: GeneratedFunctionWrapper creates a new instance.
    private static <F extends Function> GeneratedFunction<F> generated(F function) {
        return new GeneratedFunction<F>(function.getClass().getSimpleName(), "", new Object[0]) {
            @Override
            public F newInstance(ClassLoader classLoader) {
                return function;
            }
        };
    }

    private static Collection<RowData> dimension(int key) {
        String label = key == 1 ? "one" : key == 10 ? "ten" : key == 11 ? "eleven" : null;
        return label == null
                ? Collections.emptyList()
                : Collections.singletonList(GenericRowData.of(key, fromString(label)));
    }

    private static final class CountingFetcher implements FlatMapFunction<RowData, RowData> {
        private int calls;

        @Override
        public void flatMap(RowData input, Collector<RowData> out) {
            calls++;
            dimension(input.getInt(1)).forEach(out::collect);
        }
    }

    private static final class CountingAsyncFetcher implements AsyncFunction<RowData, Object> {
        private int calls;

        @Override
        public void asyncInvoke(RowData input, ResultFuture<Object> result) {
            calls++;
            result.complete(new ArrayList<Object>(dimension(input.getInt(1))));
        }
    }

    /** Collector matching generated lookup code, including the input changelog kind. */
    public static class KindPreservingCollector extends ListenableCollector<RowData> {
        @Override
        public void collect(RowData right) {
            RowData left = (RowData) getInput();
            getCollectListener().ifPresent(listener -> listener.onCollect(right));
            JoinedRowData joined = new JoinedRowData(left, right);
            joined.setRowKind(left.getRowKind());
            outputResult(joined);
        }
    }

    /** No local filter, so every input reaches the lookup wrapper. */
    public static class AcceptAll extends AbstractRichFunction implements FilterCondition {
        @Override
        public boolean apply(Context context, RowData input) {
            return true;
        }
    }

    private static final class IdentityConverter
            implements DataStructureConverter<RowData, Object> {
        @Override
        public RowData toInternal(Object external) {
            return (RowData) external;
        }

        @Override
        public Object toExternal(RowData internal) {
            return internal;
        }

        @Override
        public boolean isIdentityConversion() {
            return true;
        }
    }
}
