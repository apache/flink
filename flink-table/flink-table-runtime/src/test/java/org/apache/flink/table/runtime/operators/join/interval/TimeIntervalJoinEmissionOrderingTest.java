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

package org.apache.flink.table.runtime.operators.join.interval;

import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.typeutils.ListTypeInfo;
import org.apache.flink.api.java.typeutils.TupleTypeInfo;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.runtime.state.KeyedStateBackend;
import org.apache.flink.runtime.state.VoidNamespace;
import org.apache.flink.runtime.state.VoidNamespaceSerializer;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.co.KeyedCoProcessOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.util.KeyedTwoInputStreamOperatorTestHarness;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.keyselector.RowDataKeySelector;
import org.apache.flink.table.runtime.operators.join.FlinkJoinType;
import org.apache.flink.table.runtime.operators.join.KeyedCoProcessOperatorWithWatermarkDelay;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.utils.HandwrittenSelectorUtil;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.apache.flink.table.runtime.util.StreamRecordUtils.insertRecord;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests that unmatched outer rows are emitted before the watermark that closes their window. */
class TimeIntervalJoinEmissionOrderingTest extends TimeIntervalStreamJoinTestBase {

    private final RowDataKeySelector keySelector =
            HandwrittenSelectorUtil.getRowDataSelector(new int[] {1}, rowType.toRowFieldTypes());
    private final TypeInformation<RowData> keyType = InternalTypeInfo.ofFields();

    @ParameterizedTest
    @EnumSource(
            value = FlinkJoinType.class,
            names = {"LEFT", "FULL"})
    void testLeftRowIsPaddedAtUpperBound(FlinkJoinType joinType) throws Exception {
        RowTimeIntervalJoin join = newJoin(joinType, -2_000L, 0L);
        KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData> harness =
                createHarness(join);
        harness.open();

        harness.processElement1(insertRecord(1_000L, "k1"));
        harness.processWatermark1(new Watermark(3_001L));
        harness.processWatermark2(new Watermark(3_001L));

        assertor.assertOutputEquals(
                "Left row was emitted after its closing watermark.",
                Arrays.asList(insertRecord(1_000L, "k1", null, null), new Watermark(1_000L)),
                harness.getOutput());
        harness.close();
    }

    @ParameterizedTest
    @EnumSource(
            value = FlinkJoinType.class,
            names = {"RIGHT", "FULL"})
    void testRightRowIsPaddedAtUpperBound(FlinkJoinType joinType) throws Exception {
        RowTimeIntervalJoin join = newJoin(joinType, 0L, 2_000L);
        KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData> harness =
                createHarness(join);
        harness.open();

        harness.processElement2(insertRecord(1_000L, "k1"));
        harness.processWatermark1(new Watermark(3_001L));
        harness.processWatermark2(new Watermark(3_001L));

        assertor.assertOutputEquals(
                "Right row was emitted after its closing watermark.",
                Arrays.asList(insertRecord(null, null, 1_000L, "k1"), new Watermark(1_000L)),
                harness.getOutput());
        harness.close();
    }

    @ParameterizedTest
    @EnumSource(
            value = FlinkJoinType.class,
            names = {"LEFT", "FULL"})
    void testEarlierLeftRowMovesCleanupTimerForward(FlinkJoinType joinType) throws Exception {
        RowTimeIntervalJoin join = newJoin(joinType, -1_000L, 0L);
        KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData> harness =
                createHarness(join);
        harness.open();

        harness.processElement1(insertRecord(5_000L, "k1"));
        harness.processElement1(insertRecord(3_000L, "k1"));
        assertThat(harness.numEventTimeTimers())
                .as("Advancing cleanup must replace the previous timer")
                .isEqualTo(1);
        harness.processWatermark1(new Watermark(4_001L));
        harness.processWatermark2(new Watermark(4_001L));

        assertor.assertOutputEquals(
                "Earlier left row was emitted after its closing watermark.",
                Arrays.asList(insertRecord(3_000L, "k1", null, null), new Watermark(3_000L)),
                harness.getOutput());
        assertThat(harness.numEventTimeTimers())
                .as("The remaining later row must retain exactly one cleanup timer")
                .isEqualTo(1);

        harness.getOutput().clear();
        harness.processWatermark1(new Watermark(6_001L));
        harness.processWatermark2(new Watermark(6_001L));
        assertor.assertOutputEquals(
                "The later left row did not get a new cleanup timer.",
                Arrays.asList(insertRecord(5_000L, "k1", null, null), new Watermark(5_000L)),
                harness.getOutput());
        assertThat(harness.numEventTimeTimers()).isZero();
        harness.close();
    }

    @ParameterizedTest
    @EnumSource(
            value = FlinkJoinType.class,
            names = {"RIGHT", "FULL"})
    void testEarlierRightRowMovesCleanupTimerForward(FlinkJoinType joinType) throws Exception {
        RowTimeIntervalJoin join = newJoin(joinType, 0L, 1_000L);
        KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData> harness =
                createHarness(join);
        harness.open();

        harness.processElement2(insertRecord(5_000L, "k1"));
        harness.processElement2(insertRecord(3_000L, "k1"));
        assertThat(harness.numEventTimeTimers())
                .as("Advancing cleanup must replace the previous timer")
                .isEqualTo(1);
        harness.processWatermark1(new Watermark(4_001L));
        harness.processWatermark2(new Watermark(4_001L));

        assertor.assertOutputEquals(
                "Earlier right row was emitted after its closing watermark.",
                Arrays.asList(insertRecord(null, null, 3_000L, "k1"), new Watermark(3_000L)),
                harness.getOutput());
        assertThat(harness.numEventTimeTimers())
                .as("The remaining later row must retain exactly one cleanup timer")
                .isEqualTo(1);

        harness.getOutput().clear();
        harness.processWatermark1(new Watermark(6_001L));
        harness.processWatermark2(new Watermark(6_001L));
        assertor.assertOutputEquals(
                "The later right row did not get a new cleanup timer.",
                Arrays.asList(insertRecord(null, null, 5_000L, "k1"), new Watermark(5_000L)),
                harness.getOutput());
        assertThat(harness.numEventTimeTimers()).isZero();
        harness.close();
    }

    @ParameterizedTest
    @CsvSource({"0,0", "500,0", "0,500", "500,500"})
    void testLatenessAndCleanupIntervalDoNotHideBoundaryViolation(
            long allowedLateness, long minCleanUpInterval) throws Exception {
        RowTimeIntervalJoin join =
                newJoin(FlinkJoinType.LEFT, -2_000L, 0L, allowedLateness, minCleanUpInterval);
        KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData> harness =
                createHarness(join);
        harness.open();

        harness.processElement1(insertRecord(1_000L, "k1"));
        long deadline = 3_000L + allowedLateness;
        harness.processWatermark1(new Watermark(deadline + minCleanUpInterval + 1));
        harness.processWatermark2(new Watermark(deadline + minCleanUpInterval + 1));

        assertor.assertOutputEquals(
                "Left row was emitted after its closing watermark.",
                Arrays.asList(insertRecord(1_000L, "k1", null, null), new Watermark(1_000L)),
                harness.getOutput());
        harness.close();
    }

    @Test
    void testEarlierCleanupDeadlineAfterSnapshotRestore() throws Exception {
        KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData> harness =
                createHarness(newJoin(FlinkJoinType.LEFT, -1_000L, 0L));
        harness.open();
        harness.processElement1(insertRecord(5_000L, "k1"));
        harness.prepareSnapshotPreBarrier(0L);
        OperatorSubtaskState snapshot = harness.snapshot(0L, 0L);
        harness.close();

        harness = createHarness(newJoin(FlinkJoinType.LEFT, -1_000L, 0L));
        harness.setup();
        harness.initializeState(snapshot);
        harness.open();
        harness.processElement1(insertRecord(3_000L, "k1"));
        harness.processWatermark1(new Watermark(4_001L));
        harness.processWatermark2(new Watermark(4_001L));

        assertor.assertOutputEquals(
                "Earlier left row was emitted after its closing watermark.",
                Arrays.asList(insertRecord(3_000L, "k1", null, null), new Watermark(3_000L)),
                harness.getOutput());
        assertThat(harness.numEventTimeTimers())
                .as("The remaining later row must retain exactly one cleanup timer")
                .isEqualTo(1);

        harness.getOutput().clear();
        harness.processWatermark1(new Watermark(6_001L));
        harness.processWatermark2(new Watermark(6_001L));
        assertor.assertOutputEquals(
                "The later left row did not get a new cleanup timer.",
                Arrays.asList(insertRecord(5_000L, "k1", null, null), new Watermark(5_000L)),
                harness.getOutput());
        assertThat(harness.numEventTimeTimers()).isZero();
        harness.close();
    }

    @ParameterizedTest
    @CsvSource({"LEFT,true", "RIGHT,false", "FULL,true", "FULL,false"})
    void testLegacyOutOfOrderTimerIsRepairedAfterSnapshotRestore(
            FlinkJoinType joinType, boolean left) throws Exception {
        RowTimeIntervalJoin join = newJoin(joinType, left ? -1_000L : 0L, left ? 0L : 1_000L);
        KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData> harness =
                createHarness(join);
        harness.open();
        if (left) {
            harness.processElement1(insertRecord(5_000L, "k1"));
        } else {
            harness.processElement2(insertRecord(5_000L, "k1"));
        }

        // Simulate the legacy state shape: the older row is in the cache, but the cleanup timer
        // remains bound to the newer row. Bypass the new input path so it cannot move the timer.
        addRowDirectlyToCache(harness, left, 3_000L);
        harness.prepareSnapshotPreBarrier(0L);
        OperatorSubtaskState snapshot = harness.snapshot(0L, 0L);
        harness.close();

        join = newJoin(joinType, left ? -1_000L : 0L, left ? 0L : 1_000L);
        harness = createHarness(join);
        harness.setup();
        harness.initializeState(snapshot);
        harness.open();

        // No new input arrives after restore. The first watermark must repair the old timer.
        harness.processWatermark1(new Watermark(4_001L));
        harness.processWatermark2(new Watermark(4_001L));
        Object earlierPad =
                left
                        ? insertRecord(3_000L, "k1", null, null)
                        : insertRecord(null, null, 3_000L, "k1");
        assertor.assertOutputEquals(
                "The restored legacy timer emitted the earlier row after its closing watermark.",
                Arrays.asList(earlierPad, new Watermark(3_000L)),
                harness.getOutput());

        harness.getOutput().clear();
        harness.processWatermark1(new Watermark(6_001L));
        harness.processWatermark2(new Watermark(6_001L));
        Object laterPad =
                left
                        ? insertRecord(5_000L, "k1", null, null)
                        : insertRecord(null, null, 5_000L, "k1");
        assertor.assertOutputEquals(
                "The remaining row did not get a subsequent cleanup timer.",
                Arrays.asList(laterPad, new Watermark(5_000L)),
                harness.getOutput());
        harness.close();
    }

    @Test
    void testEarlyFireCanEmitPadBeforeTheCleanupBoundary() throws Exception {
        RowTimeIntervalJoin join =
                new RowTimeIntervalJoin(
                        FlinkJoinType.LEFT,
                        -2_000L,
                        0L,
                        0L,
                        0L,
                        rowType,
                        rowType,
                        newJoinFunction(),
                        0,
                        0,
                        1L,
                        true);
        KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData> harness =
                createHarness(join);
        harness.open();
        harness.setProcessingTime(0L);
        harness.processElement1(insertRecord(1_000L, "k1"));
        harness.setProcessingTime(1L);

        assertor.assertOutputEquals(
                "Early-fired pad is wrong.",
                Collections.singletonList(insertRecord(1_000L, "k1", null, null)),
                harness.getOutput());
        harness.close();
    }

    @Test
    void testCleanupTimerAdvancePreservesSharedEarlyFireTimer() throws Exception {
        RowTimeIntervalJoin join =
                new RowTimeIntervalJoin(
                        FlinkJoinType.LEFT,
                        -2_000L,
                        0L,
                        0L,
                        0L,
                        rowType,
                        rowType,
                        newJoinFunction(),
                        0,
                        0,
                        2_001L,
                        false);
        KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData> harness =
                createHarness(join);
        harness.open();
        // Both the cleanup and early-fire timers for row 1000 are at 3001. The earlier row moves
        // cleanup to 2001, where it must re-register the remaining row's shared timer at 3001.
        harness.processElement1(insertRecord(1_000L, "k1"));
        harness.processElement1(insertRecord(0L, "k1"));
        assertThat(harness.numEventTimeTimers()).isEqualTo(1);

        harness.processWatermark1(new Watermark(2_001L));
        harness.processWatermark2(new Watermark(2_001L));
        harness.processWatermark1(new Watermark(3_000L));
        harness.processWatermark2(new Watermark(3_000L));
        harness.processWatermark1(new Watermark(3_001L));
        harness.processWatermark2(new Watermark(3_001L));

        assertor.assertOutputEquals(
                "Advancing cleanup lost or duplicated a shared early-fire timer.",
                Arrays.asList(
                        insertRecord(0L, "k1", null, null),
                        new Watermark(0L),
                        new Watermark(999L),
                        insertRecord(1_000L, "k1", null, null),
                        new Watermark(1_000L)),
                harness.getOutput());
        assertThat(harness.numEventTimeTimers()).isZero();
        harness.close();
    }

    @Test
    void testMatchedRowDoesNotProduceAnotherPadAtTheBoundary() throws Exception {
        KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData> harness =
                createHarness(newJoin(FlinkJoinType.LEFT, -2_000L, 0L));
        harness.open();
        harness.processElement1(insertRecord(1_000L, "k1"));
        harness.processElement2(insertRecord(1_000L, "k1"));
        assertor.assertOutputEquals(
                "Matched output is wrong.",
                Collections.singletonList(insertRecord(1_000L, "k1", 1_000L, "k1")),
                harness.getOutput());
        harness.getOutput().clear();

        harness.processWatermark1(new Watermark(3_001L));
        harness.processWatermark2(new Watermark(3_001L));

        assertThat(harness.getOutput()).containsExactly(new Watermark(1_000L));
        harness.close();
    }

    @ParameterizedTest
    @EnumSource(
            value = FlinkJoinType.class,
            names = {"LEFT", "FULL"})
    void testLeftRowStillMatchesAtInclusiveUpperBoundBeforeWatermark(FlinkJoinType joinType)
            throws Exception {
        KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData> harness =
                createHarness(newJoin(joinType, -2_000L, 0L));
        harness.open();
        harness.processElement1(insertRecord(1_000L, "k1"));
        // The inclusive right upper bound of the left row is exactly 3000.
        harness.processElement2(insertRecord(3_000L, "k1"));
        harness.processWatermark1(new Watermark(3_001L));
        harness.processWatermark2(new Watermark(3_001L));

        assertor.assertOutputEquals(
                "A match at the inclusive upper bound was lost.",
                Arrays.asList(insertRecord(1_000L, "k1", 3_000L, "k1"), new Watermark(1_000L)),
                harness.getOutput());
        harness.close();
    }

    @ParameterizedTest
    @EnumSource(
            value = FlinkJoinType.class,
            names = {"RIGHT", "FULL"})
    void testRightRowStillMatchesAtInclusiveUpperBoundBeforeWatermark(FlinkJoinType joinType)
            throws Exception {
        KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData> harness =
                createHarness(newJoin(joinType, 0L, 2_000L));
        harness.open();
        harness.processElement2(insertRecord(1_000L, "k1"));
        // The inclusive left upper bound of the right row is exactly 3000.
        harness.processElement1(insertRecord(3_000L, "k1"));
        harness.processWatermark1(new Watermark(3_001L));
        harness.processWatermark2(new Watermark(3_001L));

        assertor.assertOutputEquals(
                "A match at the inclusive upper bound was lost.",
                Arrays.asList(insertRecord(3_000L, "k1", 1_000L, "k1"), new Watermark(1_000L)),
                harness.getOutput());
        harness.close();
    }

    private void addRowDirectlyToCache(
            KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData> harness,
            boolean left,
            long rowTime)
            throws Exception {
        KeyedStateBackend<RowData> backend =
                ((AbstractStreamOperator<?>) harness.getOperator()).getKeyedStateBackend();
        String stateName = left ? "IntervalJoinLeftCache" : "IntervalJoinRightCache";
        MapStateDescriptor<Long, List<Tuple2<RowData, Boolean>>> descriptor =
                new MapStateDescriptor<>(
                        stateName,
                        BasicTypeInfo.LONG_TYPE_INFO,
                        new ListTypeInfo<>(
                                new TupleTypeInfo<>(rowType, BasicTypeInfo.BOOLEAN_TYPE_INFO)));
        MapState<Long, List<Tuple2<RowData, Boolean>>> cache =
                backend.getPartitionedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, descriptor);
        cache.put(
                rowTime,
                new ArrayList<>(
                        Collections.singletonList(
                                Tuple2.of(insertRecord(rowTime, "k1").getValue(), false))));
    }

    private RowTimeIntervalJoin newJoin(
            FlinkJoinType joinType, long leftLowerBound, long leftUpperBound) {
        return newJoin(joinType, leftLowerBound, leftUpperBound, 0L, 0L);
    }

    private RowTimeIntervalJoin newJoin(
            FlinkJoinType joinType,
            long leftLowerBound,
            long leftUpperBound,
            long allowedLateness,
            long minCleanUpInterval) {
        return new RowTimeIntervalJoin(
                joinType,
                leftLowerBound,
                leftUpperBound,
                allowedLateness,
                minCleanUpInterval,
                rowType,
                rowType,
                newJoinFunction(),
                0,
                0,
                -1L,
                false);
    }

    private KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData>
            createHarness(RowTimeIntervalJoin join) throws Exception {
        KeyedCoProcessOperator<RowData, RowData, RowData, RowData> operator =
                new KeyedCoProcessOperatorWithWatermarkDelay<>(join, join.getMaxOutputDelay());
        return new KeyedTwoInputStreamOperatorTestHarness<>(
                operator, keySelector, keySelector, keyType);
    }
}
