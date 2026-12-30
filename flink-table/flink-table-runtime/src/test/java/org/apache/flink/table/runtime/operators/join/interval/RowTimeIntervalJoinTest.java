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

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.streaming.api.operators.co.KeyedCoProcessOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.tasks.StreamTaskActionExecutor;
import org.apache.flink.streaming.runtime.tasks.mailbox.Mail;
import org.apache.flink.streaming.runtime.tasks.mailbox.MailboxExecutorImpl;
import org.apache.flink.streaming.util.KeyedTwoInputStreamOperatorTestHarness;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.keyselector.RowDataKeySelector;
import org.apache.flink.table.runtime.operators.join.FlinkJoinType;
import org.apache.flink.table.runtime.operators.join.KeyedCoProcessOperatorWithWatermarkDelay;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.runtime.util.RowDataHarnessAssertor;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.flink.table.utils.HandwrittenSelectorUtil;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static org.apache.flink.configuration.CheckpointingOptions.CHECKPOINTING_CONSISTENCY_MODE;
import static org.apache.flink.configuration.CheckpointingOptions.CHECKPOINTING_INTERVAL;
import static org.apache.flink.configuration.CheckpointingOptions.ENABLE_UNALIGNED;
import static org.apache.flink.configuration.CheckpointingOptions.ENABLE_UNALIGNED_INTERRUPTIBLE_TIMERS;
import static org.apache.flink.table.runtime.util.StreamRecordUtils.insertRecord;
import static org.apache.flink.table.runtime.util.StreamRecordUtils.updateAfterRecord;
import static org.apache.flink.table.runtime.util.StreamRecordUtils.updateBeforeRecord;
import static org.assertj.core.api.Assertions.assertThat;

/** Test for {@link RowTimeIntervalJoin}. */
class RowTimeIntervalJoinTest extends TimeIntervalStreamJoinTestBase {

    private int keyIdx = 1;
    private RowDataKeySelector keySelector =
            HandwrittenSelectorUtil.getRowDataSelector(
                    new int[] {keyIdx}, rowType.toRowFieldTypes());
    private TypeInformation<RowData> keyType = InternalTypeInfo.ofFields();

    @Test
    void testTerminalWatermarkIsNotDelayed() throws Exception {
        final RowTimeIntervalJoin join =
                new RowTimeIntervalJoin(
                        FlinkJoinType.INNER,
                        -10,
                        20,
                        0,
                        0,
                        rowType,
                        rowType,
                        joinFunction,
                        0,
                        0,
                        -1L,
                        false);
        try (KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData> harness =
                createTestHarness(join)) {
            harness.open();
            harness.processWatermark1(new Watermark(30));
            harness.processWatermark2(new Watermark(30));
            harness.processWatermark1(Watermark.MAX_WATERMARK);
            assertThat(harness.getOutput()).containsExactly(new Watermark(10));
            harness.processWatermark2(Watermark.MAX_WATERMARK);
            assertThat(harness.getOutput())
                    .containsExactly(new Watermark(10), Watermark.MAX_WATERMARK);
        }
    }

    /** a.rowtime >= b.rowtime - 10 and a.rowtime <= b.rowtime + 20. * */
    @Test
    void testRowTimeInnerJoinWithCommonBounds() throws Exception {
        RowTimeIntervalJoin joinProcessFunc =
                new RowTimeIntervalJoin(
                        FlinkJoinType.INNER,
                        -10,
                        20,
                        0,
                        15,
                        rowType,
                        rowType,
                        joinFunction,
                        0,
                        0,
                        -1L,
                        false);

        KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData> testHarness =
                createTestHarness(joinProcessFunc);

        testHarness.open();

        testHarness.processWatermark1(new Watermark(1));
        testHarness.processWatermark2(new Watermark(1));

        // Test late data.
        testHarness.processElement1(insertRecord(1L, "k1"));
        // Though (1L, "k1") is actually late, it will also be cached.
        assertThat(testHarness.numEventTimeTimers()).isEqualTo(1);

        testHarness.processElement1(insertRecord(2L, "k1"));
        testHarness.processElement2(insertRecord(2L, "k1"));

        assertThat(testHarness.numEventTimeTimers()).isEqualTo(2);
        assertThat(testHarness.numKeyedStateEntries()).isEqualTo(4);

        testHarness.processElement1(insertRecord(5L, "k1"));
        testHarness.processElement2(insertRecord(15L, "k1"));
        testHarness.processWatermark1(new Watermark(20));
        testHarness.processWatermark2(new Watermark(20));
        assertThat(testHarness.numKeyedStateEntries()).isEqualTo(4);

        testHarness.processElement1(insertRecord(35L, "k1"));

        // The right rows with timestamp = 2 and 5 will be removed here.
        // The left rows with timestamp = 2 and 15 will be removed here.
        testHarness.processWatermark1(new Watermark(38));
        testHarness.processWatermark2(new Watermark(38));

        testHarness.processElement1(insertRecord(40L, "k2"));
        testHarness.processElement2(insertRecord(39L, "k2"));
        assertThat(testHarness.numKeyedStateEntries()).isEqualTo(6);

        // The right row with timestamp = 35 will be removed here.
        testHarness.processWatermark1(new Watermark(61));
        testHarness.processWatermark2(new Watermark(61));
        assertThat(testHarness.numKeyedStateEntries()).isEqualTo(4);

        List<Object> expectedOutput = new ArrayList<>();
        expectedOutput.add(new Watermark(-19));
        // This result is produced by the late row (1, "k1").
        expectedOutput.add(insertRecord(1L, "k1", 2L, "k1"));
        expectedOutput.add(insertRecord(2L, "k1", 2L, "k1"));
        expectedOutput.add(insertRecord(5L, "k1", 2L, "k1"));
        expectedOutput.add(insertRecord(5L, "k1", 15L, "k1"));
        expectedOutput.add(new Watermark(0));
        expectedOutput.add(insertRecord(35L, "k1", 15L, "k1"));
        expectedOutput.add(new Watermark(18));
        expectedOutput.add(insertRecord(40L, "k2", 39L, "k2"));
        expectedOutput.add(new Watermark(41));

        assertor.assertOutputEquals("output wrong.", expectedOutput, testHarness.getOutput());
        testHarness.close();
    }

    /** a.rowtime >= b.rowtime - 10 and a.rowtime <= b.rowtime - 7. * */
    @Test
    void testRowTimeInnerJoinWithNegativeBounds() throws Exception {
        RowTimeIntervalJoin joinProcessFunc =
                new RowTimeIntervalJoin(
                        FlinkJoinType.INNER,
                        -10,
                        -7,
                        0,
                        0,
                        rowType,
                        rowType,
                        joinFunction,
                        0,
                        0,
                        -1L,
                        false);

        KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData> testHarness =
                createTestHarness(joinProcessFunc);

        testHarness.open();

        testHarness.processWatermark1(new Watermark(1));
        testHarness.processWatermark2(new Watermark(1));

        // This row will not be cached.
        testHarness.processElement2(insertRecord(2L, "k1"));
        assertThat(testHarness.numKeyedStateEntries()).isEqualTo(0);

        testHarness.processWatermark1(new Watermark(2));
        testHarness.processWatermark2(new Watermark(2));
        testHarness.processElement1(insertRecord(3L, "k1"));
        testHarness.processElement2(insertRecord(3L, "k1"));

        // Test for -10 boundary (13 - 10 = 3).
        // This row from the right stream will be cached.
        // The clean time for the left stream is 13 - 7 + 1 - 1 = 8
        testHarness.processElement2(insertRecord(13L, "k1"));

        // Test for -7 boundary (13 - 7 = 6).
        testHarness.processElement1(insertRecord(6L, "k1"));
        assertThat(testHarness.numKeyedStateEntries()).isEqualTo(4);

        // Trigger the left timer with timestamp  8.
        // The row with timestamp = 13 will be removed here (13 < 10 + 7).
        testHarness.processWatermark1(new Watermark(10));
        testHarness.processWatermark2(new Watermark(10));
        assertThat(testHarness.numKeyedStateEntries()).isEqualTo(2);

        // Clear the states.
        testHarness.processWatermark1(new Watermark(18));
        testHarness.processWatermark2(new Watermark(18));
        assertThat(testHarness.numKeyedStateEntries()).isEqualTo(0);

        List<Object> expectedOutput = new ArrayList<>();
        expectedOutput.add(new Watermark(-9));
        expectedOutput.add(new Watermark(-8));
        expectedOutput.add(insertRecord(3L, "k1", 13L, "k1"));
        expectedOutput.add(insertRecord(6L, "k1", 13L, "k1"));
        expectedOutput.add(new Watermark(0));
        expectedOutput.add(new Watermark(8));

        assertor.assertOutputEquals("output wrong.", expectedOutput, testHarness.getOutput());
        testHarness.close();
    }

    @Test
    void testRowTimeInnerJoinRealtimeCleanUp() throws Exception {
        RowTimeIntervalJoin joinProcessFunc =
                new RowTimeIntervalJoin(
                        FlinkJoinType.LEFT,
                        -5,
                        9,
                        0,
                        0,
                        rowType,
                        rowType,
                        joinFunction,
                        0,
                        0,
                        -1L,
                        false);
        KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData> testHarness =
                createTestHarness(joinProcessFunc);

        testHarness.open();

        testHarness.processElement1(insertRecord(1L, "k1"));
        testHarness.processElement2(insertRecord(1L, "k2"));
        assertThat(testHarness.numEventTimeTimers()).isEqualTo(2);
        assertThat(testHarness.numKeyedStateEntries()).isEqualTo(4);

        // The left row with timestamp = 1 will be padded and removed (7=1+5+1).
        testHarness.processWatermark1(new Watermark(7));
        testHarness.processWatermark2(new Watermark(7));
        assertThat(testHarness.numEventTimeTimers()).isEqualTo(1);
        assertThat(testHarness.numKeyedStateEntries()).isEqualTo(2);

        List<Object> expectedOutput = new ArrayList<>();
        expectedOutput.add(insertRecord(1L, "k1", null, null));
        expectedOutput.add(new Watermark(7 - 9));

        assertor.assertOutputEquals("output wrong.", expectedOutput, testHarness.getOutput());
        testHarness.close();
    }

    @Test
    void testRowTimeLeftOuterJoin() throws Exception {
        RowTimeIntervalJoin joinProcessFunc =
                new RowTimeIntervalJoin(
                        FlinkJoinType.LEFT,
                        -5,
                        9,
                        0,
                        7,
                        rowType,
                        rowType,
                        joinFunction,
                        0,
                        0,
                        -1L,
                        false);

        KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData> testHarness =
                createTestHarness(joinProcessFunc);

        testHarness.open();

        testHarness.processElement1(insertRecord(1L, "k1"));
        testHarness.processElement2(insertRecord(1L, "k2"));
        assertThat(testHarness.numEventTimeTimers()).isEqualTo(2);
        assertThat(testHarness.numKeyedStateEntries()).isEqualTo(4);

        // The left row with timestamp = 1 will be padded and removed (14=1+5+1+((5+9)/2)).
        testHarness.processWatermark1(new Watermark(14));
        testHarness.processWatermark2(new Watermark(14));
        assertThat(testHarness.numEventTimeTimers()).isEqualTo(1);
        assertThat(testHarness.numKeyedStateEntries()).isEqualTo(2);

        // The right row with timestamp = 1 will be removed (18=1+9+1+((5+9)/2)).
        testHarness.processWatermark1(new Watermark(18));
        testHarness.processWatermark2(new Watermark(18));
        assertThat(testHarness.numEventTimeTimers()).isEqualTo(0);
        assertThat(testHarness.numKeyedStateEntries()).isEqualTo(0);

        testHarness.processElement1(insertRecord(2L, "k1"));
        testHarness.processElement2(insertRecord(2L, "k2"));
        // The late rows with timestamp = 2 will not be cached, but a null padding result for the
        // left
        // row will be emitted.
        assertThat(testHarness.numKeyedStateEntries()).isEqualTo(0);
        assertThat(testHarness.numEventTimeTimers()).isEqualTo(0);

        // Make sure the common (inner) join can be performed.
        testHarness.processElement1(insertRecord(19L, "k1"));
        testHarness.processElement1(insertRecord(20L, "k1"));
        testHarness.processElement2(insertRecord(26L, "k1"));
        testHarness.processElement2(insertRecord(25L, "k1"));
        testHarness.processElement1(insertRecord(21L, "k1"));
        testHarness.processElement2(insertRecord(39L, "k2"));
        testHarness.processElement2(insertRecord(40L, "k2"));
        testHarness.processElement1(insertRecord(50L, "k2"));
        testHarness.processElement1(insertRecord(49L, "k2"));
        testHarness.processElement2(insertRecord(41L, "k2"));
        testHarness.processWatermark1(new Watermark(100));
        testHarness.processWatermark2(new Watermark(100));

        List<Object> expectedOutput = new ArrayList<>();
        // The timestamp 14 is set with the triggered timer.
        expectedOutput.add(insertRecord(1L, "k1", null, null));
        expectedOutput.add(new Watermark(5));
        expectedOutput.add(new Watermark(9));
        expectedOutput.add(insertRecord(2L, "k1", null, null));
        expectedOutput.add(insertRecord(20L, "k1", 25L, "k1"));
        expectedOutput.add(insertRecord(21L, "k1", 25L, "k1"));
        expectedOutput.add(insertRecord(21L, "k1", 26L, "k1"));
        expectedOutput.add(insertRecord(49L, "k2", 40L, "k2"));
        expectedOutput.add(insertRecord(49L, "k2", 41L, "k2"));
        expectedOutput.add(insertRecord(50L, "k2", 41L, "k2"));
        // The timestamp 32 is set with the triggered timer.
        expectedOutput.add(insertRecord(19L, "k1", null, null));
        expectedOutput.add(new Watermark(91));

        assertor.assertOutputEquals("output wrong.", expectedOutput, testHarness.getOutput());
        testHarness.close();
    }

    @Test
    void testRowTimeRightOuterJoin() throws Exception {
        RowTimeIntervalJoin joinProcessFunc =
                new RowTimeIntervalJoin(
                        FlinkJoinType.RIGHT,
                        -5,
                        9,
                        0,
                        7,
                        rowType,
                        rowType,
                        joinFunction,
                        0,
                        0,
                        -1L,
                        false);

        KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData> testHarness =
                createTestHarness(joinProcessFunc);

        testHarness.open();

        testHarness.processElement1(insertRecord(1L, "k1"));
        testHarness.processElement2(insertRecord(1L, "k2"));
        assertThat(testHarness.numEventTimeTimers()).isEqualTo(2);
        assertThat(testHarness.numKeyedStateEntries()).isEqualTo(4);

        // The left row with timestamp = 1 will be removed (14=1+5+1+((5+9)/2)).
        testHarness.processWatermark1(new Watermark(14));
        testHarness.processWatermark2(new Watermark(14));
        assertThat(testHarness.numEventTimeTimers()).isEqualTo(1);
        assertThat(testHarness.numKeyedStateEntries()).isEqualTo(2);

        // The right row with timestamp = 1 will be padded and removed (18=1+9+1+((5+9)/2)).
        testHarness.processWatermark1(new Watermark(18));
        testHarness.processWatermark2(new Watermark(18));
        assertThat(testHarness.numEventTimeTimers()).isEqualTo(0);
        assertThat(testHarness.numKeyedStateEntries()).isEqualTo(0);

        testHarness.processElement1(insertRecord(2L, "k1"));
        testHarness.processElement2(insertRecord(2L, "k2"));
        // The late rows with timestamp = 2 will not be cached, but a null padding result for the
        // right
        // row will be emitted.
        assertThat(testHarness.numKeyedStateEntries()).isEqualTo(0);
        assertThat(testHarness.numEventTimeTimers()).isEqualTo(0);

        // Make sure the common (inner) join can be performed.
        testHarness.processElement1(insertRecord(19L, "k1"));
        testHarness.processElement1(insertRecord(20L, "k1"));
        testHarness.processElement2(insertRecord(26L, "k1"));
        testHarness.processElement2(insertRecord(25L, "k1"));
        testHarness.processElement1(insertRecord(21L, "k1"));
        testHarness.processElement2(insertRecord(39L, "k2"));
        testHarness.processElement2(insertRecord(40L, "k2"));
        testHarness.processElement1(insertRecord(50L, "k2"));
        testHarness.processElement1(insertRecord(49L, "k2"));
        testHarness.processElement2(insertRecord(41L, "k2"));
        testHarness.processWatermark1(new Watermark(100));
        testHarness.processWatermark2(new Watermark(100));

        List<Object> expectedOutput = new ArrayList<>();
        expectedOutput.add(new Watermark(5));
        // The timestamp 18 is set with the triggered timer.
        expectedOutput.add(insertRecord(null, null, 1L, "k2"));
        expectedOutput.add(new Watermark(9));
        expectedOutput.add(insertRecord(null, null, 2L, "k2"));
        expectedOutput.add(insertRecord(20L, "k1", 25L, "k1"));
        expectedOutput.add(insertRecord(21L, "k1", 25L, "k1"));
        expectedOutput.add(insertRecord(21L, "k1", 26L, "k1"));
        expectedOutput.add(insertRecord(49L, "k2", 40L, "k2"));
        expectedOutput.add(insertRecord(49L, "k2", 41L, "k2"));
        expectedOutput.add(insertRecord(50L, "k2", 41L, "k2"));
        // The timestamp 56 is set with the triggered timer.
        expectedOutput.add(insertRecord(null, null, 39L, "k2"));
        expectedOutput.add(new Watermark(91));

        assertor.assertOutputEquals("output wrong.", expectedOutput, testHarness.getOutput());
        testHarness.close();
    }

    /** a.rowtime >= b.rowtime - 5 and a.rowtime <= b.rowtime + 9. * */
    @Test
    void testRowTimeFullOuterJoin() throws Exception {
        RowTimeIntervalJoin joinProcessFunc =
                new RowTimeIntervalJoin(
                        FlinkJoinType.FULL,
                        -5,
                        9,
                        0,
                        7,
                        rowType,
                        rowType,
                        joinFunction,
                        0,
                        0,
                        -1L,
                        false);

        KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData> testHarness =
                createTestHarness(joinProcessFunc);

        testHarness.open();

        testHarness.processElement1(insertRecord(1L, "k1"));
        testHarness.processElement2(insertRecord(1L, "k2"));
        assertThat(testHarness.numEventTimeTimers()).isEqualTo(2);
        assertThat(testHarness.numKeyedStateEntries()).isEqualTo(4);

        // The left row with timestamp = 1 will be padded and removed (14=1+5+1+((5+9)/2)).
        testHarness.processWatermark1(new Watermark(14));
        testHarness.processWatermark2(new Watermark(14));
        assertThat(testHarness.numEventTimeTimers()).isEqualTo(1);
        assertThat(testHarness.numKeyedStateEntries()).isEqualTo(2);

        // The right row with timestamp = 1 will be padded and removed (18=1+9+1+((5+9)/2)).
        testHarness.processWatermark1(new Watermark(18));
        testHarness.processWatermark2(new Watermark(18));
        assertThat(testHarness.numEventTimeTimers()).isEqualTo(0);
        assertThat(testHarness.numKeyedStateEntries()).isEqualTo(0);

        testHarness.processElement1(insertRecord(2L, "k1"));
        testHarness.processElement2(insertRecord(2L, "k2"));
        // The late rows with timestamp = 2 will not be cached, but a null padding result for the
        // right
        // row will be emitted.
        assertThat(testHarness.numKeyedStateEntries()).isEqualTo(0);
        assertThat(testHarness.numEventTimeTimers()).isEqualTo(0);

        // Make sure the common (inner) join can be performed.
        testHarness.processElement1(insertRecord(19L, "k1"));
        testHarness.processElement1(insertRecord(20L, "k1"));
        testHarness.processElement2(insertRecord(26L, "k1"));
        testHarness.processElement2(insertRecord(25L, "k1"));
        testHarness.processElement1(insertRecord(21L, "k1"));

        testHarness.processElement2(insertRecord(39L, "k2"));
        testHarness.processElement2(insertRecord(40L, "k2"));
        testHarness.processElement1(insertRecord(50L, "k2"));
        testHarness.processElement1(insertRecord(49L, "k2"));
        testHarness.processElement2(insertRecord(41L, "k2"));
        testHarness.processWatermark1(new Watermark(100));
        testHarness.processWatermark2(new Watermark(100));

        List<Object> expectedOutput = new ArrayList<>();
        // The timestamp 14 is set with the triggered timer.
        expectedOutput.add(insertRecord(1L, "k1", null, null));
        expectedOutput.add(new Watermark(5));
        // The timestamp 18 is set with the triggered timer.
        expectedOutput.add(insertRecord(null, null, 1L, "k2"));
        expectedOutput.add(new Watermark(9));
        expectedOutput.add(insertRecord(2L, "k1", null, null));
        expectedOutput.add(insertRecord(null, null, 2L, "k2"));
        expectedOutput.add(insertRecord(20L, "k1", 25L, "k1"));
        expectedOutput.add(insertRecord(21L, "k1", 25L, "k1"));
        expectedOutput.add(insertRecord(21L, "k1", 26L, "k1"));
        expectedOutput.add(insertRecord(49L, "k2", 40L, "k2"));
        expectedOutput.add(insertRecord(49L, "k2", 41L, "k2"));
        expectedOutput.add(insertRecord(50L, "k2", 41L, "k2"));
        // The timestamp 32 is set with the triggered timer.
        expectedOutput.add(insertRecord(19L, "k1", null, null));
        // The timestamp 56 is set with the triggered timer.
        expectedOutput.add(insertRecord(null, null, 39L, "k2"));
        expectedOutput.add(new Watermark(91));

        assertor.assertOutputEquals("output wrong.", expectedOutput, testHarness.getOutput());
        testHarness.close();
    }

    @Test
    void testDoesNotCacheRowsThatCanNeverMatch() throws Exception {
        // Only rows of an outer input are cached, to pad them with nulls when their window closes
        assertNullKeyRows(FlinkJoinType.INNER, 0);
        assertNullKeyRows(FlinkJoinType.LEFT, 2, insertRecord(1L, null, null, null));
        assertNullKeyRows(FlinkJoinType.RIGHT, 2, insertRecord(null, null, 1L, null));
        assertNullKeyRows(
                FlinkJoinType.FULL,
                4,
                insertRecord(1L, null, null, null),
                insertRecord(null, null, 1L, null));
    }

    /**
     * Processes a row with a null key on each input and checks the number of state entries and the
     * output once the windows of the rows have closed.
     */
    private void assertNullKeyRows(
            FlinkJoinType joinType, int expectedStateEntries, Object... expectedRows)
            throws Exception {
        RowTimeIntervalJoin joinProcessFunc =
                new RowTimeIntervalJoin(
                        joinType,
                        -5,
                        9,
                        0,
                        7,
                        rowType,
                        rowType,
                        newJoinFunction(),
                        0,
                        0,
                        -1L,
                        false);
        KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData> testHarness =
                createTestHarness(joinProcessFunc);
        testHarness.open();

        testHarness.processElement1(insertRecord(1L, null));
        testHarness.processElement2(insertRecord(1L, null));
        assertThat(testHarness.numKeyedStateEntries())
                .as("state entries for %s", joinType)
                .isEqualTo(expectedStateEntries);

        testHarness.processWatermark1(new Watermark(100));
        testHarness.processWatermark2(new Watermark(100));

        List<Object> expectedOutput = new ArrayList<>(List.of(expectedRows));
        expectedOutput.add(new Watermark(91));
        assertor.assertOutputEqualsSorted(
                "output wrong for " + joinType, expectedOutput, testHarness.getOutput());
        assertThat(testHarness.numKeyedStateEntries()).isZero();
        testHarness.close();
    }

    @Test
    void testCachesRowsWithNullSafeKeys() throws Exception {
        // A null key can match if it is compared null-safely, as with IS NOT DISTINCT FROM
        RowTimeIntervalJoin joinProcessFunc =
                new RowTimeIntervalJoin(
                        FlinkJoinType.INNER,
                        -5,
                        9,
                        0,
                        7,
                        rowType,
                        rowType,
                        newJoinFunction(new boolean[] {false}),
                        0,
                        0,
                        -1L,
                        false);
        KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData> testHarness =
                createTestHarness(joinProcessFunc);
        testHarness.open();

        testHarness.processElement1(insertRecord(1L, null));
        testHarness.processElement2(insertRecord(1L, null));
        assertThat(testHarness.numKeyedStateEntries()).isEqualTo(4);

        testHarness.processWatermark1(new Watermark(100));
        testHarness.processWatermark2(new Watermark(100));

        List<Object> expectedOutput = new ArrayList<>();
        expectedOutput.add(insertRecord(1L, null, 1L, null));
        expectedOutput.add(new Watermark(91));
        assertor.assertOutputEqualsSorted("output wrong.", expectedOutput, testHarness.getOutput());
        testHarness.close();
    }

    @Test
    void testCachesRowsWithNullsOnlyInNullSafeKeyFields() throws Exception {
        // The key (a, b) compares a with = and b with IS NOT DISTINCT FROM
        final InternalTypeInfo<RowData> compositeKeyRowType =
                InternalTypeInfo.ofFields(
                        new BigIntType(), VarCharType.STRING_TYPE, VarCharType.STRING_TYPE);
        final RowDataKeySelector compositeKeySelector =
                HandwrittenSelectorUtil.getRowDataSelector(
                        new int[] {1, 2}, compositeKeyRowType.toRowFieldTypes());
        final RowTimeIntervalJoin joinProcessFunc =
                new RowTimeIntervalJoin(
                        FlinkJoinType.INNER,
                        -5,
                        9,
                        0,
                        7,
                        compositeKeyRowType,
                        compositeKeyRowType,
                        newJoinFunction(new boolean[] {true, false}),
                        0,
                        0,
                        -1L,
                        false);
        final KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData>
                testHarness =
                        new KeyedTwoInputStreamOperatorTestHarness<>(
                                new KeyedCoProcessOperatorWithWatermarkDelay<>(
                                        joinProcessFunc, joinProcessFunc.getMaxOutputDelay()),
                                compositeKeySelector,
                                compositeKeySelector,
                                keyType);
        testHarness.open();

        testHarness.processElement1(insertRecord(1L, null, "x"));
        testHarness.processElement2(insertRecord(1L, null, "x"));
        assertThat(testHarness.numKeyedStateEntries()).isZero();

        testHarness.processElement1(insertRecord(1L, "a", null));
        testHarness.processElement2(insertRecord(1L, "a", null));
        assertThat(testHarness.numKeyedStateEntries()).isEqualTo(4);

        testHarness.processWatermark1(new Watermark(100));
        testHarness.processWatermark2(new Watermark(100));

        final RowDataHarnessAssertor compositeKeyAssertor =
                new RowDataHarnessAssertor(
                        new LogicalType[] {
                            new BigIntType(),
                            VarCharType.STRING_TYPE,
                            VarCharType.STRING_TYPE,
                            new BigIntType(),
                            VarCharType.STRING_TYPE,
                            VarCharType.STRING_TYPE
                        });
        List<Object> expectedOutput = new ArrayList<>();
        expectedOutput.add(insertRecord(1L, "a", null, 1L, "a", null));
        expectedOutput.add(new Watermark(91));
        compositeKeyAssertor.assertOutputEqualsSorted(
                "output wrong.", expectedOutput, testHarness.getOutput());
        testHarness.close();
    }

    @Test
    public void testInterruptibleTimers() throws Exception {
        final boolean[] isMailProcessed = new boolean[1]; // e.g. checkpoint mail

        int allowedLateness = 1;
        int leftUpperBound = 1;
        RowTimeIntervalJoin joinProcessFunc =
                new RowTimeIntervalJoin(
                        FlinkJoinType.FULL,
                        -1,
                        leftUpperBound,
                        allowedLateness,
                        0,
                        rowType,
                        rowType,
                        joinFunction,
                        0,
                        0,
                        -1L,
                        false);

        KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData> testHarness =
                createTestHarness(joinProcessFunc);
        testHarness
                .getEnvironment()
                .getJobConfiguration()
                .set(ENABLE_UNALIGNED_INTERRUPTIBLE_TIMERS, true)
                .set(CHECKPOINTING_INTERVAL, Duration.ofMillis(10)) // just enable checkpointing
                .set(ENABLE_UNALIGNED, true)
                .set(CHECKPOINTING_CONSISTENCY_MODE, CheckpointingMode.EXACTLY_ONCE);

        final int operatorMailPriority = 123;
        testHarness
                .getOperator()
                .setMailboxExecutor(
                        new MailboxExecutorImpl(
                                testHarness.getTaskMailbox(),
                                operatorMailPriority,
                                StreamTaskActionExecutor.IMMEDIATE));

        testHarness.open();

        testHarness.processElement1(insertRecord(5L, "k1"));
        testHarness.processElement2(insertRecord(6L, "k2"));
        testHarness.processElement1(insertRecord(7L, "k3"));
        testHarness.processElement2(insertRecord(8L, "k4"));

        testHarness
                .getTaskMailbox()
                .put(new Mail(() -> isMailProcessed[0] = true, operatorMailPriority, "%s", "test"));

        final int timersBeforeWatermark = testHarness.numEventTimeTimers();
        assertThat(timersBeforeWatermark).isPositive();

        final int endTime = 99; // should trigger emission of all elements
        testHarness.processWatermark1(new Watermark(endTime));
        testHarness.processWatermark2(new Watermark(endTime));

        final int timersAfterWatermark = testHarness.numEventTimeTimers();
        assertThat(timersAfterWatermark)
                .as("On watermark, some timers should be processed, some should be postponed")
                .isLessThan(timersBeforeWatermark)
                .isNotZero();

        testHarness.getTaskMailbox().take(operatorMailPriority).run();
        assertThat(isMailProcessed[0]).as("The mail should be processed").isTrue();
        assertThat(testHarness.numEventTimeTimers())
                .as("The number of timers shouldn't change after the 1st mail")
                .isEqualTo(timersAfterWatermark);

        // process the remaining timers
        for (Mail mail : testHarness.getTaskMailbox().drain()) {
            mail.run();
        }
        assertThat(testHarness.numEventTimeTimers())
                .as("Eventually, all timers should be processed")
                .isZero();

        final List<Object> expectedOutput = new ArrayList<>();
        expectedOutput.add(insertRecord(5L, "k1", null, null));
        // Intermediate watermark surfacing progress after firing the first timer, before the
        // drain is interrupted by the test's injected mail.
        expectedOutput.add(new Watermark(5));
        expectedOutput.add(insertRecord(null, null, 6L, "k2"));
        expectedOutput.add(insertRecord(7L, "k3", null, null));
        expectedOutput.add(insertRecord(null, null, 8L, "k4"));
        expectedOutput.add(new Watermark(endTime - allowedLateness - leftUpperBound));
        assertor.assertOutputEquals("Wrong output", expectedOutput, testHarness.getOutput());

        testHarness.close();
    }

    /** Early fire: an unmatched left outer row is speculatively padded once the delay elapses. */
    @Test
    void testRowTimeLeftOuterEarlyFire() throws Exception {
        RowTimeIntervalJoin joinProcessFunc =
                new RowTimeIntervalJoin(
                        FlinkJoinType.LEFT,
                        -5,
                        9,
                        0,
                        0,
                        rowType,
                        rowType,
                        joinFunction,
                        0,
                        0,
                        3L,
                        false);
        KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData> testHarness =
                createTestHarness(joinProcessFunc);
        testHarness.open();

        testHarness.processElement1(insertRecord(10L, "k1"));
        // One cleanup timer plus one early-fire timer at 10 + 3 = 13.
        assertThat(testHarness.numEventTimeTimers()).isEqualTo(2);

        // Cross the early-fire time but not the cleanup time (16): the speculative pad is emitted.
        testHarness.processWatermark1(new Watermark(13));
        testHarness.processWatermark2(new Watermark(13));

        // Cross the cleanup time: the already-fired row must not be padded again.
        testHarness.processWatermark1(new Watermark(20));
        testHarness.processWatermark2(new Watermark(20));

        List<Object> expectedOutput = new ArrayList<>();
        expectedOutput.add(insertRecord(10L, "k1", null, null));
        expectedOutput.add(new Watermark(13 - 9));
        expectedOutput.add(new Watermark(20 - 9));
        assertor.assertOutputEquals("output wrong.", expectedOutput, testHarness.getOutput());
        testHarness.close();
    }

    /** Early fire then a match: the speculative pad is retracted and replaced by the joined row. */
    @Test
    void testRowTimeLeftOuterEarlyFireThenMatch() throws Exception {
        RowTimeIntervalJoin joinProcessFunc =
                new RowTimeIntervalJoin(
                        FlinkJoinType.LEFT,
                        -5,
                        9,
                        0,
                        0,
                        rowType,
                        rowType,
                        joinFunction,
                        0,
                        0,
                        3L,
                        false);
        KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData> testHarness =
                createTestHarness(joinProcessFunc);
        testHarness.open();

        testHarness.processElement1(insertRecord(10L, "k1"));
        testHarness.processWatermark1(new Watermark(13));
        testHarness.processWatermark2(new Watermark(13));

        // A right row arrives in window (10 in [12 - 5, 12 + 9]) and matches the early-fired left
        // row.
        testHarness.processElement2(insertRecord(12L, "k1"));

        // Cross cleanup: no further pad, the row already matched.
        testHarness.processWatermark1(new Watermark(30));
        testHarness.processWatermark2(new Watermark(30));

        List<Object> expectedOutput = new ArrayList<>();
        expectedOutput.add(insertRecord(10L, "k1", null, null));
        expectedOutput.add(new Watermark(13 - 9));
        expectedOutput.add(updateBeforeRecord(10L, "k1", null, null));
        expectedOutput.add(updateAfterRecord(10L, "k1", 12L, "k1"));
        expectedOutput.add(new Watermark(30 - 9));
        assertor.assertOutputEquals("output wrong.", expectedOutput, testHarness.getOutput());
        testHarness.close();
    }

    /** Symmetric retraction for a right outer join. */
    @Test
    void testRowTimeRightOuterEarlyFireThenMatch() throws Exception {
        RowTimeIntervalJoin joinProcessFunc =
                new RowTimeIntervalJoin(
                        FlinkJoinType.RIGHT,
                        -5,
                        9,
                        0,
                        0,
                        rowType,
                        rowType,
                        joinFunction,
                        0,
                        0,
                        3L,
                        false);
        KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData> testHarness =
                createTestHarness(joinProcessFunc);
        testHarness.open();

        testHarness.processElement2(insertRecord(10L, "k1"));
        testHarness.processWatermark1(new Watermark(13));
        testHarness.processWatermark2(new Watermark(13));

        // A left row in window matches the early-fired right row.
        testHarness.processElement1(insertRecord(12L, "k1"));

        testHarness.processWatermark1(new Watermark(30));
        testHarness.processWatermark2(new Watermark(30));

        List<Object> expectedOutput = new ArrayList<>();
        expectedOutput.add(insertRecord(null, null, 10L, "k1"));
        expectedOutput.add(new Watermark(13 - 9));
        expectedOutput.add(updateBeforeRecord(null, null, 10L, "k1"));
        expectedOutput.add(updateAfterRecord(12L, "k1", 10L, "k1"));
        expectedOutput.add(new Watermark(30 - 9));
        assertor.assertOutputEquals("output wrong.", expectedOutput, testHarness.getOutput());
        testHarness.close();
    }

    /** Full outer: both sides early-fire and both are retracted once their match arrives. */
    @Test
    void testRowTimeFullOuterEarlyFireOneMatches() throws Exception {
        RowTimeIntervalJoin joinProcessFunc =
                new RowTimeIntervalJoin(
                        FlinkJoinType.FULL,
                        -5,
                        9,
                        0,
                        0,
                        rowType,
                        rowType,
                        joinFunction,
                        0,
                        0,
                        3L,
                        false);
        KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData> testHarness =
                createTestHarness(joinProcessFunc);
        testHarness.open();

        // Left row at 10 and right row at 40, each matched later by a row from the other side.
        testHarness.processElement1(insertRecord(10L, "k1"));
        testHarness.processElement2(insertRecord(40L, "k1"));
        testHarness.processWatermark1(new Watermark(13));
        testHarness.processWatermark2(new Watermark(13));

        // Match the left row.
        testHarness.processElement2(insertRecord(12L, "k1"));

        // Fire the right row's early-fire timer (43).
        testHarness.processWatermark1(new Watermark(43));
        testHarness.processWatermark2(new Watermark(43));

        // A left row in window (40 in [45 - 9, 45 + 5]) matches the early-fired right row.
        testHarness.processElement1(insertRecord(45L, "k1"));

        // Close everything.
        testHarness.processWatermark1(new Watermark(60));
        testHarness.processWatermark2(new Watermark(60));

        List<Object> expectedOutput = new ArrayList<>();
        expectedOutput.add(insertRecord(10L, "k1", null, null));
        expectedOutput.add(new Watermark(13 - 9));
        expectedOutput.add(updateBeforeRecord(10L, "k1", null, null));
        expectedOutput.add(updateAfterRecord(10L, "k1", 12L, "k1"));
        expectedOutput.add(insertRecord(null, null, 40L, "k1"));
        expectedOutput.add(new Watermark(43 - 9));
        expectedOutput.add(updateBeforeRecord(null, null, 40L, "k1"));
        expectedOutput.add(updateAfterRecord(45L, "k1", 40L, "k1"));
        expectedOutput.add(new Watermark(60 - 9));
        assertor.assertOutputEquals("output wrong.", expectedOutput, testHarness.getOutput());
        testHarness.close();
    }

    /** With early fire disabled the operator output is identical to a plain interval join. */
    @Test
    void testRowTimeInnerJoinIgnoresEarlyFire() throws Exception {
        RowTimeIntervalJoin joinProcessFunc =
                new RowTimeIntervalJoin(
                        FlinkJoinType.INNER,
                        -5,
                        9,
                        0,
                        0,
                        rowType,
                        rowType,
                        joinFunction,
                        0,
                        0,
                        3L,
                        false);
        KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData> testHarness =
                createTestHarness(joinProcessFunc);
        testHarness.open();

        testHarness.processElement1(insertRecord(10L, "k1"));
        // No early-fire timer for an inner join: only the cleanup timer is registered.
        assertThat(testHarness.numEventTimeTimers()).isEqualTo(1);

        testHarness.processWatermark1(new Watermark(13));
        testHarness.processWatermark2(new Watermark(13));
        testHarness.processWatermark1(new Watermark(30));
        testHarness.processWatermark2(new Watermark(30));

        List<Object> expectedOutput = new ArrayList<>();
        expectedOutput.add(new Watermark(13 - 9));
        expectedOutput.add(new Watermark(30 - 9));
        assertor.assertOutputEquals("output wrong.", expectedOutput, testHarness.getOutput());
        testHarness.close();
    }

    /** Delay larger than the window span still pads an unmatched row exactly once. */
    @Test
    void testRowTimeLeftOuterEarlyFireDelayExceedsSpan() throws Exception {
        // Window span is 5 + 9 = 14; the delay exceeds it so cleanup may reach the row first.
        RowTimeIntervalJoin joinProcessFunc =
                new RowTimeIntervalJoin(
                        FlinkJoinType.LEFT,
                        -5,
                        9,
                        0,
                        0,
                        rowType,
                        rowType,
                        joinFunction,
                        0,
                        0,
                        20L,
                        false);
        KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData> testHarness =
                createTestHarness(joinProcessFunc);
        testHarness.open();

        testHarness.processElement1(insertRecord(10L, "k1"));
        // Cleanup at 16, early fire at 30: advancing past both must still emit a single pad.
        testHarness.processWatermark1(new Watermark(35));
        testHarness.processWatermark2(new Watermark(35));

        List<Object> expectedOutput = new ArrayList<>();
        expectedOutput.add(insertRecord(10L, "k1", null, null));
        expectedOutput.add(new Watermark(35 - 9));
        assertor.assertOutputEquals("output wrong.", expectedOutput, testHarness.getOutput());
        testHarness.close();
    }

    /** A normal pad emitted after a retraction must be an insert, not a leaked update-before. */
    @Test
    void testRowTimeEarlyFireRowKindIsolation() throws Exception {
        RowTimeIntervalJoin joinProcessFunc =
                new RowTimeIntervalJoin(
                        FlinkJoinType.LEFT,
                        -5,
                        9,
                        0,
                        0,
                        rowType,
                        rowType,
                        joinFunction,
                        0,
                        0,
                        3L,
                        false);
        KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData> testHarness =
                createTestHarness(joinProcessFunc);
        testHarness.open();

        // Row A early-fires then matches, producing a retraction that leaves the reused pad row at
        // UPDATE_BEFORE.
        testHarness.processElement1(insertRecord(10L, "k1"));
        testHarness.processWatermark1(new Watermark(13));
        testHarness.processWatermark2(new Watermark(13));
        testHarness.processElement2(insertRecord(12L, "k1"));

        // Row B early-fires and never matches; its window-close pad must be an insert.
        testHarness.processElement1(insertRecord(40L, "k2"));
        testHarness.processWatermark1(new Watermark(60));
        testHarness.processWatermark2(new Watermark(60));

        List<Object> expectedOutput = new ArrayList<>();
        expectedOutput.add(insertRecord(10L, "k1", null, null));
        expectedOutput.add(new Watermark(13 - 9));
        expectedOutput.add(updateBeforeRecord(10L, "k1", null, null));
        expectedOutput.add(updateAfterRecord(10L, "k1", 12L, "k1"));
        expectedOutput.add(insertRecord(40L, "k2", null, null));
        expectedOutput.add(new Watermark(60 - 9));
        assertor.assertOutputEquals("output wrong.", expectedOutput, testHarness.getOutput());
        testHarness.close();
    }

    /** Multiple matches of an early-fired row produce exactly one retraction. */
    @Test
    void testRowTimeLeftOuterEarlyFireMultiMatch() throws Exception {
        RowTimeIntervalJoin joinProcessFunc =
                new RowTimeIntervalJoin(
                        FlinkJoinType.LEFT,
                        -5,
                        9,
                        0,
                        0,
                        rowType,
                        rowType,
                        joinFunction,
                        0,
                        0,
                        3L,
                        false);
        KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData> testHarness =
                createTestHarness(joinProcessFunc);
        testHarness.open();

        testHarness.processElement1(insertRecord(10L, "k1"));
        testHarness.processWatermark1(new Watermark(13));
        testHarness.processWatermark2(new Watermark(13));

        // First match: corrected via -U/+U.
        testHarness.processElement2(insertRecord(12L, "k1"));
        // Second match of the same left row: an ordinary insert, no second retraction.
        testHarness.processElement2(insertRecord(14L, "k1"));

        testHarness.processWatermark1(new Watermark(30));
        testHarness.processWatermark2(new Watermark(30));

        List<Object> expectedOutput = new ArrayList<>();
        expectedOutput.add(insertRecord(10L, "k1", null, null));
        expectedOutput.add(new Watermark(13 - 9));
        expectedOutput.add(updateBeforeRecord(10L, "k1", null, null));
        expectedOutput.add(updateAfterRecord(10L, "k1", 12L, "k1"));
        expectedOutput.add(insertRecord(10L, "k1", 14L, "k1"));
        expectedOutput.add(new Watermark(30 - 9));
        assertor.assertOutputEquals("output wrong.", expectedOutput, testHarness.getOutput());
        testHarness.close();
    }

    /**
     * Cross-domain early fire: an event-time interval join firing speculative pads on the wall
     * clock. The early-fire timer is a processing-time timer while cleanup stays an event-time
     * timer, so the pad fires on a processing-time advance with the watermark unchanged.
     */
    @Test
    void testRowTimeCrossDomainEarlyFireOnWallClock() throws Exception {
        RowTimeIntervalJoin joinProcessFunc =
                new RowTimeIntervalJoin(
                        FlinkJoinType.LEFT,
                        -5,
                        9,
                        0,
                        0,
                        rowType,
                        rowType,
                        joinFunction,
                        0,
                        0,
                        3L,
                        true);
        KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData> testHarness =
                createTestHarness(joinProcessFunc);
        testHarness.open();
        testHarness.setProcessingTime(0L);

        testHarness.processElement1(insertRecord(10L, "k1"));
        // The early-fire timer is processing-time (fires at now + delay = 3); the cleanup timer is
        // event-time. The cross-domain split is visible in the per-domain timer counts.
        assertThat(testHarness.numProcessingTimeTimers()).isEqualTo(1);
        assertThat(testHarness.numEventTimeTimers()).isEqualTo(1);

        // Advance the wall clock past the firing time without advancing the watermark: the pad
        // fires purely on processing time.
        testHarness.setProcessingTime(3L);

        List<Object> expectedOutput = new ArrayList<>();
        expectedOutput.add(insertRecord(10L, "k1", null, null));
        assertor.assertOutputEquals("output wrong.", expectedOutput, testHarness.getOutput());
        testHarness.close();
    }

    /**
     * Cross-domain early fire followed by an in-window event-time match: the wall-clock pad is
     * retracted via -U/+U and the later event-time cleanup emits nothing.
     */
    @Test
    void testRowTimeCrossDomainEarlyFireThenMatch() throws Exception {
        RowTimeIntervalJoin joinProcessFunc =
                new RowTimeIntervalJoin(
                        FlinkJoinType.LEFT,
                        -5,
                        9,
                        0,
                        0,
                        rowType,
                        rowType,
                        joinFunction,
                        0,
                        0,
                        3L,
                        true);
        KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData> testHarness =
                createTestHarness(joinProcessFunc);
        testHarness.open();
        testHarness.setProcessingTime(0L);

        testHarness.processElement1(insertRecord(10L, "k1"));
        // Wall-clock pad fires.
        testHarness.setProcessingTime(3L);

        // A right row arrives in window (10 in [12 - 5, 12 + 9]) and matches the padded left row.
        testHarness.processElement2(insertRecord(12L, "k1"));

        // Cross cleanup on the event-time clock: no further pad, the row already matched.
        testHarness.processWatermark1(new Watermark(30));
        testHarness.processWatermark2(new Watermark(30));

        List<Object> expectedOutput = new ArrayList<>();
        expectedOutput.add(insertRecord(10L, "k1", null, null));
        expectedOutput.add(updateBeforeRecord(10L, "k1", null, null));
        expectedOutput.add(updateAfterRecord(10L, "k1", 12L, "k1"));
        expectedOutput.add(new Watermark(30 - 9));
        assertor.assertOutputEquals("output wrong.", expectedOutput, testHarness.getOutput());
        testHarness.close();
    }

    /**
     * Cross-domain restore safety: snapshot after the early-fire timer is registered but before it
     * fires, then restore and advance the wall clock. Exactly one pad is emitted after restore -
     * none lost, none duplicated.
     */
    @Test
    void testRowTimeCrossDomainSnapshotBeforeFire() throws Exception {
        RowTimeIntervalJoin joinProcessFunc =
                new RowTimeIntervalJoin(
                        FlinkJoinType.LEFT,
                        -5,
                        9,
                        0,
                        0,
                        rowType,
                        rowType,
                        joinFunction,
                        0,
                        0,
                        3L,
                        true);
        KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData> testHarness =
                createTestHarness(joinProcessFunc);
        testHarness.open();
        testHarness.setProcessingTime(0L);

        testHarness.processElement1(insertRecord(10L, "k1"));
        // Snapshot with the processing-time early-fire timer pending (firing time is 3).
        testHarness.prepareSnapshotPreBarrier(0L);
        OperatorSubtaskState snapshot = testHarness.snapshot(0L, 0);
        testHarness.close();

        // Nothing was emitted before the snapshot.
        assertThat(testHarness.getOutput()).isEmpty();

        RowTimeIntervalJoin restoredFunc =
                new RowTimeIntervalJoin(
                        FlinkJoinType.LEFT,
                        -5,
                        9,
                        0,
                        0,
                        rowType,
                        rowType,
                        newJoinFunction(),
                        0,
                        0,
                        3L,
                        true);
        testHarness = createTestHarness(restoredFunc);
        testHarness.setup();
        testHarness.initializeState(snapshot);
        testHarness.open();

        // The restored processing-time timer fires once on the wall-clock advance.
        testHarness.setProcessingTime(3L);

        List<Object> expectedOutput = new ArrayList<>();
        expectedOutput.add(insertRecord(10L, "k1", null, null));
        assertor.assertOutputEquals("output wrong.", expectedOutput, testHarness.getOutput());
        testHarness.close();
    }

    /**
     * Cross-domain restore safety: snapshot after the pad has already been emitted, then restore
     * and let a match arrive. The positional fired bit survives the restore so the post-restore
     * match still retracts the pad via -U/+U.
     */
    @Test
    void testRowTimeCrossDomainSnapshotAfterFire() throws Exception {
        RowTimeIntervalJoin joinProcessFunc =
                new RowTimeIntervalJoin(
                        FlinkJoinType.LEFT,
                        -5,
                        9,
                        0,
                        0,
                        rowType,
                        rowType,
                        joinFunction,
                        0,
                        0,
                        3L,
                        true);
        KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData> testHarness =
                createTestHarness(joinProcessFunc);
        testHarness.open();
        testHarness.setProcessingTime(0L);

        testHarness.processElement1(insertRecord(10L, "k1"));
        // Fire the wall-clock pad before snapshotting.
        testHarness.setProcessingTime(3L);
        testHarness.prepareSnapshotPreBarrier(0L);
        OperatorSubtaskState snapshot = testHarness.snapshot(0L, 0);
        testHarness.close();

        RowTimeIntervalJoin restoredFunc =
                new RowTimeIntervalJoin(
                        FlinkJoinType.LEFT,
                        -5,
                        9,
                        0,
                        0,
                        rowType,
                        rowType,
                        newJoinFunction(),
                        0,
                        0,
                        3L,
                        true);
        testHarness = createTestHarness(restoredFunc);
        testHarness.setup();
        testHarness.initializeState(snapshot);
        testHarness.open();
        testHarness.setProcessingTime(3L);

        // A match arrives after restore; the restored fired bit drives the -U/+U correction.
        testHarness.processElement2(insertRecord(12L, "k1"));
        testHarness.processWatermark1(new Watermark(30));
        testHarness.processWatermark2(new Watermark(30));

        List<Object> expectedOutput = new ArrayList<>();
        expectedOutput.add(updateBeforeRecord(10L, "k1", null, null));
        expectedOutput.add(updateAfterRecord(10L, "k1", 12L, "k1"));
        expectedOutput.add(new Watermark(30 - 9));
        assertor.assertOutputEquals("output wrong.", expectedOutput, testHarness.getOutput());
        testHarness.close();
    }

    /** An inner join with the cross-domain hint must not early-fire: the no-op guard holds. */
    @Test
    void testRowTimeCrossDomainInnerJoinIgnoresEarlyFire() throws Exception {
        RowTimeIntervalJoin joinProcessFunc =
                new RowTimeIntervalJoin(
                        FlinkJoinType.INNER,
                        -5,
                        9,
                        0,
                        0,
                        rowType,
                        rowType,
                        joinFunction,
                        0,
                        0,
                        3L,
                        true);
        KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData> testHarness =
                createTestHarness(joinProcessFunc);
        testHarness.open();
        testHarness.setProcessingTime(0L);

        testHarness.processElement1(insertRecord(10L, "k1"));
        // No early-fire processing-time timer for an inner join: only the event-time cleanup timer.
        assertThat(testHarness.numProcessingTimeTimers()).isEqualTo(0);
        assertThat(testHarness.numEventTimeTimers()).isEqualTo(1);

        testHarness.setProcessingTime(3L);

        assertThat(testHarness.getOutput()).isEmpty();
        testHarness.close();
    }

    private KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData>
            createTestHarness(RowTimeIntervalJoin intervalJoinFunc) throws Exception {
        KeyedCoProcessOperator<RowData, RowData, RowData, RowData> operator =
                new KeyedCoProcessOperatorWithWatermarkDelay<>(
                        intervalJoinFunc, intervalJoinFunc.getMaxOutputDelay());
        KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData> testHarness =
                new KeyedTwoInputStreamOperatorTestHarness<>(
                        operator, keySelector, keySelector, keyType);
        return testHarness;
    }
}
