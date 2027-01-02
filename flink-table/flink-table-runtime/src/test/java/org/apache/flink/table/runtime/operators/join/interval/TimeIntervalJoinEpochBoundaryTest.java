/*
 * Licensed to the Apache Software Foundation (ASF) under one or more contributor license
 * agreements. See the NOTICE file distributed with this work for additional information regarding
 * copyright ownership. The ASF licenses this file to You under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance with the License. You may obtain a
 * copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License
 * is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
 * or implied. See the License for the specific language governing permissions and limitations under
 * the License.
 */

package org.apache.flink.table.runtime.operators.join.interval;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.operators.co.KeyedCoProcessOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedTwoInputStreamOperatorTestHarness;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.keyselector.RowDataKeySelector;
import org.apache.flink.table.runtime.operators.join.FlinkJoinType;
import org.apache.flink.table.runtime.operators.join.KeyedCoProcessOperatorWithWatermarkDelay;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.utils.HandwrittenSelectorUtil;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.apache.flink.table.runtime.util.StreamRecordUtils.insertRecord;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Test for FLINK-42056: the cleanup of the interval join caches must not treat a row time before
 * 1970-01-01 (a negative epoch millisecond) as "no row left", neither on the left nor on the right
 * cache, and for every join type because the cleanup code is shared.
 *
 * <p>The row time is read from the first field of the row (BIGINT), the join key is the second
 * field (VARCHAR). The row type and the generated join condition are inherited from {@link
 * TimeIntervalStreamJoinTestBase}. Early firing is disabled ({@code earlyFireDelay = -1}) so the
 * operator behaves as a plain interval join.
 */
class TimeIntervalJoinEpochBoundaryTest extends TimeIntervalStreamJoinTestBase {

    private final RowDataKeySelector keySelector =
            HandwrittenSelectorUtil.getRowDataSelector(new int[] {1}, rowType.toRowFieldTypes());
    private final TypeInformation<RowData> keyType = InternalTypeInfo.ofFields();

    /**
     * Corresponds to the SQL predicate {@code r.ts BETWEEN l.ts AND l.ts + INTERVAL '10' SECOND}.
     * Left rows stay in the cache for 10 seconds after their row time. Right rows are only cached
     * while the left watermark has not passed their row time, which this class relies on in the
     * inner join test below.
     */
    private static final long LEFT_LOWER_BOUND = -10_000L;

    private static final long LEFT_UPPER_BOUND = 0L;

    /**
     * Corresponds to the SQL predicate {@code l.ts BETWEEN r.ts - INTERVAL '10' SECOND AND r.ts +
     * INTERVAL '5' SECOND}. Right rows stay in the cache for 5 seconds after their row time.
     */
    private static final long LEFT_LOWER_BOUND_ASYMMETRIC = -10_000L;

    private static final long LEFT_UPPER_BOUND_ASYMMETRIC = 5_000L;

    /**
     * Reproduces the data loss described in FLINK-42056.
     *
     * <p>Three left rows with rowtimes -9s, -3s and -1s (all before the epoch) are cached. When the
     * first cleanup timer fires, the -9s row expires and is null-padded, but the earliest remaining
     * row (-3s) has a negative timestamp. The old sentinel-based logic (-1L means "no rows left")
     * treats the negative timestamp as an empty cache and clears the whole cache, silently dropping
     * the -3s and -1s rows instead of null-padding them later.
     */
    @Test
    void testLeftJoinDoesNotLoseRowsWithNegativeRowtime() throws Exception {
        RowTimeIntervalJoin joinProcessFunc =
                new RowTimeIntervalJoin(
                        FlinkJoinType.LEFT,
                        LEFT_LOWER_BOUND,
                        LEFT_UPPER_BOUND,
                        0L,
                        0L,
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

        // All three rows are before 1970-01-01 and share the same join key.
        testHarness.processElement1(insertRecord(-9_000L, "k1"));
        testHarness.processElement1(insertRecord(-3_000L, "k1"));
        testHarness.processElement1(insertRecord(-1_000L, "k1"));

        // Only one cleanup timer is registered per side:
        // -9000 + 10000 (leftRelativeSize) + 0 (minCleanUpInterval) + 0 (allowedLateness) + 1.
        assertThat(testHarness.numEventTimeTimers()).isEqualTo(1);

        // Fires the cleanup timer registered for the -9s row. The -9s row expires and is
        // null-padded, while the -3s and -1s rows are still valid and must stay in the cache.
        testHarness.processWatermark1(new Watermark(1_001L));
        testHarness.processWatermark2(new Watermark(1_001L));

        // The left cache and the timer state of the right stream must still exist. Before the fix,
        // both were cleared here because the earliest remaining rowtime (-3000) is negative, so the
        // remaining rows could never be emitted. Note: numKeyedStateEntries() counts one entry
        // per state per key, not one entry per cached row.
        assertThat(testHarness.numKeyedStateEntries()).isEqualTo(2);
        assertThat(testHarness.numEventTimeTimers()).isEqualTo(1);
        assertor.assertOutputEquals(
                "Only the first row should have expired.",
                List.of(insertRecord(-9_000L, "k1", null, null)),
                rowsOf(testHarness));

        // Let the remaining rows expire one by one.
        testHarness.processWatermark1(new Watermark(7_001L));
        testHarness.processWatermark2(new Watermark(7_001L));

        assertThat(testHarness.numKeyedStateEntries()).isEqualTo(2);
        assertThat(testHarness.numEventTimeTimers()).isEqualTo(1);
        assertor.assertOutputEquals(
                "The last row should still be cached.",
                List.of(
                        insertRecord(-9_000L, "k1", null, null),
                        insertRecord(-3_000L, "k1", null, null)),
                rowsOf(testHarness));

        testHarness.processWatermark1(new Watermark(9_001L));
        testHarness.processWatermark2(new Watermark(9_001L));

        assertThat(testHarness.numKeyedStateEntries()).isEqualTo(0);
        assertThat(testHarness.numEventTimeTimers()).isEqualTo(0);

        // All three left rows must be emitted with a null-padded right side.
        List<Object> expectedOutput = new ArrayList<>();
        expectedOutput.add(insertRecord(-9_000L, "k1", null, null));
        expectedOutput.add(insertRecord(-3_000L, "k1", null, null));
        expectedOutput.add(insertRecord(-1_000L, "k1", null, null));

        assertor.assertOutputEquals("output wrong.", expectedOutput, rowsOf(testHarness));

        testHarness.close();
    }

    /**
     * The INNER JOIN variant of FLINK-42056. The left rows -1s and +2s survive the cleanup at
     * watermark 1001 and must still be joined with a right row that arrives afterwards.
     */
    @Test
    void testInnerJoinMatchesRightRowArrivingAfterCleanup() throws Exception {
        RowTimeIntervalJoin joinProcessFunc =
                new RowTimeIntervalJoin(
                        FlinkJoinType.INNER,
                        LEFT_LOWER_BOUND,
                        LEFT_UPPER_BOUND,
                        0L,
                        0L,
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

        testHarness.processElement1(insertRecord(-9_000L, "k1"));
        testHarness.processElement1(insertRecord(-1_000L, "k1"));
        testHarness.processElement1(insertRecord(2_000L, "k1"));

        // Fires the cleanup timer registered for the -9s row. An inner join emits nothing for the
        // expired row, but the -1s and +2s rows must stay in the cache. Before the fix the cache
        // was
        // cleared here, so the right row below found nothing to join with.
        testHarness.processWatermark1(new Watermark(1_001L));
        testHarness.processWatermark2(new Watermark(1_001L));

        assertThat(testHarness.numKeyedStateEntries()).isEqualTo(2);
        assertThat(testHarness.numEventTimeTimers()).isEqualTo(1);
        assertThat(rowsOf(testHarness)).isEmpty();

        // 8000 is within [rowTime, rowTime + 10s] for the rows at -1s and +2s, but not for -9s.
        testHarness.processElement2(insertRecord(8_000L, "k1"));

        List<Object> expectedOutput = new ArrayList<>();
        expectedOutput.add(insertRecord(-1_000L, "k1", 8_000L, "k1"));
        expectedOutput.add(insertRecord(2_000L, "k1", 8_000L, "k1"));
        assertor.assertOutputEqualsSorted("output wrong.", expectedOutput, rowsOf(testHarness));

        testHarness.close();
    }

    /**
     * The cache holds rows from before and after the epoch when the cleanup fires. Only the expired
     * row may be removed; the remaining rows must be null-padded when their own timers fire.
     */
    @Test
    void testLeftJoinCacheWithMixedPreAndPostEpochRows() throws Exception {
        RowTimeIntervalJoin joinProcessFunc =
                new RowTimeIntervalJoin(
                        FlinkJoinType.LEFT,
                        LEFT_LOWER_BOUND,
                        LEFT_UPPER_BOUND,
                        0L,
                        0L,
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

        // The row at -9s registers the first cleanup timer at -9000 + 10000 + 1 = 1001.
        testHarness.processElement1(insertRecord(-9_000L, "k1"));
        testHarness.processElement1(insertRecord(-3_000L, "k1"));
        testHarness.processElement1(insertRecord(2_000L, "k1"));

        testHarness.processWatermark1(new Watermark(1_001L));
        testHarness.processWatermark2(new Watermark(1_001L));

        // The -9s row expires. The earliest remaining row is -3s, so the next timer is registered
        // at -3000 + 10000 + 1 = 7001. Before the fix the whole cache was cleared here.
        assertThat(testHarness.numKeyedStateEntries()).isEqualTo(2);
        assertThat(testHarness.numEventTimeTimers()).isEqualTo(1);
        assertor.assertOutputEquals(
                "output wrong.",
                List.of(insertRecord(-9_000L, "k1", null, null)),
                rowsOf(testHarness));

        testHarness.processWatermark1(new Watermark(7_000L));
        testHarness.processWatermark2(new Watermark(7_000L));

        assertThat(testHarness.numKeyedStateEntries()).isEqualTo(2);
        assertThat(testHarness.numEventTimeTimers()).isEqualTo(1);
        assertor.assertOutputEquals(
                "The inclusive upper bound has not expired yet.",
                List.of(insertRecord(-9_000L, "k1", null, null)),
                rowsOf(testHarness));

        // Fires the timer of the -3s row. The +2s row stays, its timer is at 2000 + 10000 + 1.
        testHarness.processWatermark1(new Watermark(7_001L));
        testHarness.processWatermark2(new Watermark(7_001L));

        assertThat(testHarness.numKeyedStateEntries()).isEqualTo(2);
        assertThat(testHarness.numEventTimeTimers()).isEqualTo(1);
        assertor.assertOutputEqualsSorted(
                "output wrong.",
                List.of(
                        insertRecord(-9_000L, "k1", null, null),
                        insertRecord(-3_000L, "k1", null, null)),
                rowsOf(testHarness));

        testHarness.processWatermark1(new Watermark(12_001L));
        testHarness.processWatermark2(new Watermark(12_001L));

        assertThat(testHarness.numKeyedStateEntries()).isEqualTo(0);
        assertThat(testHarness.numEventTimeTimers()).isEqualTo(0);
        assertor.assertOutputEqualsSorted(
                "output wrong.",
                List.of(
                        insertRecord(-9_000L, "k1", null, null),
                        insertRecord(-3_000L, "k1", null, null),
                        insertRecord(2_000L, "k1", null, null)),
                rowsOf(testHarness));

        testHarness.close();
    }

    /**
     * Same cache as above, but the post-epoch row arrives first and is therefore the row that
     * registers the first cleanup timer. The fix must not depend on the insertion order.
     */
    @Test
    void testLeftJoinCacheWithMixedRowsPostEpochRowFirst() throws Exception {
        RowTimeIntervalJoin joinProcessFunc =
                new RowTimeIntervalJoin(
                        FlinkJoinType.LEFT,
                        LEFT_LOWER_BOUND,
                        LEFT_UPPER_BOUND,
                        0L,
                        0L,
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

        testHarness.processElement1(insertRecord(2_000L, "k1"));
        testHarness.processElement1(insertRecord(-9_000L, "k1"));
        testHarness.processElement1(insertRecord(-3_000L, "k1"));

        // The first timer was registered by the +2s row at 2000 + 10000 + 1 = 12001, so nothing
        // happens at watermark 1001 and all three rows stay in the cache.
        testHarness.processWatermark1(new Watermark(1_001L));
        testHarness.processWatermark2(new Watermark(1_001L));

        assertThat(testHarness.numKeyedStateEntries()).isEqualTo(2);
        assertThat(testHarness.numEventTimeTimers()).isEqualTo(1);
        assertThat(rowsOf(testHarness)).isEmpty();

        testHarness.processWatermark1(new Watermark(12_001L));
        testHarness.processWatermark2(new Watermark(12_001L));

        assertThat(testHarness.numKeyedStateEntries()).isEqualTo(0);
        assertThat(testHarness.numEventTimeTimers()).isEqualTo(0);
        assertor.assertOutputEqualsSorted(
                "output wrong.",
                List.of(
                        insertRecord(-9_000L, "k1", null, null),
                        insertRecord(-3_000L, "k1", null, null),
                        insertRecord(2_000L, "k1", null, null)),
                rowsOf(testHarness));

        testHarness.close();
    }

    /**
     * A remaining row whose row time is exactly 0 is neither negative nor positive. The old check
     * {@code earliestTimestamp > 0} treated it as "no rows left" as well, so this boundary is
     * covered explicitly.
     */
    @Test
    void testLeftJoinCacheWithRowtimeZero() throws Exception {
        RowTimeIntervalJoin joinProcessFunc =
                new RowTimeIntervalJoin(
                        FlinkJoinType.LEFT,
                        LEFT_LOWER_BOUND,
                        LEFT_UPPER_BOUND,
                        0L,
                        0L,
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

        testHarness.processElement1(insertRecord(-9_000L, "k1"));
        testHarness.processElement1(insertRecord(0L, "k1"));
        testHarness.processElement1(insertRecord(3_000L, "k1"));

        // The -9s row expires. The earliest remaining row is at 0, so the next timer is registered
        // at 0 + 10000 + 1 = 10001. Before the fix the cache was cleared here.
        testHarness.processWatermark1(new Watermark(1_001L));
        testHarness.processWatermark2(new Watermark(1_001L));

        assertThat(testHarness.numKeyedStateEntries()).isEqualTo(2);
        assertThat(testHarness.numEventTimeTimers()).isEqualTo(1);
        assertor.assertOutputEquals(
                "output wrong.",
                List.of(insertRecord(-9_000L, "k1", null, null)),
                rowsOf(testHarness));

        testHarness.processWatermark1(new Watermark(10_000L));
        testHarness.processWatermark2(new Watermark(10_000L));

        assertThat(testHarness.numKeyedStateEntries()).isEqualTo(2);
        assertThat(testHarness.numEventTimeTimers()).isEqualTo(1);
        assertor.assertOutputEquals(
                "The inclusive upper bound has not expired yet.",
                List.of(insertRecord(-9_000L, "k1", null, null)),
                rowsOf(testHarness));

        testHarness.processWatermark1(new Watermark(10_001L));
        testHarness.processWatermark2(new Watermark(10_001L));

        assertThat(testHarness.numKeyedStateEntries()).isEqualTo(2);
        assertThat(testHarness.numEventTimeTimers()).isEqualTo(1);
        assertor.assertOutputEqualsSorted(
                "output wrong.",
                List.of(
                        insertRecord(-9_000L, "k1", null, null),
                        insertRecord(0L, "k1", null, null)),
                rowsOf(testHarness));

        testHarness.processWatermark1(new Watermark(13_001L));
        testHarness.processWatermark2(new Watermark(13_001L));

        assertThat(testHarness.numKeyedStateEntries()).isEqualTo(0);
        assertThat(testHarness.numEventTimeTimers()).isEqualTo(0);
        assertor.assertOutputEqualsSorted(
                "output wrong.",
                List.of(
                        insertRecord(-9_000L, "k1", null, null),
                        insertRecord(0L, "k1", null, null),
                        insertRecord(3_000L, "k1", null, null)),
                rowsOf(testHarness));

        testHarness.close();
    }

    /**
     * The mirror case on the right cache: right rows before the epoch are cached, expire one after
     * the other, and each one must be null-padded by a RIGHT JOIN when its own timer fires.
     */
    @Test
    void testRightJoinCacheWithNegativeRowtime() throws Exception {
        RowTimeIntervalJoin joinProcessFunc =
                new RowTimeIntervalJoin(
                        FlinkJoinType.RIGHT,
                        LEFT_LOWER_BOUND_ASYMMETRIC,
                        LEFT_UPPER_BOUND_ASYMMETRIC,
                        0L,
                        0L,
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

        // A right row is cached while leftOperatorTime < rowTime + 5000. With no watermark yet the
        // operator time is 0, so the -9s row cannot be cached and is null-padded on arrival, while
        // the -3s and -1s rows are cached and share the timer at -3000 + 5000 + 1 = 2001.
        testHarness.processElement2(insertRecord(-9_000L, "k1"));
        testHarness.processElement2(insertRecord(-3_000L, "k1"));
        testHarness.processElement2(insertRecord(-1_000L, "k1"));

        assertThat(testHarness.numKeyedStateEntries()).isEqualTo(2);
        assertThat(testHarness.numEventTimeTimers()).isEqualTo(1);
        assertor.assertOutputEquals(
                "output wrong.",
                List.of(insertRecord(null, null, -9_000L, "k1")),
                rowsOf(testHarness));

        // The -3s row expires and is null-padded. The earliest remaining row is -1s, so the next
        // timer is registered at -1000 + 5000 + 1 = 4001. Before the fix the cache was cleared here
        // and the -1s row was dropped without ever being padded.
        testHarness.processWatermark1(new Watermark(2_001L));
        testHarness.processWatermark2(new Watermark(2_001L));

        assertThat(testHarness.numKeyedStateEntries()).isEqualTo(2);
        assertThat(testHarness.numEventTimeTimers()).isEqualTo(1);
        assertor.assertOutputEqualsSorted(
                "output wrong.",
                List.of(
                        insertRecord(null, null, -9_000L, "k1"),
                        insertRecord(null, null, -3_000L, "k1")),
                rowsOf(testHarness));

        testHarness.processWatermark1(new Watermark(4_001L));
        testHarness.processWatermark2(new Watermark(4_001L));

        assertThat(testHarness.numKeyedStateEntries()).isEqualTo(0);
        assertThat(testHarness.numEventTimeTimers()).isEqualTo(0);
        assertor.assertOutputEqualsSorted(
                "output wrong.",
                List.of(
                        insertRecord(null, null, -9_000L, "k1"),
                        insertRecord(null, null, -3_000L, "k1"),
                        insertRecord(null, null, -1_000L, "k1")),
                rowsOf(testHarness));

        testHarness.close();
    }

    /** The emitted rows only, without the forwarded watermarks. */
    private static List<Object> rowsOf(
            KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData>
                    testHarness) {
        List<Object> rows = new ArrayList<>();
        for (Object output : testHarness.getOutput()) {
            if (output instanceof StreamRecord) {
                rows.add(output);
            }
        }
        return rows;
    }

    private KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData>
            createTestHarness(RowTimeIntervalJoin intervalJoinFunc) throws Exception {
        KeyedCoProcessOperator<RowData, RowData, RowData, RowData> operator =
                new KeyedCoProcessOperatorWithWatermarkDelay<>(
                        intervalJoinFunc, intervalJoinFunc.getMaxOutputDelay());
        return new KeyedTwoInputStreamOperatorTestHarness<>(
                operator, keySelector, keySelector, keyType);
    }
}
