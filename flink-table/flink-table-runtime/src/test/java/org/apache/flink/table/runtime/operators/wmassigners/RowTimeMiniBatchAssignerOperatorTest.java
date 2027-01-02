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

package org.apache.flink.table.runtime.operators.wmassigners;

import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests of {@link RowTimeMiniBatchAssignerOperator}. */
class RowTimeMiniBatchAssignerOperatorTest extends WatermarkAssignerOperatorTestBase {

    @Test
    void testRowTimeWatermarkAssigner() throws Exception {
        final RowTimeMiniBatchAssignerOperator operator = new RowTimeMiniBatchAssignerOperator(5);
        OneInputStreamOperatorTestHarness<RowData, RowData> testHarness =
                new OneInputStreamOperatorTestHarness<>(operator);
        testHarness.open();

        testHarness.processElement(new StreamRecord<>(GenericRowData.of(1L)));
        testHarness.processElement(new StreamRecord<>(GenericRowData.of(2L)));
        testHarness.processWatermark(new Watermark(2));
        testHarness.processElement(new StreamRecord<>(GenericRowData.of(3L)));
        testHarness.processElement(new StreamRecord<>(GenericRowData.of(4L)));
        testHarness.processWatermark(new Watermark(3));
        testHarness.processElement(new StreamRecord<>(GenericRowData.of(5L)));
        testHarness.processWatermark(new Watermark(4));
        testHarness.processWatermark(new Watermark(5));
        testHarness.processElement(new StreamRecord<>(GenericRowData.of(7L)));
        testHarness.processWatermark(new Watermark(6));
        testHarness.processElement(new StreamRecord<>(GenericRowData.of(11L)));
        testHarness.processWatermark(new Watermark(10));
        testHarness.processWatermark(new Watermark(12));
        testHarness.processElement(new StreamRecord<>(GenericRowData.of(16L)));
        testHarness.processWatermark(new Watermark(15));
        testHarness.processElement(new StreamRecord<>(GenericRowData.of(17L)));
        testHarness.processWatermark(new Watermark(16));
        testHarness.processElement(new StreamRecord<>(GenericRowData.of(20L)));
        testHarness.processWatermark(new Watermark(19));
        testHarness.processElement(new StreamRecord<>(GenericRowData.of(22L)));
        testHarness.processWatermark(new Watermark(20));
        testHarness.processElement(new StreamRecord<>(GenericRowData.of(24L)));
        testHarness.processWatermark(new Watermark(21));
        testHarness.processElement(new StreamRecord<>(GenericRowData.of(25L)));

        testHarness.close();

        List<Watermark> expected = new ArrayList<>();
        expected.add(new Watermark(4));
        expected.add(new Watermark(10));
        expected.add(new Watermark(15));
        expected.add(new Watermark(19));
        expected.add(new Watermark(21)); // the last buffered watermark

        ConcurrentLinkedQueue<Object> output = testHarness.getOutput();
        List<Watermark> watermarks = extractWatermarks(output);
        assertThat(watermarks).isEqualTo(expected);
        // verify all the records are forwarded, there are 13 records.
        assertThat(output).hasSize(expected.size() + 13);
    }

    @Test
    void testFirstWatermarkPastFirstBatchEnd() throws Exception {
        final RowTimeMiniBatchAssignerOperator operator = new RowTimeMiniBatchAssignerOperator(5);
        try (OneInputStreamOperatorTestHarness<RowData, RowData> harness =
                new OneInputStreamOperatorTestHarness<>(operator)) {
            harness.open();
            harness.processWatermark(new Watermark(10));
            assertThat(extractWatermarks(harness.getOutput())).containsExactly(new Watermark(10));
        }
    }

    @Test
    void testWatermarksAcrossEpoch() throws Exception {
        final RowTimeMiniBatchAssignerOperator operator = new RowTimeMiniBatchAssignerOperator(5);
        try (OneInputStreamOperatorTestHarness<RowData, RowData> harness =
                new OneInputStreamOperatorTestHarness<>(operator)) {
            harness.open();
            for (long timestamp : new long[] {-13, -12, -11, -10, -9, -6, -5, -2, -1, 0, 4, 6}) {
                harness.processWatermark(new Watermark(timestamp));
            }
            assertThat(extractWatermarks(harness.getOutput()))
                    .containsExactly(
                            new Watermark(-11),
                            new Watermark(-6),
                            new Watermark(-1),
                            new Watermark(4));
        }
    }

    @Test
    void testEndWatermarkIsForwarded() throws Exception {
        final RowTimeMiniBatchAssignerOperator operator = new RowTimeMiniBatchAssignerOperator(50);
        OneInputStreamOperatorTestHarness<RowData, RowData> testHarness =
                new OneInputStreamOperatorTestHarness<>(operator);
        testHarness.open();

        testHarness.processElement(new StreamRecord<>(GenericRowData.of(1L)));
        testHarness.processWatermark(new Watermark(2));
        testHarness.processElement(new StreamRecord<>(GenericRowData.of(50L)));
        // send end watermark
        testHarness.processWatermark(Watermark.MAX_WATERMARK);

        // verify that the end watermark is forwarded and the buffered watermark is not.
        ConcurrentLinkedQueue<Object> output = testHarness.getOutput();
        List<Watermark> watermarks = extractWatermarks(output);
        assertThat(watermarks).hasSize(1);
        assertThat(watermarks.get(0)).isEqualTo(Watermark.MAX_WATERMARK);
    }
}
