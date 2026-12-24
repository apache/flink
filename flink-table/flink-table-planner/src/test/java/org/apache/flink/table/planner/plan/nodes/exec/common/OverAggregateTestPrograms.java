/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to you under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.table.planner.plan.nodes.exec.common;

import org.apache.flink.table.planner.plan.nodes.exec.batch.BatchExecOverAggregate;
import org.apache.flink.table.planner.plan.nodes.exec.stream.StreamExecOverAggregate;
import org.apache.flink.table.planner.plan.utils.JavaUserDefinedAggFunctions;
import org.apache.flink.table.test.program.SinkTestStep;
import org.apache.flink.table.test.program.SourceTestStep;
import org.apache.flink.table.test.program.TableTestProgram;
import org.apache.flink.types.Row;

import java.time.Instant;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.apache.flink.table.api.config.TableConfigOptions.LOCAL_TIME_ZONE;

/**
 * {@link TableTestProgram} definitions for testing {@link BatchExecOverAggregate} and {@link
 * StreamExecOverAggregate}.
 */
public class OverAggregateTestPrograms {

    private static final Row[] DATA = {
        Row.of(10L, 1L, 1, "Hello"),
        Row.of(15L, 1L, 15, "Hello"),
        Row.of(16L, 1L, 16, "Hello"),
        Row.of(19L, 1L, 15, "Hello"),
        Row.of(20L, 2L, 2, "Hello"),
        Row.of(21L, 2L, 3, "Hello"),
        Row.of(30L, 3L, 3, "Hello"),
        Row.of(33L, 17L, 1, "Hello"),
        Row.of(37L, 19L, 15, "Hello"),
        Row.of(40L, 4L, 4, "Hello"),
        Row.of(50L, 5L, 5, "Hello"),
        Row.of(51L, 19L, 15, "Hello"),
        Row.of(52L, 19L, 15, "Hello"),
        Row.of(53L, 19L, 15, "Hello"),
        Row.of(60L, 6L, 6, "Hello"),
        Row.of(65L, 6L, 65, "Hello"),
        Row.of(90L, 6L, 9, "Hello"),
        Row.of(92L, 7L, 9, "Hello"),
        Row.of(99L, 19L, 15, "Hello"),
        Row.of(100L, 7L, 7, "Hello World"),
        Row.of(110L, 7L, 17, "Hello World"),
        Row.of(140L, 7L, 18, "Hello World"),
        Row.of(150L, 8L, 8, "Hello World"),
        Row.of(200L, 20L, 20, "Hello World")
    };

    private static final Row[] AFTER_DATA = {Row.of(202L, 20L, 20, "Hello World")};

    private static final SourceTestStep SOURCE = getSourceTestStep(DATA, AFTER_DATA);

    private static final Row[] DATA_WITH_OUT_OF_ORDER_RECORDS = {
        Row.of(10L, 1L, 1, "Hello"),
        Row.of(15L, 1L, 15, "Hello"),
        Row.of(16L, 1L, 16, "Hello"),
        Row.of(20L, 2L, 2, "Hello"),
        Row.of(20L, 2L, 2, "Hello"),
        Row.of(20L, 2L, 3, "Hello"),
        Row.of(30L, 3L, 3, "Hello"),
        Row.of(40L, 4L, 4, "Hello"),
        Row.of(50L, 5L, 5, "Hello"),
        Row.of(60L, 6L, 6, "Hello"),
        Row.of(65L, 6L, 65, "Hello"),
        Row.of(51L, 19L, 15, "Hello"),
        Row.of(90L, 6L, 9, "Hello"),
        Row.of(95L, 6L, 18, "Hello"),
        Row.of(90L, 6L, 10, "Hello"),
        Row.of(90L, 7L, 9, "Hello"),
        Row.of(92L, 7L, 9, "Hello"),
        Row.of(100L, 7L, 7, "Hello World"),
        Row.of(99L, 19L, 15, "Hello"),
        Row.of(110L, 7L, 17, "Hello World"),
        Row.of(110L, 7L, 77, "Hello World"),
        Row.of(140L, 7L, 18, "Hello World"),
        Row.of(53L, 19L, 15, "Hello"),
        Row.of(150L, 8L, 8, "Hello World"),
        Row.of(200L, 20L, 20, "Hello World"),
        Row.of(12L, 1L, 1, "Hello World"),
        Row.of(33L, 17L, 1, "Hello"),
        Row.of(37L, 19L, 15, "Hello"),
        Row.of(52L, 19L, 15, "Hello"),
        Row.of(13L, 1L, 1, "Hello"),
        Row.of(19L, 1L, 15, "Hello")
    };

    private static final Row[] AFTER_DATA_WITH_OUT_OF_ORDER_RECORDS = {
        Row.of(150L, 8L, 8, "Hello World"),
        Row.of(149L, 8L, 8, "Hello World"),
        Row.of(148L, 8L, 8, "Hello World"),
        Row.of(151L, 8L, 8, "Hello World"),
        Row.of(202L, 20L, 20, "Hello World")
    };

    private static final SourceTestStep SOURCE_WITH_OUT_OF_ORDER_RECORDS =
            getSourceTestStep(DATA_WITH_OUT_OF_ORDER_RECORDS, AFTER_DATA_WITH_OUT_OF_ORDER_RECORDS);

    private static final String[] BEFORE_RESTORE_DATA = {
        "+I[Hello, 10, 1970-01-01T00:00:10, 1, 0, 1, 1]",
        "+I[Hello, 15, 1970-01-01T00:00:15, 15, 0, 2, 2]",
        "+I[Hello, 16, 1970-01-01T00:00:16, 16, 0, 3, 3]",
        "+I[Hello, 19, 1970-01-01T00:00:19, 15, 0, 4, 4]",
        "+I[Hello, 20, 1970-01-01T00:00:20, 2, 0, 5, 6]",
        "+I[Hello, 21, 1970-01-01T00:00:21, 3, 0, 5, 7]",
        "+I[Hello, 30, 1970-01-01T00:00:30, 3, 0, 3, 7]",
        "+I[Hello, 33, 1970-01-01T00:00:33, 1, 1, 2, 20]",
        "+I[Hello, 37, 1970-01-01T00:00:37, 15, 2, 3, 39]",
        "+I[Hello, 40, 1970-01-01T00:00:40, 4, 2, 4, 43]",
        "+I[Hello, 50, 1970-01-01T00:00:50, 5, 1, 2, 9]",
        "+I[Hello, 51, 1970-01-01T00:00:51, 15, 2, 2, 24]",
        "+I[Hello, 52, 1970-01-01T00:00:52, 15, 3, 3, 43]",
        "+I[Hello, 53, 1970-01-01T00:00:53, 15, 4, 4, 62]",
        "+I[Hello, 60, 1970-01-01T00:01, 6, 5, 5, 68]",
        "+I[Hello, 65, 1970-01-01T00:01:05, 65, 2, 2, 12]",
        "+I[Hello, 90, 1970-01-01T00:01:30, 9, 1, 1, 6]",
        "+I[Hello, 92, 1970-01-01T00:01:32, 9, 2, 2, 13]",
        "+I[Hello, 99, 1970-01-01T00:01:39, 15, 3, 3, 32]",
        "+I[Hello World, 100, 1970-01-01T00:01:40, 7, 1, 1, 7]",
        "+I[Hello World, 110, 1970-01-01T00:01:50, 17, 2, 2, 14]",
        "+I[Hello World, 140, 1970-01-01T00:02:20, 18, 1, 1, 7]",
        "+I[Hello World, 150, 1970-01-01T00:02:30, 8, 2, 2, 15]",
        "+I[Hello World, 200, 1970-01-01T00:03:20, 20, 1, 1, 20]"
    };

    private static final String[] BEFORE_RESTORE_NON_PARTITIONED_DATA = {
        "+I[Hello, 10, 1970-01-01T00:00:10, 1, 0, 1, 1]",
        "+I[Hello, 15, 1970-01-01T00:00:15, 15, 0, 2, 2]",
        "+I[Hello, 16, 1970-01-01T00:00:16, 16, 0, 3, 3]",
        "+I[Hello, 19, 1970-01-01T00:00:19, 15, 0, 4, 4]",
        "+I[Hello, 20, 1970-01-01T00:00:20, 2, 0, 5, 6]",
        "+I[Hello, 21, 1970-01-01T00:00:21, 3, 0, 5, 7]",
        "+I[Hello, 30, 1970-01-01T00:00:30, 3, 0, 3, 7]",
        "+I[Hello, 33, 1970-01-01T00:00:33, 1, 1, 2, 20]",
        "+I[Hello, 37, 1970-01-01T00:00:37, 15, 2, 3, 39]",
        "+I[Hello, 40, 1970-01-01T00:00:40, 4, 2, 4, 43]",
        "+I[Hello, 50, 1970-01-01T00:00:50, 5, 1, 2, 9]",
        "+I[Hello, 51, 1970-01-01T00:00:51, 15, 2, 2, 24]",
        "+I[Hello, 52, 1970-01-01T00:00:52, 15, 3, 3, 43]",
        "+I[Hello, 53, 1970-01-01T00:00:53, 15, 4, 4, 62]",
        "+I[Hello, 60, 1970-01-01T00:01, 6, 5, 5, 68]",
        "+I[Hello, 65, 1970-01-01T00:01:05, 65, 2, 2, 12]",
        "+I[Hello, 90, 1970-01-01T00:01:30, 9, 1, 1, 6]",
        "+I[Hello, 92, 1970-01-01T00:01:32, 9, 2, 2, 13]",
        "+I[Hello, 99, 1970-01-01T00:01:39, 15, 3, 3, 32]",
        "+I[Hello World, 100, 1970-01-01T00:01:40, 7, 4, 4, 39]",
        "+I[Hello World, 110, 1970-01-01T00:01:50, 17, 2, 2, 14]",
        "+I[Hello World, 140, 1970-01-01T00:02:20, 18, 1, 1, 7]",
        "+I[Hello World, 150, 1970-01-01T00:02:30, 8, 2, 2, 15]",
        "+I[Hello World, 200, 1970-01-01T00:03:20, 20, 1, 1, 20]"
    };

    private static final String[] AFTER_RESTORE_DATA = {
        "+I[Hello World, 202, 1970-01-01T00:03:22, 20, 2, 2, 40]"
    };

    private static final String[] BEFORE_RESTORE_DATA_WITH_OUT_OF_ORDER_RECORDS = {
        "+I[Hello, 10, 1970-01-01T00:00:10, 1, 0, 1, 1]",
        "+I[Hello, 15, 1970-01-01T00:00:15, 15, 0, 2, 2]",
        "+I[Hello, 16, 1970-01-01T00:00:16, 16, 0, 3, 3]",
        "+I[Hello, 20, 1970-01-01T00:00:20, 2, 0, 4, 5]",
        "+I[Hello, 30, 1970-01-01T00:00:30, 3, 0, 2, 5]",
        "+I[Hello, 40, 1970-01-01T00:00:40, 4, 0, 2, 7]",
        "+I[Hello, 50, 1970-01-01T00:00:50, 5, 1, 2, 9]",
        "+I[Hello, 60, 1970-01-01T00:01, 6, 2, 2, 11]",
        "+I[Hello, 65, 1970-01-01T00:01:05, 65, 2, 2, 12]",
        "+I[Hello, 90, 1970-01-01T00:01:30, 9, 1, 1, 6]",
        "+I[Hello, 95, 1970-01-01T00:01:35, 18, 2, 2, 12]",
        "+I[Hello World, 100, 1970-01-01T00:01:40, 7, 1, 1, 7]",
        "+I[Hello, 99, 1970-01-01T00:01:39, 15, 3, 3, 31]",
        "+I[Hello World, 110, 1970-01-01T00:01:50, 17, 2, 2, 14]",
        "+I[Hello World, 140, 1970-01-01T00:02:20, 18, 1, 1, 7]",
        "+I[Hello, 53, 1970-01-01T00:00:53, 15, 1, 1, 19]",
        "+I[Hello World, 150, 1970-01-01T00:02:30, 8, 2, 2, 15]",
        "+I[Hello World, 200, 1970-01-01T00:03:20, 20, 1, 1, 20]"
    };
    private static final String[] AFTER_RESTORE_OUTPUT_WITH_OUT_OF_ORDER_RECORDS = {
        "+I[Hello, 13, 1970-01-01T00:00:13, 1, 0, 1, 1]",
        "+I[Hello, 19, 1970-01-01T00:00:19, 15, 0, 2, 2]",
        "+I[Hello, 33, 1970-01-01T00:00:33, 1, 1, 1, 17]",
        "+I[Hello, 37, 1970-01-01T00:00:37, 15, 2, 2, 36]",
        "+I[Hello, 52, 1970-01-01T00:00:52, 15, 1, 1, 19]",
        "+I[Hello World, 202, 1970-01-01T00:03:22, 20, 2, 2, 40]"
    };

    private static final String[] BEFORE_RESTORE_NON_PARTITIONED_DATA_WITH_OUT_OF_ORDER_RECORDS = {
        "+I[Hello, 10, 1970-01-01T00:00:10, 1, 0, 1, 1]",
        "+I[Hello, 15, 1970-01-01T00:00:15, 15, 0, 2, 2]",
        "+I[Hello, 16, 1970-01-01T00:00:16, 16, 0, 3, 3]",
        "+I[Hello, 20, 1970-01-01T00:00:20, 2, 0, 4, 5]",
        "+I[Hello, 30, 1970-01-01T00:00:30, 3, 0, 2, 5]",
        "+I[Hello, 40, 1970-01-01T00:00:40, 4, 0, 2, 7]",
        "+I[Hello, 50, 1970-01-01T00:00:50, 5, 1, 2, 9]",
        "+I[Hello, 60, 1970-01-01T00:01, 6, 2, 2, 11]",
        "+I[Hello, 65, 1970-01-01T00:01:05, 65, 2, 2, 12]",
        "+I[Hello, 90, 1970-01-01T00:01:30, 9, 1, 1, 6]",
        "+I[Hello, 95, 1970-01-01T00:01:35, 18, 2, 2, 12]",
        "+I[Hello World, 100, 1970-01-01T00:01:40, 7, 3, 3, 19]",
        "+I[Hello World, 110, 1970-01-01T00:01:50, 17, 2, 2, 14]",
        "+I[Hello World, 140, 1970-01-01T00:02:20, 18, 1, 1, 7]",
        "+I[Hello World, 150, 1970-01-01T00:02:30, 8, 2, 2, 15]",
        "+I[Hello World, 200, 1970-01-01T00:03:20, 20, 1, 1, 20]"
    };

    public static final TableTestProgram OVER_AGGREGATE_TIME_BOUNDED_PARTITIONED_ROWS =
            getTableTestProgram(
                    "over-aggregate-bounded-partitioned-rows",
                    "validates over aggregate node with time range and partitioning",
                    "PARTITION BY c ORDER BY rowtime RANGE BETWEEN INTERVAL '10' SECOND PRECEDING AND CURRENT ROW",
                    SOURCE,
                    BEFORE_RESTORE_DATA,
                    AFTER_RESTORE_DATA);

    public static final TableTestProgram
            OVER_AGGREGATE_TIME_BOUNDED_PARTITIONED_ROWS_WITH_OUT_OF_ORDER_RECORDS =
                    getTableTestProgram(
                            "over-aggregate-bounded-partitioned-rows-with-out-of-order-records",
                            "validates over aggregate node with time range and partitioning",
                            "PARTITION BY c ORDER BY rowtime RANGE BETWEEN INTERVAL '10' SECOND PRECEDING AND CURRENT ROW",
                            SOURCE_WITH_OUT_OF_ORDER_RECORDS,
                            BEFORE_RESTORE_DATA_WITH_OUT_OF_ORDER_RECORDS,
                            AFTER_RESTORE_OUTPUT_WITH_OUT_OF_ORDER_RECORDS);

    public static final TableTestProgram OVER_AGGREGATE_TIME_BOUNDED_NON_PARTITIONED_ROWS =
            getTableTestProgram(
                    "over-aggregate-bounded-non-partitioned-rows",
                    "validates over aggregate node with time range and no partitioning",
                    "ORDER BY rowtime RANGE BETWEEN INTERVAL '10' SECOND PRECEDING AND CURRENT ROW",
                    SOURCE,
                    BEFORE_RESTORE_NON_PARTITIONED_DATA,
                    AFTER_RESTORE_DATA);

    public static final TableTestProgram
            OVER_AGGREGATE_TIME_BOUNDED_NON_PARTITIONED_ROWS_WITH_OUT_OF_ORDER_RECORDS =
                    getTableTestProgram(
                            "over-aggregate-bounded-non-partitioned-rows-with-out-of-order-records",
                            "validates over aggregate node with time range and no partitioning",
                            "ORDER BY rowtime RANGE BETWEEN INTERVAL '10' SECOND PRECEDING AND CURRENT ROW",
                            SOURCE_WITH_OUT_OF_ORDER_RECORDS,
                            BEFORE_RESTORE_NON_PARTITIONED_DATA_WITH_OUT_OF_ORDER_RECORDS,
                            AFTER_RESTORE_DATA);

    private static final String[] BEFORE_RESTORE_DATA_UNBOUNDED = {
        "+I[Hello, 10, 1970-01-01T00:00:10, 1, 0, 1, 1]",
        "+I[Hello, 15, 1970-01-01T00:00:15, 15, 0, 2, 2]",
        "+I[Hello, 16, 1970-01-01T00:00:16, 16, 0, 3, 3]",
        "+I[Hello, 19, 1970-01-01T00:00:19, 15, 0, 4, 4]",
        "+I[Hello, 20, 1970-01-01T00:00:20, 2, 0, 5, 6]",
        "+I[Hello, 21, 1970-01-01T00:00:21, 3, 0, 6, 8]",
        "+I[Hello, 30, 1970-01-01T00:00:30, 3, 0, 7, 11]",
        "+I[Hello, 33, 1970-01-01T00:00:33, 1, 1, 8, 28]",
        "+I[Hello, 37, 1970-01-01T00:00:37, 15, 2, 9, 47]",
        "+I[Hello, 40, 1970-01-01T00:00:40, 4, 2, 10, 51]",
        "+I[Hello, 50, 1970-01-01T00:00:50, 5, 3, 11, 56]",
        "+I[Hello, 51, 1970-01-01T00:00:51, 15, 4, 12, 75]",
        "+I[Hello, 52, 1970-01-01T00:00:52, 15, 5, 13, 94]",
        "+I[Hello, 53, 1970-01-01T00:00:53, 15, 6, 14, 113]",
        "+I[Hello, 60, 1970-01-01T00:01, 6, 7, 15, 119]",
        "+I[Hello, 65, 1970-01-01T00:01:05, 65, 8, 16, 125]",
        "+I[Hello, 90, 1970-01-01T00:01:30, 9, 9, 17, 131]",
        "+I[Hello, 92, 1970-01-01T00:01:32, 9, 10, 18, 138]",
        "+I[Hello, 99, 1970-01-01T00:01:39, 15, 11, 19, 157]",
        "+I[Hello World, 100, 1970-01-01T00:01:40, 7, 1, 1, 7]",
        "+I[Hello World, 110, 1970-01-01T00:01:50, 17, 2, 2, 14]",
        "+I[Hello World, 140, 1970-01-01T00:02:20, 18, 3, 3, 21]",
        "+I[Hello World, 150, 1970-01-01T00:02:30, 8, 4, 4, 29]",
        "+I[Hello World, 200, 1970-01-01T00:03:20, 20, 5, 5, 49]"
    };

    private static final String[] AFTER_RESTORE_DATA_UNBOUNDED = {
        "+I[Hello World, 202, 1970-01-01T00:03:22, 20, 6, 6, 69]"
    };

    private static final String[] BEFORE_RESTORE_DATA_UNBOUNDED_WITH_OUT_OF_ORDER_RECORDS = {
        "+I[Hello, 10, 1970-01-01T00:00:10, 1, 0, 1, 1]",
        "+I[Hello, 15, 1970-01-01T00:00:15, 15, 0, 2, 2]",
        "+I[Hello, 16, 1970-01-01T00:00:16, 16, 0, 3, 3]",
        "+I[Hello, 20, 1970-01-01T00:00:20, 2, 0, 4, 5]",
        "+I[Hello, 30, 1970-01-01T00:00:30, 3, 0, 5, 8]",
        "+I[Hello, 40, 1970-01-01T00:00:40, 4, 0, 6, 12]",
        "+I[Hello, 50, 1970-01-01T00:00:50, 5, 1, 7, 17]",
        "+I[Hello, 60, 1970-01-01T00:01, 6, 2, 8, 23]",
        "+I[Hello, 65, 1970-01-01T00:01:05, 65, 3, 9, 29]",
        "+I[Hello, 90, 1970-01-01T00:01:30, 9, 4, 10, 35]",
        "+I[Hello, 95, 1970-01-01T00:01:35, 18, 5, 11, 41]",
        "+I[Hello World, 100, 1970-01-01T00:01:40, 7, 1, 1, 7]",
        "+I[Hello World, 110, 1970-01-01T00:01:50, 17, 2, 2, 14]",
        "+I[Hello World, 140, 1970-01-01T00:02:20, 18, 3, 3, 21]",
        "+I[Hello World, 150, 1970-01-01T00:02:30, 8, 4, 4, 29]",
        "+I[Hello World, 200, 1970-01-01T00:03:20, 20, 5, 5, 49]"
    };

    private static final String[] AFTER_RESTORE_DATA_UNBOUNDED_WITH_OUT_OF_ORDER_RECORDS = {
        "+I[Hello World, 150, 1970-01-01T00:02:30, 8, 6, 6, 57]",
        "+I[Hello World, 151, 1970-01-01T00:02:31, 8, 7, 7, 65]",
        "+I[Hello World, 202, 1970-01-01T00:03:22, 20, 8, 8, 85]"
    };

    public static final TableTestProgram OVER_AGGREGATE_UNBOUNDED_PARTITIONED_ROWS =
            getTableTestProgram(
                    "over-aggregate-unbounded-partitioned-rows",
                    "validates over aggregate node with no bounds and partitioning",
                    "PARTITION BY c ORDER BY rowtime RANGE UNBOUNDED PRECEDING",
                    SOURCE,
                    BEFORE_RESTORE_DATA_UNBOUNDED,
                    AFTER_RESTORE_DATA_UNBOUNDED);

    public static final TableTestProgram
            OVER_AGGREGATE_UNBOUNDED_PARTITIONED_ROWS_WITH_OUT_OF_ORDER_RECORDS =
                    getTableTestProgram(
                            "over-aggregate-unbounded-partitioned-rows-with-out-of-order-records",
                            "validates over aggregate node with no bounds and partitioning",
                            "PARTITION BY c ORDER BY rowtime RANGE UNBOUNDED PRECEDING",
                            SOURCE_WITH_OUT_OF_ORDER_RECORDS,
                            BEFORE_RESTORE_DATA_UNBOUNDED_WITH_OUT_OF_ORDER_RECORDS,
                            AFTER_RESTORE_DATA_UNBOUNDED_WITH_OUT_OF_ORDER_RECORDS);

    private static final String[] BEFORE_RESTORE_DATA_PRECEDING_ROWS = {
        "+I[Hello, 10, 1970-01-01T00:00:10, 1, 0, 1, 1]",
        "+I[Hello, 15, 1970-01-01T00:00:15, 15, 0, 2, 2]",
        "+I[Hello, 16, 1970-01-01T00:00:16, 16, 0, 3, 3]",
        "+I[Hello, 19, 1970-01-01T00:00:19, 15, 0, 4, 4]",
        "+I[Hello, 20, 1970-01-01T00:00:20, 2, 0, 5, 6]",
        "+I[Hello, 21, 1970-01-01T00:00:21, 3, 0, 6, 8]",
        "+I[Hello, 30, 1970-01-01T00:00:30, 3, 0, 6, 10]",
        "+I[Hello, 33, 1970-01-01T00:00:33, 1, 1, 6, 26]",
        "+I[Hello, 37, 1970-01-01T00:00:37, 15, 2, 6, 44]",
        "+I[Hello, 40, 1970-01-01T00:00:40, 4, 2, 6, 47]",
        "+I[Hello, 50, 1970-01-01T00:00:50, 5, 3, 6, 50]",
        "+I[Hello, 51, 1970-01-01T00:00:51, 15, 4, 6, 67]",
        "+I[Hello, 52, 1970-01-01T00:00:52, 15, 5, 6, 83]",
        "+I[Hello, 53, 1970-01-01T00:00:53, 15, 5, 6, 85]",
        "+I[Hello, 60, 1970-01-01T00:01, 6, 5, 6, 72]",
        "+I[Hello, 65, 1970-01-01T00:01:05, 65, 6, 6, 74]",
        "+I[Hello, 90, 1970-01-01T00:01:30, 9, 6, 6, 75]",
        "+I[Hello, 92, 1970-01-01T00:01:32, 9, 6, 6, 63]",
        "+I[Hello, 99, 1970-01-01T00:01:39, 15, 6, 6, 63]",
        "+I[Hello World, 100, 1970-01-01T00:01:40, 7, 1, 1, 7]",
        "+I[Hello World, 110, 1970-01-01T00:01:50, 17, 2, 2, 14]",
        "+I[Hello World, 140, 1970-01-01T00:02:20, 18, 3, 3, 21]",
        "+I[Hello World, 150, 1970-01-01T00:02:30, 8, 4, 4, 29]",
        "+I[Hello World, 200, 1970-01-01T00:03:20, 20, 5, 5, 49]"
    };

    private static final String[] BEFORE_RESTORE_DATA_PRECEDING_ROWS_WITH_OUT_OF_ORDER_RECORDS = {
        "+I[Hello, 10, 1970-01-01T00:00:10, 1, 0, 1, 1]",
        "+I[Hello, 15, 1970-01-01T00:00:15, 15, 0, 2, 2]",
        "+I[Hello, 16, 1970-01-01T00:00:16, 16, 0, 3, 3]",
        "+I[Hello, 20, 1970-01-01T00:00:20, 2, 0, 4, 5]",
        "+I[Hello, 30, 1970-01-01T00:00:30, 3, 0, 5, 8]",
        "+I[Hello, 40, 1970-01-01T00:00:40, 4, 0, 6, 12]",
        "+I[Hello, 50, 1970-01-01T00:00:50, 5, 1, 6, 16]",
        "+I[Hello, 60, 1970-01-01T00:01, 6, 2, 6, 21]",
        "+I[Hello, 65, 1970-01-01T00:01:05, 65, 3, 6, 26]",
        "+I[Hello, 90, 1970-01-01T00:01:30, 9, 4, 6, 30]",
        "+I[Hello, 95, 1970-01-01T00:01:35, 18, 5, 6, 33]",
        "+I[Hello World, 100, 1970-01-01T00:01:40, 7, 1, 1, 7]",
        "+I[Hello, 99, 1970-01-01T00:01:39, 15, 6, 6, 48]",
        "+I[Hello World, 110, 1970-01-01T00:01:50, 17, 2, 2, 14]",
        "+I[Hello World, 140, 1970-01-01T00:02:20, 18, 3, 3, 21]",
        "+I[Hello World, 150, 1970-01-01T00:02:30, 8, 4, 4, 29]",
        "+I[Hello World, 200, 1970-01-01T00:03:20, 20, 5, 5, 49]"
    };

    private static final String[] AFTER_RESTORE_DATA_PRECEDING_ROWS = {
        "+I[Hello World, 202, 1970-01-01T00:03:22, 20, 6, 6, 69]"
    };

    private static final String[] AFTER_RESTORE_DATA_PRECEDING_ROWS_WITH_OUT_OF_ORDER_RECORDS = {
        "+I[Hello World, 202, 1970-01-01T00:03:22, 20, 6, 6, 69]"
    };

    public static final TableTestProgram OVER_AGGREGATE_ROW_BOUNDED_PARTITIONED_PRECEDING_ROWS =
            getTableTestProgram(
                    "over-aggregate-bounded-partitioned-preceding-rows",
                    "validates over aggregate node partitioned and bounded by prior rows",
                    "PARTITION BY c ORDER BY rowtime ROWS BETWEEN 5 preceding AND CURRENT ROW",
                    SOURCE,
                    BEFORE_RESTORE_DATA_PRECEDING_ROWS,
                    AFTER_RESTORE_DATA_PRECEDING_ROWS);

    public static final TableTestProgram
            OVER_AGGREGATE_ROW_BOUNDED_PARTITIONED_PRECEDING_ROWS_WITH_OUT_OF_ORDER_RECORDS =
                    getTableTestProgram(
                            "over-aggregate-bounded-partitioned-preceding-rows-with-out-of-order-records",
                            "validates over aggregate node partitioned and bounded by prior rows",
                            "PARTITION BY c ORDER BY rowtime ROWS BETWEEN 5 preceding AND CURRENT ROW",
                            SOURCE_WITH_OUT_OF_ORDER_RECORDS,
                            BEFORE_RESTORE_DATA_PRECEDING_ROWS_WITH_OUT_OF_ORDER_RECORDS,
                            AFTER_RESTORE_DATA_PRECEDING_ROWS_WITH_OUT_OF_ORDER_RECORDS);

    /**
     * Regression test for FLINK-25802: RANGE OVER with TIMESTAMP ORDER BY. Uses TIMESTAMP(6) with a
     * sub-millisecond row to verify that the range comparator uses microsecond precision: row 3 is
     * 10s+600µs after row 1, so row 1 falls just outside row 3's 10-second window (count=2, not 3).
     */
    public static final TableTestProgram OVER_AGGREGATE_RANGE_TIMESTAMP =
            TableTestProgram.of(
                            "over-aggregate-batch-range-timestamp",
                            "RANGE OVER with TIMESTAMP(6) ORDER BY")
                    .setupTableSource(
                            SourceTestStep.newBuilder("timestamp_range_source")
                                    .addSchema("ts TIMESTAMP(6)", "val INT")
                                    .producedValues(
                                            Row.of(LocalDateTime.of(2021, 1, 1, 0, 0, 0, 0), 1),
                                            Row.of(LocalDateTime.of(2021, 1, 1, 0, 0, 5, 0), 2),
                                            Row.of(
                                                    LocalDateTime.of(2021, 1, 1, 0, 0, 10, 600_000),
                                                    3))
                                    .build())
                    .setupTableSink(
                            SinkTestStep.newBuilder("timestamp_range_sink")
                                    .addSchema("val INT", "cnt BIGINT")
                                    .consumedValues(Row.of(1, 1L), Row.of(2, 2L), Row.of(3, 2L))
                                    .build())
                    .runSql(
                            "INSERT INTO timestamp_range_sink"
                                    + " SELECT val, COUNT(val) OVER (ORDER BY ts"
                                    + " RANGE BETWEEN INTERVAL '10' SECOND PRECEDING"
                                    + " AND CURRENT ROW)"
                                    + " FROM timestamp_range_source")
                    .build();

    /**
     * Regression test for FLINK-30499: RANGE OVER with TIMESTAMP_LTZ(3) ORDER BY failed to compile.
     */
    public static final TableTestProgram OVER_AGGREGATE_RANGE_TIMESTAMP_LTZ =
            TableTestProgram.of(
                            "over-aggregate-batch-range-timestamp-ltz",
                            "RANGE OVER with TIMESTAMP_LTZ(3) ORDER BY")
                    .setupTableSource(
                            SourceTestStep.newBuilder("timestamp_ltz_range_source")
                                    .addSchema("ts TIMESTAMP_LTZ(3)", "val INT")
                                    .producedValues(
                                            Row.of(Instant.parse("2021-01-01T00:00:00Z"), 1),
                                            Row.of(Instant.parse("2021-01-01T00:00:05Z"), 2),
                                            Row.of(Instant.parse("2021-01-01T00:00:12Z"), 3))
                                    .build())
                    .setupTableSink(
                            SinkTestStep.newBuilder("timestamp_ltz_range_sink")
                                    .addSchema("val INT", "cnt BIGINT")
                                    .consumedValues(Row.of(1, 1L), Row.of(2, 2L), Row.of(3, 2L))
                                    .build())
                    .runSql(
                            "INSERT INTO timestamp_ltz_range_sink"
                                    + " SELECT val, COUNT(val) OVER (ORDER BY ts"
                                    + " RANGE BETWEEN INTERVAL '10' SECOND PRECEDING"
                                    + " AND CURRENT ROW)"
                                    + " FROM timestamp_ltz_range_source")
                    .build();

    /**
     * Includes NOT NULL keys, because the last order key in the buffer starts as NULL for them too.
     */
    public static final TableTestProgram OVER_AGGREGATE_RANK_ORDER_KEY_TYPES =
            getRankTestProgram(
                    "over-aggregate-batch-rank-order-key-types",
                    "RANK, DENSE_RANK and PERCENT_RANK with order keys of various types",
                    "CAST(TO_TIMESTAMP_LTZ(b, 3) AS TIMESTAMP_LTZ(3))",
                    "CAST(CAST(b AS STRING) AS BYTES)",
                    "b * INTERVAL '1' SECOND",
                    "b * INTERVAL '1' MONTH",
                    "ARRAY[b]",
                    "CAST(ROW(b, b) AS ROW<x INT, y INT>)",
                    "COALESCE(b, 0)",
                    "COALESCE(CAST(b AS STRING), '')",
                    "CAST(COALESCE(b, 0) AS DECIMAL(20, 0))",
                    "CAST(TO_TIMESTAMP_LTZ(COALESCE(b, 0), 3) AS TIMESTAMP_LTZ(9))");

    /**
     * One partition, so the NULL key can only replace a non-NULL one in the buffer when a row is
     * accumulated, not when the next partition starts.
     */
    public static final TableTestProgram OVER_AGGREGATE_RANK_NULLABLE_ARRAY_AND_ROW =
            TableTestProgram.of(
                            "over-aggregate-batch-rank-nullable-array-and-row",
                            "RANK, DENSE_RANK and PERCENT_RANK with nullable ARRAY and ROW"
                                    + " ORDER BY ... NULLS LAST")
                    .setupTableSource(
                            SourceTestStep.newBuilder("rank_nullable_source")
                                    .addSchema("a INT", "b INT")
                                    .producedValues(Row.of(1, 1000), Row.of(1, null))
                                    .build())
                    .setupTableSink(
                            SinkTestStep.newBuilder("rank_nullable_sink")
                                    .addSchema(
                                            "b INT",
                                            "r0 BIGINT",
                                            "d0 BIGINT",
                                            "p0 DOUBLE",
                                            "r1 BIGINT",
                                            "d1 BIGINT",
                                            "p1 DOUBLE")
                                    .consumedValues(
                                            Row.of(1000, 1L, 1L, 0.0, 1L, 1L, 0.0),
                                            Row.of(null, 2L, 2L, 1.0, 2L, 2L, 1.0))
                                    .build())
                    .runSql(
                            "INSERT INTO rank_nullable_sink SELECT b,"
                                    + " RANK() OVER w0, DENSE_RANK() OVER w0, PERCENT_RANK() OVER w0,"
                                    + " RANK() OVER w1, DENSE_RANK() OVER w1, PERCENT_RANK() OVER w1"
                                    + " FROM rank_nullable_source"
                                    + " WINDOW w0 AS (PARTITION BY a ORDER BY"
                                    + " CASE WHEN b IS NULL THEN CAST(NULL AS ARRAY<INT>)"
                                    + " ELSE ARRAY[b] END NULLS LAST),"
                                    + " w1 AS (PARTITION BY a ORDER BY"
                                    + " CASE WHEN b IS NULL THEN CAST(NULL AS ROW<x INT, y INT>)"
                                    + " ELSE CAST(ROW(b, b) AS ROW<x INT, y INT>) END NULLS LAST)")
                    .build();

    /** One row per partition, because rows of a partition may or may not tie on PROCTIME(). */
    public static final TableTestProgram OVER_AGGREGATE_RANK_PROCTIME =
            TableTestProgram.of(
                            "over-aggregate-batch-rank-proctime",
                            "RANK, DENSE_RANK and PERCENT_RANK with PROCTIME() ORDER BY")
                    .setupTableSource(
                            SourceTestStep.newBuilder("rank_proctime_source")
                                    .addSchema("a INT")
                                    .producedValues(Row.of(1), Row.of(2))
                                    .build())
                    .setupTableSink(
                            SinkTestStep.newBuilder("rank_proctime_sink")
                                    .addSchema("a INT", "r BIGINT", "d BIGINT", "p DOUBLE")
                                    .consumedValues(Row.of(1, 1L, 1L, 0.0), Row.of(2, 1L, 1L, 0.0))
                                    .build())
                    .runSql(
                            "INSERT INTO rank_proctime_sink SELECT a,"
                                    + " RANK() OVER w, DENSE_RANK() OVER w, PERCENT_RANK() OVER w"
                                    + " FROM rank_proctime_source"
                                    + " WINDOW w AS (PARTITION BY a ORDER BY PROCTIME())")
                    .build();

    /** Every order key has to order the rows of a partition like b, with NULL first. */
    private static TableTestProgram getRankTestProgram(
            final String id, final String description, final String... orderKeys) {
        final List<String> sinkSchema = new ArrayList<>(List.of("a INT", "b INT"));
        final StringBuilder select = new StringBuilder("a, b");
        for (int i = 0; i < orderKeys.length; i++) {
            sinkSchema.addAll(
                    List.of("r" + i + " BIGINT", "d" + i + " BIGINT", "p" + i + " DOUBLE"));
            for (String function : List.of("RANK", "DENSE_RANK", "PERCENT_RANK")) {
                select.append(
                        String.format(
                                ", %s() OVER (PARTITION BY a ORDER BY %s)",
                                function, orderKeys[i]));
            }
        }

        return TableTestProgram.of(id, description)
                .setupTableSource(
                        SourceTestStep.newBuilder("rank_source")
                                .addSchema("a INT", "b INT")
                                .producedValues(
                                        Row.of(1, 1000),
                                        Row.of(1, 1000),
                                        Row.of(1, 2000),
                                        Row.of(2, null),
                                        Row.of(2, 3000))
                                .build())
                .setupTableSink(
                        SinkTestStep.newBuilder("rank_sink")
                                .addSchema(sinkSchema.toArray(new String[0]))
                                .consumedValues(
                                        rankRow(orderKeys.length, 1, 1000, 1L, 1L, 0.0),
                                        rankRow(orderKeys.length, 1, 1000, 1L, 1L, 0.0),
                                        rankRow(orderKeys.length, 1, 2000, 3L, 2L, 1.0),
                                        rankRow(orderKeys.length, 2, null, 1L, 1L, 0.0),
                                        rankRow(orderKeys.length, 2, 3000, 2L, 2L, 1.0))
                                .build())
                .runSql("INSERT INTO rank_sink SELECT " + select + " FROM rank_source")
                .build();
    }

    private static Row rankRow(
            final int orderKeyCount,
            final Integer a,
            final Integer b,
            final long rank,
            final long denseRank,
            final double percentRank) {
        final List<Object> fields = new ArrayList<>(Arrays.asList(a, b));
        for (int i = 0; i < orderKeyCount; i++) {
            fields.addAll(List.of(rank, denseRank, percentRank));
        }
        return Row.of(fields.toArray());
    }

    private static SourceTestStep getSourceTestStep(Row[] data, Row[] afterData) {
        return SourceTestStep.newBuilder("MyTable")
                .addSchema(
                        "ts bigint",
                        "a bigint",
                        "b int",
                        "c string",
                        "rowtime as TO_TIMESTAMP(FROM_UNIXTIME(ts))",
                        "watermark for rowtime as rowtime")
                .producedBeforeRestore(data)
                .producedAfterRestore(afterData)
                .build();
    }

    private static TableTestProgram getTableTestProgram(
            final String id,
            final String description,
            final String windowSql,
            final SourceTestStep source,
            final String[] beforeRows,
            final String[] afterRows) {
        final String sql =
                String.format(
                        "INSERT INTO MySink SELECT "
                                + "  c, ts, rowtime, b,"
                                + "  LTCNT(a, CAST('4' AS BIGINT)) OVER w,"
                                + "  COUNT(a) OVER w,"
                                + "  SUM(a) OVER w"
                                + " FROM MyTable"
                                + " WINDOW w as (%s)",
                        windowSql);

        return TableTestProgram.of(id, description)
                .setupConfig(LOCAL_TIME_ZONE, "UTC")
                .setupTemporarySystemFunction(
                        "LTCNT", JavaUserDefinedAggFunctions.LargerThanCount.class)
                .setupTableSource(source)
                .setupTableSink(
                        SinkTestStep.newBuilder("MySink")
                                .addSchema(
                                        "a string",
                                        "ts bigint",
                                        "rowtime TIMESTAMP(3)",
                                        "b int",
                                        "c bigint",
                                        "d bigint",
                                        "e bigint")
                                .consumedBeforeRestore(beforeRows)
                                .consumedAfterRestore(afterRows)
                                .build())
                .runSql(sql)
                .build();
    }
}
