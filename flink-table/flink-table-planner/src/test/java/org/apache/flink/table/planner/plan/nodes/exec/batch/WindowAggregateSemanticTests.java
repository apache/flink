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

package org.apache.flink.table.planner.plan.nodes.exec.batch;

import org.apache.flink.table.api.Slide;
import org.apache.flink.table.api.Tumble;
import org.apache.flink.table.planner.plan.nodes.exec.testutils.BatchSemanticTestBase;
import org.apache.flink.table.test.program.SinkTestStep;
import org.apache.flink.table.test.program.SourceTestStep;
import org.apache.flink.table.test.program.TableTestProgram;
import org.apache.flink.types.Row;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;

import static org.apache.flink.table.api.Expressions.$;
import static org.apache.flink.table.api.Expressions.lit;

/**
 * Batch semantic tests for {@link BatchExecHashWindowAggregate} with window sizes given as {@link
 * Duration} literals in the Table API.
 */
public class WindowAggregateSemanticTests extends BatchSemanticTestBase {

    private static final SourceTestStep SOURCE =
            SourceTestStep.newBuilder("source_t")
                    .addSchema("name STRING", "a_int INT", "ts TIMESTAMP(3)")
                    .producedValues(
                            Row.of("a", 1, LocalDateTime.parse("2020-10-10T00:00:01")),
                            Row.of("a", 2, LocalDateTime.parse("2020-10-10T00:00:02")),
                            Row.of("a", 5, LocalDateTime.parse("2020-10-10T00:00:04")),
                            Row.of("b", 6, LocalDateTime.parse("2020-10-10T00:00:06")),
                            Row.of("b", 3, LocalDateTime.parse("2020-10-10T00:00:07")),
                            Row.of("a", 3, LocalDateTime.parse("2020-10-10T00:00:08")))
                    .build();

    static final TableTestProgram TUMBLE_WINDOW_DURATION_SIZE =
            TableTestProgram.of(
                            "window-aggregate-tumble-duration-size",
                            "validates tumbling window with a size given as Duration literal")
                    .setupTableSource(SOURCE)
                    .setupTableSink(
                            SinkTestStep.newBuilder("sink_t")
                                    .addSchema(
                                            "name STRING",
                                            "window_start TIMESTAMP(3)",
                                            "window_end TIMESTAMP(3)",
                                            "cnt BIGINT",
                                            "sum_int INT")
                                    .consumedValues(
                                            "+I[a, 2020-10-10T00:00, 2020-10-10T00:00:05, 3, 8]",
                                            "+I[a, 2020-10-10T00:00:05, 2020-10-10T00:00:10, 1, 3]",
                                            "+I[b, 2020-10-10T00:00:05, 2020-10-10T00:00:10, 2, 9]")
                                    .build())
                    .runTableApi(
                            env ->
                                    env.from("source_t")
                                            .window(
                                                    Tumble.over(lit(Duration.ofSeconds(5)))
                                                            .on($("ts"))
                                                            .as("w"))
                                            .groupBy($("name"), $("w"))
                                            .select(
                                                    $("name"),
                                                    $("w").start(),
                                                    $("w").end(),
                                                    $("a_int").count(),
                                                    $("a_int").sum()),
                            "sink_t")
                    .build();

    static final TableTestProgram HOP_WINDOW_DURATION_SIZE =
            TableTestProgram.of(
                            "window-aggregate-hop-duration-size",
                            "validates hopping window with size and slide given as Duration literals")
                    .setupTableSource(SOURCE)
                    .setupTableSink(
                            SinkTestStep.newBuilder("sink_t")
                                    .addSchema(
                                            "name STRING",
                                            "window_start TIMESTAMP(3)",
                                            "window_end TIMESTAMP(3)",
                                            "cnt BIGINT",
                                            "sum_int INT")
                                    .consumedValues(
                                            "+I[a, 2020-10-09T23:59:55, 2020-10-10T00:00:05, 3, 8]",
                                            "+I[a, 2020-10-10T00:00, 2020-10-10T00:00:10, 4, 11]",
                                            "+I[a, 2020-10-10T00:00:05, 2020-10-10T00:00:15, 1, 3]",
                                            "+I[b, 2020-10-10T00:00, 2020-10-10T00:00:10, 2, 9]",
                                            "+I[b, 2020-10-10T00:00:05, 2020-10-10T00:00:15, 2, 9]")
                                    .build())
                    .runTableApi(
                            env ->
                                    env.from("source_t")
                                            .window(
                                                    Slide.over(lit(Duration.ofSeconds(10)))
                                                            .every(lit(Duration.ofSeconds(5)))
                                                            .on($("ts"))
                                                            .as("w"))
                                            .groupBy($("name"), $("w"))
                                            .select(
                                                    $("name"),
                                                    $("w").start(),
                                                    $("w").end(),
                                                    $("a_int").count(),
                                                    $("a_int").sum()),
                            "sink_t")
                    .build();

    @Override
    public List<TableTestProgram> programs() {
        return List.of(TUMBLE_WINDOW_DURATION_SIZE, HOP_WINDOW_DURATION_SIZE);
    }
}
