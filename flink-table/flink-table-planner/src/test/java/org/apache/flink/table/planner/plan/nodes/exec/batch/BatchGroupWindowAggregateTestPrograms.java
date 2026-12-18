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

import org.apache.flink.table.test.program.SinkTestStep;
import org.apache.flink.table.test.program.SourceTestStep;
import org.apache.flink.table.test.program.TableTestProgram;
import org.apache.flink.types.Row;

import java.time.LocalDateTime;

/**
 * {@link TableTestProgram} definitions for testing {@link BatchExecHashWindowAggregate} and {@link
 * BatchExecSortWindowAggregate}, the batch nodes behind {@code GROUP BY TUMBLE(...)} and {@code
 * GROUP BY HOP(...)}.
 *
 * <p>The window size is stored in the compiled plan as a duration and read back when the plan is
 * loaded, which is the path these programs exercise.
 *
 * <p>Rows are (customer_id, amount, product, order_time), all on 2026-11-18. The aggregate used
 * decides the node: {@code SUM} over a BIGINT has a fixed-size buffer and plans to the hash node,
 * {@code MAX} over a STRING does not and plans to the sort node.
 */
class BatchGroupWindowAggregateTestPrograms {

    private static final Row[] ORDERS_DATA = {
        Row.of(1, 10L, "a", LocalDateTime.of(2026, 11, 18, 10, 3)),
        Row.of(1, 20L, "b", LocalDateTime.of(2026, 11, 18, 10, 7)),
        Row.of(2, 5L, "c", LocalDateTime.of(2026, 11, 18, 10, 12)),
        Row.of(1, 7L, "d", LocalDateTime.of(2026, 11, 18, 10, 21))
    };

    static final TableTestProgram TUMBLE_SUM =
            TableTestProgram.of(
                            "group-window-aggregate-tumble-sum",
                            "validates a batch TUMBLE group window with SUM (hash window aggregate)")
                    .setupTableSource(ordersSource())
                    .setupTableSink(
                            SinkTestStep.newBuilder("sink_t")
                                    .addSchema(
                                            "customer_id INT",
                                            "window_start TIMESTAMP(3)",
                                            "window_end TIMESTAMP(3)",
                                            "total BIGINT")
                                    .consumedValues(
                                            result(1, "10:00", "10:15", "30"),
                                            result(2, "10:00", "10:15", "5"),
                                            result(1, "10:15", "10:30", "7"))
                                    .build())
                    .runSql(
                            "INSERT INTO sink_t "
                                    + "SELECT customer_id, "
                                    + "TUMBLE_START(order_time, INTERVAL '15' MINUTE), "
                                    + "TUMBLE_END(order_time, INTERVAL '15' MINUTE), "
                                    + "SUM(amount) "
                                    + "FROM orders "
                                    + "GROUP BY customer_id, TUMBLE(order_time, INTERVAL '15' MINUTE)")
                    .build();

    static final TableTestProgram HOP_SUM =
            TableTestProgram.of(
                            "group-window-aggregate-hop-sum",
                            "validates a batch HOP group window with SUM (hash window aggregate)")
                    .setupTableSource(ordersSource())
                    .setupTableSink(
                            SinkTestStep.newBuilder("sink_t")
                                    .addSchema(
                                            "customer_id INT",
                                            "window_start TIMESTAMP(3)",
                                            "window_end TIMESTAMP(3)",
                                            "total BIGINT")
                                    .consumedValues(
                                            result(1, "09:50", "10:05", "10"),
                                            result(1, "09:55", "10:10", "30"),
                                            result(1, "10:00", "10:15", "30"),
                                            result(1, "10:05", "10:20", "20"),
                                            result(1, "10:10", "10:25", "7"),
                                            result(1, "10:15", "10:30", "7"),
                                            result(1, "10:20", "10:35", "7"),
                                            result(2, "10:00", "10:15", "5"),
                                            result(2, "10:05", "10:20", "5"),
                                            result(2, "10:10", "10:25", "5"))
                                    .build())
                    .runSql(
                            "INSERT INTO sink_t "
                                    + "SELECT customer_id, "
                                    + "HOP_START(order_time, INTERVAL '5' MINUTE, INTERVAL '15' MINUTE), "
                                    + "HOP_END(order_time, INTERVAL '5' MINUTE, INTERVAL '15' MINUTE), "
                                    + "SUM(amount) "
                                    + "FROM orders "
                                    + "GROUP BY customer_id, "
                                    + "HOP(order_time, INTERVAL '5' MINUTE, INTERVAL '15' MINUTE)")
                    .build();

    static final TableTestProgram TUMBLE_MAX_STRING =
            TableTestProgram.of(
                            "group-window-aggregate-tumble-max-string",
                            "validates a batch TUMBLE group window with MAX over a STRING"
                                    + " (sort window aggregate)")
                    .setupTableSource(ordersSource())
                    .setupTableSink(
                            SinkTestStep.newBuilder("sink_t")
                                    .addSchema(
                                            "customer_id INT",
                                            "window_start TIMESTAMP(3)",
                                            "window_end TIMESTAMP(3)",
                                            "top_product STRING")
                                    .consumedValues(
                                            result(1, "10:00", "10:15", "b"),
                                            result(2, "10:00", "10:15", "c"),
                                            result(1, "10:15", "10:30", "d"))
                                    .build())
                    .runSql(
                            "INSERT INTO sink_t "
                                    + "SELECT customer_id, "
                                    + "TUMBLE_START(order_time, INTERVAL '15' MINUTE), "
                                    + "TUMBLE_END(order_time, INTERVAL '15' MINUTE), "
                                    + "MAX(product) "
                                    + "FROM orders "
                                    + "GROUP BY customer_id, TUMBLE(order_time, INTERVAL '15' MINUTE)")
                    .build();

    private static SourceTestStep ordersSource() {
        return SourceTestStep.newBuilder("orders")
                .addSchema(
                        "customer_id INT",
                        "amount BIGINT",
                        "product STRING",
                        "order_time TIMESTAMP(3)")
                .producedValues(ORDERS_DATA)
                .build();
    }

    private static String result(int customerId, String start, String end, String value) {
        return String.format(
                "+I[%d, 2026-11-18T%s, 2026-11-18T%s, %s]", customerId, start, end, value);
    }

    private BatchGroupWindowAggregateTestPrograms() {}
}
