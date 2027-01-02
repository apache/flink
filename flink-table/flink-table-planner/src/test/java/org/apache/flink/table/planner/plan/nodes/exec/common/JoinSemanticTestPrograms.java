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

package org.apache.flink.table.planner.plan.nodes.exec.common;

import org.apache.flink.table.api.config.OptimizerConfigOptions;
import org.apache.flink.table.planner.plan.nodes.exec.stream.StreamExecJoin;
import org.apache.flink.table.test.program.SinkTestStep;
import org.apache.flink.table.test.program.SourceTestStep;
import org.apache.flink.table.test.program.TableTestProgram;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;

import java.util.stream.IntStream;

/** {@link TableTestProgram} definitions for semantic testing {@link StreamExecJoin}. */
public class JoinSemanticTestPrograms {
    public static final TableTestProgram OUTER_JOIN_CHANGELOG_TEST =
            TableTestProgram.of("join-duplicate-emission-bug", "bug with CTE and left join")
                    .setupTableSource(
                            SourceTestStep.newBuilder("upsert_table_with_duplicates")
                                    .addSchema(
                                            "`execution_plan_id` VARCHAR(2147483647) NOT NULL",
                                            "`workflow_id` VARCHAR(2147483647) NOT NULL",
                                            "`event_section_id` VARCHAR(2147483647) NOT NULL",
                                            "CONSTRAINT `PRIMARY` PRIMARY KEY (`execution_plan_id`, `event_section_id`) NOT ENFORCED")
                                    .addOption("changelog-mode", "I, UA,D")
                                    .producedValues(
                                            IntStream.range(0, 13)
                                                    .mapToObj(
                                                            i ->
                                                                    Row.ofKind(
                                                                            RowKind.UPDATE_AFTER,
                                                                            "section_id_1",
                                                                            "section_id_2",
                                                                            "section_id_3"))
                                                    .toArray(Row[]::new))
                                    .build())
                    .setupTableSink(
                            SinkTestStep.newBuilder("sink")
                                    .addSchema("event_element_id STRING", "cnt BIGINT")
                                    .testMaterializedData()
                                    .consumedValues(Row.of("pk-1", 1), Row.of("pk-2", 1))
                                    .build())
                    .runSql(
                            "INSERT INTO sink WITH\n"
                                    + "    section_detail as (\n"
                                    + "        SELECT s.event_section_id\n"
                                    + "        \n"
                                    + "        FROM upsert_table_with_duplicates s\n"
                                    + "    ),\n"
                                    + "\n"
                                    + "    event_element as (\n"
                                    + "        SELECT\n"
                                    + "            ed.id as event_element_id\n"
                                    + "        FROM (\n"
                                    + "          SELECT\n"
                                    + "                 'pk-2' id,\n"
                                    + "                 'section_id_3' section_id\n"
                                    + "           UNION ALL\n"
                                    + "          SELECT\n"
                                    + "                 'pk-1' id,\n"
                                    + "                 'section_id_3' section_id\n"
                                    + "        ) ed  \n"
                                    + "        LEFT JOIN\n"
                                    + "            section_detail as s\n"
                                    + "            ON s.event_section_id = ed.section_id\n"
                                    + "    )\n"
                                    + "\n"
                                    + "SELECT  event_element_id, COUNT(*) cnt\n"
                                    + "FROM event_element\n"
                                    + "GROUP BY event_element_id")
                    .build();

    public static final TableTestProgram ANTI_JOIN_ON_NESTED =
            TableTestProgram.of("anti-join-on-nested", "anti join on nested fields")
                    .setupTableSource(
                            SourceTestStep.newBuilder("source_t1")
                                    .addSchema("`ext` ROW<`nested` STRING NOT NULL>")
                                    .producedValues(Row.of(Row.of("test_same")))
                                    .build())
                    .setupTableSource(
                            SourceTestStep.newBuilder("source_t2")
                                    .addSchema(
                                            "`ext` ROW<`nested` ROW<`nested1` ROW<`nested2` STRING NOT NULL>>>")
                                    .producedValues(
                                            Row.of(Row.of(Row.of(Row.of("test_diff")))),
                                            Row.of(Row.of(Row.of(Row.of("test_same")))))
                                    .build())
                    .setupTableSink(
                            SinkTestStep.newBuilder("sink_t")
                                    .addSchema("output STRING")
                                    .testMaterializedData()
                                    .consumedValues("+I[test_diff]")
                                    .build())
                    .runSql(
                            "INSERT INTO sink_t SELECT t2.ext.nested.nested1.nested2 FROM source_t2 t2 WHERE"
                                    + " NOT EXISTS (SELECT 1 FROM source_t1 t1 WHERE t1.ext.nested = t2.ext.nested.nested1.nested2)")
                    .build();

    // --- NOT NULL ROW field, join on nested field ---

    public static final TableTestProgram LEFT_JOIN_NOT_NULL_NESTED_ROW =
            TableTestProgram.of(
                            "left-join-not-null-nested-row",
                            "NOT NULL ROW field from non-preserved side of LEFT JOIN must be nullable")
                    .setupTableSource(
                            SourceTestStep.newBuilder("lj_nn_orders")
                                    .addSchema(
                                            "`order_id` BIGINT NOT NULL",
                                            "PRIMARY KEY (`order_id`) NOT ENFORCED")
                                    .producedValues(Row.of(1L), Row.of(2L))
                                    .build())
                    .setupTableSource(
                            SourceTestStep.newBuilder("lj_nn_details")
                                    .addSchema(
                                            "`r` ROW<`order_id` BIGINT NOT NULL, `name` STRING NOT NULL> NOT NULL",
                                            "PRIMARY KEY (`r`) NOT ENFORCED")
                                    .producedValues(Row.of(Row.of(1L, "first")))
                                    .build())
                    .setupTableSink(
                            SinkTestStep.newBuilder("lj_nn_sink")
                                    .addSchema("order_id BIGINT", "detail_id BIGINT")
                                    .testMaterializedData()
                                    .consumedValues("+I[1, 1]", "+I[2, null]")
                                    .build())
                    .runSql(
                            "INSERT INTO lj_nn_sink "
                                    + "SELECT a.order_id, b.r.order_id "
                                    + "FROM lj_nn_orders a LEFT JOIN lj_nn_details b "
                                    + "ON a.order_id = b.r.order_id")
                    .build();

    public static final TableTestProgram LEFT_JOIN_NOT_NULL_TWO_LEVEL_NESTED_ROW =
            TableTestProgram.of(
                            "left-join-not-null-two-level-nested-row",
                            "NOT NULL field two ROW levels deep from non-preserved side of LEFT JOIN"
                                    + " must be nullable")
                    .setupTableSource(
                            SourceTestStep.newBuilder("lj_nn2_orders")
                                    .addSchema(
                                            "`order_id` BIGINT NOT NULL",
                                            "PRIMARY KEY (`order_id`) NOT ENFORCED")
                                    .producedValues(Row.of(1L), Row.of(2L))
                                    .build())
                    .setupTableSource(
                            SourceTestStep.newBuilder("lj_nn2_details")
                                    .addSchema(
                                            "`detail` ROW<`order_ref` ROW<`order_id` BIGINT NOT NULL> NOT NULL> NOT NULL",
                                            "PRIMARY KEY (`detail`) NOT ENFORCED")
                                    .producedValues(Row.of(Row.of(Row.of(1L))))
                                    .build())
                    .setupTableSink(
                            SinkTestStep.newBuilder("lj_nn2_sink")
                                    .addSchema("order_id BIGINT", "detail_order_id BIGINT")
                                    .testMaterializedData()
                                    .consumedValues("+I[1, 1]", "+I[2, null]")
                                    .build())
                    .runSql(
                            "INSERT INTO lj_nn2_sink "
                                    + "SELECT a.order_id, b.detail.order_ref.order_id "
                                    + "FROM lj_nn2_orders a LEFT JOIN lj_nn2_details b "
                                    + "ON a.order_id = b.detail.order_ref.order_id")
                    .build();

    public static final TableTestProgram LEFT_JOIN_NOT_NULL_THREE_LEVEL_NESTED_ROW =
            TableTestProgram.of(
                            "left-join-not-null-three-level-nested-row",
                            "NOT NULL field three ROW levels deep from non-preserved side of LEFT JOIN"
                                    + " must be nullable")
                    .setupTableSource(
                            SourceTestStep.newBuilder("lj_nn3_orders")
                                    .addSchema(
                                            "`order_id` BIGINT NOT NULL",
                                            "PRIMARY KEY (`order_id`) NOT ENFORCED")
                                    .producedValues(Row.of(1L), Row.of(2L))
                                    .build())
                    .setupTableSource(
                            SourceTestStep.newBuilder("lj_nn3_details")
                                    .addSchema(
                                            "`detail` ROW<`order_ref` ROW<`order_key` ROW<`order_id` BIGINT NOT NULL> NOT NULL> NOT NULL> NOT NULL",
                                            "PRIMARY KEY (`detail`) NOT ENFORCED")
                                    .producedValues(Row.of(Row.of(Row.of(Row.of(1L)))))
                                    .build())
                    .setupTableSink(
                            SinkTestStep.newBuilder("lj_nn3_sink")
                                    .addSchema("order_id BIGINT", "detail_order_id BIGINT")
                                    .testMaterializedData()
                                    .consumedValues("+I[1, 1]", "+I[2, null]")
                                    .build())
                    .runSql(
                            "INSERT INTO lj_nn3_sink "
                                    + "SELECT a.order_id, b.detail.order_ref.order_key.order_id "
                                    + "FROM lj_nn3_orders a LEFT JOIN lj_nn3_details b "
                                    + "ON a.order_id = b.detail.order_ref.order_key.order_id")
                    .build();

    public static final TableTestProgram RIGHT_JOIN_NOT_NULL_NESTED_ROW =
            TableTestProgram.of(
                            "right-join-not-null-nested-row",
                            "NOT NULL ROW field from non-preserved side of RIGHT JOIN must be nullable")
                    .setupTableSource(
                            SourceTestStep.newBuilder("rj_nn_orders")
                                    .addSchema(
                                            "`order_id` BIGINT NOT NULL",
                                            "PRIMARY KEY (`order_id`) NOT ENFORCED")
                                    .producedValues(Row.of(1L), Row.of(2L))
                                    .build())
                    .setupTableSource(
                            SourceTestStep.newBuilder("rj_nn_details")
                                    .addSchema(
                                            "`r` ROW<`order_id` BIGINT NOT NULL, `name` STRING NOT NULL> NOT NULL",
                                            "PRIMARY KEY (`r`) NOT ENFORCED")
                                    .producedValues(Row.of(Row.of(1L, "first")))
                                    .build())
                    .setupTableSink(
                            SinkTestStep.newBuilder("rj_nn_sink")
                                    .addSchema("detail_id BIGINT", "order_id BIGINT")
                                    .testMaterializedData()
                                    .consumedValues("+I[1, 1]", "+I[null, 2]")
                                    .build())
                    .runSql(
                            "INSERT INTO rj_nn_sink "
                                    + "SELECT b.r.order_id, a.order_id "
                                    + "FROM rj_nn_details b RIGHT JOIN rj_nn_orders a "
                                    + "ON a.order_id = b.r.order_id")
                    .build();

    public static final TableTestProgram FULL_JOIN_NOT_NULL_NESTED_ROW =
            TableTestProgram.of(
                            "full-join-not-null-nested-row",
                            "NOT NULL ROW fields from both sides of FULL JOIN must be nullable")
                    .setupTableSource(
                            SourceTestStep.newBuilder("fj_nn_left")
                                    .addSchema(
                                            "`r` ROW<`id` BIGINT NOT NULL> NOT NULL",
                                            "PRIMARY KEY (`r`) NOT ENFORCED")
                                    .producedValues(Row.of(Row.of(1L)), Row.of(Row.of(2L)))
                                    .build())
                    .setupTableSource(
                            SourceTestStep.newBuilder("fj_nn_right")
                                    .addSchema(
                                            "`r` ROW<`id` BIGINT NOT NULL> NOT NULL",
                                            "PRIMARY KEY (`r`) NOT ENFORCED")
                                    .producedValues(Row.of(Row.of(2L)), Row.of(Row.of(3L)))
                                    .build())
                    .setupTableSink(
                            SinkTestStep.newBuilder("fj_nn_sink")
                                    .addSchema("left_id BIGINT", "right_id BIGINT")
                                    .testMaterializedData()
                                    .consumedValues("+I[1, null]", "+I[2, 2]", "+I[null, 3]")
                                    .build())
                    .runSql(
                            "INSERT INTO fj_nn_sink "
                                    + "SELECT a.r.id, b.r.id "
                                    + "FROM fj_nn_left a FULL JOIN fj_nn_right b "
                                    + "ON a.r.id = b.r.id")
                    .build();

    // --- nullable ROW field, join on nested field ---

    public static final TableTestProgram LEFT_JOIN_NULLABLE_NESTED_ROW =
            TableTestProgram.of(
                            "left-join-nullable-nested-row",
                            "nullable ROW field from non-preserved side of LEFT JOIN must be nullable")
                    .setupTableSource(
                            SourceTestStep.newBuilder("lj_n_orders")
                                    .addSchema(
                                            "`order_id` BIGINT NOT NULL",
                                            "PRIMARY KEY (`order_id`) NOT ENFORCED")
                                    .producedValues(Row.of(1L), Row.of(2L))
                                    .build())
                    .setupTableSource(
                            SourceTestStep.newBuilder("lj_n_details")
                                    .addSchema(
                                            "`id` BIGINT NOT NULL",
                                            "`r` ROW<`order_id` BIGINT NOT NULL, `name` STRING>",
                                            "PRIMARY KEY (`id`) NOT ENFORCED")
                                    .producedValues(Row.of(1L, Row.of(1L, "first")))
                                    .build())
                    .setupTableSink(
                            SinkTestStep.newBuilder("lj_n_sink")
                                    .addSchema("order_id BIGINT", "detail_id BIGINT")
                                    .testMaterializedData()
                                    .consumedValues("+I[1, 1]", "+I[2, null]")
                                    .build())
                    .runSql(
                            "INSERT INTO lj_n_sink "
                                    + "SELECT a.order_id, b.r.order_id "
                                    + "FROM lj_n_orders a LEFT JOIN lj_n_details b "
                                    + "ON a.order_id = b.r.order_id")
                    .build();

    public static final TableTestProgram RIGHT_JOIN_NULLABLE_NESTED_ROW =
            TableTestProgram.of(
                            "right-join-nullable-nested-row",
                            "nullable ROW field from non-preserved side of RIGHT JOIN must be nullable")
                    .setupTableSource(
                            SourceTestStep.newBuilder("rj_n_orders")
                                    .addSchema(
                                            "`order_id` BIGINT NOT NULL",
                                            "PRIMARY KEY (`order_id`) NOT ENFORCED")
                                    .producedValues(Row.of(1L), Row.of(2L))
                                    .build())
                    .setupTableSource(
                            SourceTestStep.newBuilder("rj_n_details")
                                    .addSchema(
                                            "`id` BIGINT NOT NULL",
                                            "`r` ROW<`order_id` BIGINT NOT NULL, `name` STRING>",
                                            "PRIMARY KEY (`id`) NOT ENFORCED")
                                    .producedValues(Row.of(1L, Row.of(1L, "first")))
                                    .build())
                    .setupTableSink(
                            SinkTestStep.newBuilder("rj_n_sink")
                                    .addSchema("detail_id BIGINT", "order_id BIGINT")
                                    .testMaterializedData()
                                    .consumedValues("+I[1, 1]", "+I[null, 2]")
                                    .build())
                    .runSql(
                            "INSERT INTO rj_n_sink "
                                    + "SELECT b.r.order_id, a.order_id "
                                    + "FROM rj_n_details b RIGHT JOIN rj_n_orders a "
                                    + "ON a.order_id = b.r.order_id")
                    .build();

    public static final TableTestProgram FULL_JOIN_NULLABLE_NESTED_ROW =
            TableTestProgram.of(
                            "full-join-nullable-nested-row",
                            "nullable ROW fields from both sides of FULL JOIN must be nullable")
                    .setupTableSource(
                            SourceTestStep.newBuilder("fj_n_left")
                                    .addSchema(
                                            "`id` BIGINT NOT NULL",
                                            "`r` ROW<`id` BIGINT NOT NULL>",
                                            "PRIMARY KEY (`id`) NOT ENFORCED")
                                    .producedValues(Row.of(1L, Row.of(1L)), Row.of(2L, Row.of(2L)))
                                    .build())
                    .setupTableSource(
                            SourceTestStep.newBuilder("fj_n_right")
                                    .addSchema(
                                            "`id` BIGINT NOT NULL",
                                            "`r` ROW<`id` BIGINT NOT NULL>",
                                            "PRIMARY KEY (`id`) NOT ENFORCED")
                                    .producedValues(Row.of(2L, Row.of(2L)), Row.of(3L, Row.of(3L)))
                                    .build())
                    .setupTableSink(
                            SinkTestStep.newBuilder("fj_n_sink")
                                    .addSchema("left_id BIGINT", "right_id BIGINT")
                                    .testMaterializedData()
                                    .consumedValues("+I[1, null]", "+I[2, 2]", "+I[null, 3]")
                                    .build())
                    .runSql(
                            "INSERT INTO fj_n_sink "
                                    + "SELECT a.r.id, b.r.id "
                                    + "FROM fj_n_left a FULL JOIN fj_n_right b "
                                    + "ON a.r.id = b.r.id")
                    .build();

    public static final TableTestProgram JOIN_REORDER_FILTER_ON_NULL_GENERATING_SIDE_OF_LEFT_JOIN =
            TableTestProgram.of(
                            "join-reorder-filter-on-null-generating-side-of-left-join",
                            "validates that the filter on the null generating side of a left join"
                                    + " keeps the rows of the left side without a match")
                    .setupConfig(OptimizerConfigOptions.TABLE_OPTIMIZER_JOIN_REORDER_ENABLED, true)
                    .setupTableSource(
                            SourceTestStep.newBuilder("t1")
                                    .addSchema("a1 INT")
                                    .producedValues(Row.of(1), Row.of(2))
                                    .build())
                    .setupTableSource(
                            SourceTestStep.newBuilder("t2")
                                    .addSchema("a2 INT", "b2 INT")
                                    .producedValues(Row.of(1, 5), Row.of(2, 5))
                                    .build())
                    .setupTableSource(
                            SourceTestStep.newBuilder("t3")
                                    .addSchema("a3 INT", "b3 INT")
                                    .producedValues(Row.of(2, 1))
                                    .build())
                    .setupTableSink(
                            SinkTestStep.newBuilder("sink_t")
                                    .addSchema("a1 INT", "a2 INT", "b2 INT", "b3 INT")
                                    .testMaterializedData()
                                    // The filter removes the row of t2 with a2 = 2, so the row of
                                    // t1 with a1 = 2 has no match.
                                    .consumedValues("+I[1, 1, 5, null]", "+I[2, null, null, null]")
                                    .build())
                    .runSql(
                            "INSERT INTO sink_t SELECT a1, a2, b2, b3 FROM t1 LEFT JOIN "
                                    + "(SELECT * FROM t2 LEFT JOIN t3 ON a2 = a3 "
                                    + "WHERE COALESCE(b3, b2) > 3) tab "
                                    + "ON a1 = a2")
                    .build();

    public static final TableTestProgram JOIN_REORDER_INNER_JOIN_ON_NULL_GENERATING_SIDE =
            TableTestProgram.of(
                            "join-reorder-inner-join-on-null-generating-side",
                            "validates that join reorder applies the condition of an inner join"
                                    + " on the null generating side of a left join")
                    .setupConfig(OptimizerConfigOptions.TABLE_OPTIMIZER_JOIN_REORDER_ENABLED, true)
                    .setupTableSource(
                            SourceTestStep.newBuilder("t1")
                                    .addSchema("a1 INT")
                                    .producedValues(Row.of(1), Row.of(2))
                                    .build())
                    .setupTableSource(
                            SourceTestStep.newBuilder("t2")
                                    .addSchema("a2 INT", "b2 INT")
                                    .producedValues(Row.of(1, 5))
                                    .build())
                    .setupTableSource(
                            SourceTestStep.newBuilder("t3")
                                    .addSchema("a3 INT", "b3 INT")
                                    .producedValues(Row.of(1, 3), Row.of(2, 7))
                                    .build())
                    .setupTableSink(
                            SinkTestStep.newBuilder("sink_t")
                                    .addSchema("a1 INT", "a2 INT", "b2 INT", "a3 INT", "b3 INT")
                                    .testMaterializedData()
                                    // b2 is null for the row of t1 with a1 = 2, so b2 > b3 removes
                                    // it.
                                    .consumedValues("+I[1, 1, 5, 1, 3]")
                                    .build())
                    .runSql(
                            "INSERT INTO sink_t SELECT a1, a2, b2, a3, b3 FROM t1 "
                                    + "LEFT JOIN t2 ON a1 = a2 JOIN t3 ON b2 > b3")
                    .build();

    public static final TableTestProgram JOIN_REORDER_RIGHT_JOIN_ON_LEFT_JOIN_OF_CROSS_JOIN =
            TableTestProgram.of(
                            "join-reorder-right-join-on-left-join-of-cross-join",
                            "validates that join reorder applies the conditions of a right join"
                                    + " and of a left join of a cross join on its right side")
                    .setupConfig(OptimizerConfigOptions.TABLE_OPTIMIZER_JOIN_REORDER_ENABLED, true)
                    .setupTableSource(
                            SourceTestStep.newBuilder("t1")
                                    .addSchema("a1 INT", "b1 INT")
                                    .producedValues(Row.of(1, 16), Row.of(2, 1))
                                    .build())
                    .setupTableSource(
                            SourceTestStep.newBuilder("t2")
                                    .addSchema("a2 INT")
                                    .producedValues(Row.of(1), Row.of(2))
                                    .build())
                    .setupTableSource(
                            SourceTestStep.newBuilder("t3")
                                    .addSchema("a3 INT", "b3 INT")
                                    .producedValues(Row.of(1, 15), Row.of(2, 5))
                                    .build())
                    .setupTableSource(
                            SourceTestStep.newBuilder("t5")
                                    .addSchema("b5 INT")
                                    .producedValues(Row.of(10), Row.of(20))
                                    .build())
                    .setupTableSink(
                            SinkTestStep.newBuilder("sink_t")
                                    .addSchema(
                                            "a1 INT", "b1 INT", "a2 INT", "b5 INT", "a3 INT",
                                            "b3 INT")
                                    .testMaterializedData()
                                    .consumedValues(
                                            "+I[null, null, 1, 10, null, null]",
                                            "+I[1, 16, 1, 20, 1, 15]",
                                            "+I[null, null, 2, 10, 2, 5]",
                                            "+I[null, null, 2, 20, 2, 5]")
                                    .build())
                    .runSql(
                            "INSERT INTO sink_t SELECT a1, b1, a2, b5, a3, b3 FROM t1 "
                                    + "RIGHT JOIN ("
                                    + "SELECT * FROM t2 JOIN t5 ON TRUE "
                                    + "LEFT JOIN t3 ON a2 = a3 AND b5 > b3"
                                    + ") t ON a1 = a2 AND b1 > b3")
                    .build();

    public static final TableTestProgram JOIN_REORDER_LEFT_JOIN_ON_TRUE_WITH_CROSS_JOIN =
            TableTestProgram.of(
                            "join-reorder-left-join-on-true-with-cross-join",
                            "validates that join reorder keeps a left join on true that is"
                                    + " followed by a cross join")
                    .setupConfig(OptimizerConfigOptions.TABLE_OPTIMIZER_JOIN_REORDER_ENABLED, true)
                    .setupTableSource(
                            SourceTestStep.newBuilder("t1")
                                    .addSchema("a1 INT")
                                    .producedValues(Row.of(1), Row.of(2))
                                    .build())
                    .setupTableSource(
                            SourceTestStep.newBuilder("t2")
                                    .addSchema("a2 INT")
                                    .producedValues(Row.of(1))
                                    .build())
                    .setupTableSource(
                            SourceTestStep.newBuilder("t3")
                                    .addSchema("a3 INT")
                                    .producedValues(Row.of(3))
                                    .build())
                    .setupTableSink(
                            SinkTestStep.newBuilder("sink_t")
                                    .addSchema("a1 INT", "a2 INT", "a3 INT")
                                    .testMaterializedData()
                                    // The filter removes all rows of t2, so the LEFT JOIN returns
                                    // the rows of t1 with nulls.
                                    .consumedValues("+I[1, null, 3]", "+I[2, null, 3]")
                                    .build())
                    .runSql(
                            "INSERT INTO sink_t SELECT a1, a2, a3 FROM t1 "
                                    + "LEFT JOIN (SELECT * FROM t2 WHERE a2 > 1) t ON TRUE, t3")
                    .build();

    public static final TableTestProgram DISTINCT_ON_CROSS_JOIN_WITH_IS_NULL_FILTER =
            TableTestProgram.of(
                            "distinct-on-cross-join-with-is-null-filter",
                            "DISTINCT over cross join must return empty when filtered side is empty")
                    .setupTableSource(
                            SourceTestStep.newBuilder("cj_left")
                                    .addSchema("v INT")
                                    .producedValues(Row.of(1), Row.of(2))
                                    .build())
                    .setupTableSource(
                            SourceTestStep.newBuilder("cj_right")
                                    .addSchema("v INT")
                                    .producedValues(Row.of(5))
                                    .build())
                    .setupTableSink(
                            SinkTestStep.newBuilder("cj_sink")
                                    .addSchema("a INT", "b INT")
                                    .testMaterializedData()
                                    .consumedValues(new String[0])
                                    .build())
                    .runSql(
                            "INSERT INTO cj_sink "
                                    + "SELECT * FROM (SELECT DISTINCT a.v, x.v AS b FROM cj_left a, cj_right x) "
                                    + "WHERE b IS NULL")
                    .build();

    public static final TableTestProgram DISTINCT_ON_CROSS_JOIN_WITH_EMPTY_LEFT_INPUT =
            TableTestProgram.of(
                            "distinct-on-cross-join-with-empty-left-input",
                            "DISTINCT on right-side values returns no rows when the left input is empty")
                    .setupTableSource(
                            SourceTestStep.newBuilder("dl_left")
                                    .addSchema("v INT")
                                    .producedValues(Row.of(5), Row.of(5))
                                    .build())
                    .setupTableSource(
                            SourceTestStep.newBuilder("dl_right")
                                    .addSchema("v INT")
                                    .producedValues(Row.of(1), Row.of(1), Row.of(2))
                                    .build())
                    .setupTableSink(
                            SinkTestStep.newBuilder("dl_sink")
                                    .addSchema("v INT")
                                    .testMaterializedData()
                                    .consumedValues(new String[0])
                                    .build())
                    .runSql(
                            "INSERT INTO dl_sink "
                                    + "SELECT DISTINCT r.v FROM (SELECT * FROM dl_left WHERE v > 99) l, "
                                    + "dl_right r")
                    .build();

    public static final TableTestProgram GROUPED_COUNT_ON_CROSS_JOIN_WITH_EMPTY_INPUT =
            TableTestProgram.of(
                            "grouped-count-on-cross-join-with-empty-input",
                            "Grouped COUNT over cross join must return empty when ungrouped side is empty")
                    .setupTableSource(
                            SourceTestStep.newBuilder("gc_left")
                                    .addSchema("v INT")
                                    .producedValues(Row.of(1), Row.of(2))
                                    .build())
                    .setupTableSource(
                            SourceTestStep.newBuilder("gc_right")
                                    .addSchema("v INT")
                                    .producedValues(Row.of(5))
                                    .build())
                    .setupTableSink(
                            SinkTestStep.newBuilder("gc_sink")
                                    .addSchema("v INT", "cnt BIGINT")
                                    .testMaterializedData()
                                    .consumedValues(new String[0])
                                    .build())
                    .runSql(
                            "INSERT INTO gc_sink "
                                    + "SELECT a.v, COUNT(*) FROM gc_left a, "
                                    + "(SELECT * FROM gc_right WHERE v > 99) x GROUP BY a.v")
                    .build();

    public static final TableTestProgram GLOBAL_AGG_ON_CROSS_JOIN_WITH_EMPTY_INPUT =
            TableTestProgram.of(
                            "global-agg-on-cross-join-with-empty-input",
                            "Global COUNT/SUM/MIN over cross join with empty input returns (0, null, null) in batch")
                    .setupTableSource(
                            SourceTestStep.newBuilder("ga_left")
                                    .addSchema("v INT")
                                    .producedValues(Row.of(1), Row.of(2))
                                    .build())
                    .setupTableSource(
                            SourceTestStep.newBuilder("ga_right")
                                    .addSchema("v INT")
                                    .producedValues(Row.of(5))
                                    .build())
                    .setupTableSink(
                            SinkTestStep.newBuilder("ga_sink")
                                    .addSchema("cnt BIGINT", "s INT", "m INT")
                                    .testMaterializedData()
                                    .consumedValues("+I[0, null, null]")
                                    .build())
                    .runSql(
                            "INSERT INTO ga_sink "
                                    + "SELECT COUNT(*), SUM(a.v), MIN(a.v) FROM ga_left a, "
                                    + "(SELECT * FROM ga_right WHERE v > 99) x")
                    .build();

    public static final TableTestProgram GLOBAL_COUNTS_ON_CROSS_JOIN_WITH_EMPTY_INPUT =
            TableTestProgram.of(
                            "global-counts-on-cross-join-with-empty-input",
                            "COUNT(*) and COUNT(nullable column) both return zero for an empty cross join")
                    .setupTableSource(
                            SourceTestStep.newBuilder("cnt_left")
                                    .addSchema("a INT")
                                    .producedValues(Row.of(1), Row.of((Integer) null), Row.of(1))
                                    .build())
                    .setupTableSource(
                            SourceTestStep.newBuilder("cnt_right")
                                    .addSchema("v INT")
                                    .producedValues(Row.of(5), Row.of(5))
                                    .build())
                    .setupTableSink(
                            SinkTestStep.newBuilder("cnt_sink")
                                    .addSchema("cnt BIGINT", "cnt_a BIGINT")
                                    .testMaterializedData()
                                    .consumedValues("+I[0, 0]")
                                    .build())
                    .runSql(
                            "INSERT INTO cnt_sink "
                                    + "SELECT COUNT(*), COUNT(a) FROM cnt_left, "
                                    + "(SELECT * FROM cnt_right WHERE v > 99) r")
                    .build();

    public static final TableTestProgram GLOBAL_COUNT_ON_CROSS_JOIN_WITH_EMPTY_SINGLE_ROW_INPUT =
            TableTestProgram.of(
                            "global-count-on-cross-join-with-empty-single-row-input",
                            "Global COUNT(*) over cross join with empty HAVING subquery returns 0 in batch")
                    .setupTableSource(
                            SourceTestStep.newBuilder("gh_left")
                                    .addSchema("v INT")
                                    .producedValues(Row.of(1), Row.of(2))
                                    .build())
                    .setupTableSource(
                            SourceTestStep.newBuilder("gh_right")
                                    .addSchema("v INT")
                                    .producedValues(Row.of(5))
                                    .build())
                    .setupTableSink(
                            SinkTestStep.newBuilder("gh_sink")
                                    .addSchema("cnt BIGINT")
                                    .testMaterializedData()
                                    .consumedValues("+I[0]")
                                    .build())
                    .runSql(
                            "INSERT INTO gh_sink "
                                    + "SELECT COUNT(*) FROM gh_left a, "
                                    + "(SELECT COUNT(*) AS c FROM gh_right HAVING COUNT(*) > 99) x")
                    .build();
}
