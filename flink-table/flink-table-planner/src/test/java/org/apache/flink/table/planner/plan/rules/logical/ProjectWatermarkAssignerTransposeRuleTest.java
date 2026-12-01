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

package org.apache.flink.table.planner.plan.rules.logical;

import org.apache.flink.table.api.TableConfig;
import org.apache.flink.table.planner.plan.optimize.program.FlinkChainedProgram;
import org.apache.flink.table.planner.plan.optimize.program.FlinkHepRuleSetProgramBuilder;
import org.apache.flink.table.planner.plan.optimize.program.HEP_RULES_EXECUTION_TYPE;
import org.apache.flink.table.planner.plan.optimize.program.StreamOptimizeContext;
import org.apache.flink.table.planner.runtime.utils.JavaUserDefinedScalarFunctions.JavaFunc5;
import org.apache.flink.table.planner.utils.StreamTableTestUtil;
import org.apache.flink.table.planner.utils.TableTestBase;

import org.apache.calcite.plan.hep.HepMatchOrder;
import org.apache.calcite.tools.RuleSets;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Test for {@link ProjectWatermarkAssignerTransposeRule}. */
class ProjectWatermarkAssignerTransposeRuleTest extends TableTestBase {
    private final StreamTableTestUtil util = streamTestUtil(TableConfig.getDefault());

    @BeforeEach
    void setup() {
        FlinkChainedProgram<StreamOptimizeContext> program = new FlinkChainedProgram<>();

        program.addLast(
                "ProjectWatermarkAssignerTransposeRule",
                FlinkHepRuleSetProgramBuilder.<StreamOptimizeContext>newBuilder()
                        .setHepRulesExecutionType(HEP_RULES_EXECUTION_TYPE.RULE_SEQUENCE())
                        .setHepMatchOrder(HepMatchOrder.BOTTOM_UP)
                        .add(RuleSets.ofList(ProjectWatermarkAssignerTransposeRule.INSTANCE))
                        .build());
        util.replaceStreamProgram(program);

        String ddl1 =
                "CREATE TABLE SimpleTable(\n"
                        + "  a INT,\n"
                        + "  b BIGINT,\n"
                        + "  c TIMESTAMP(3),"
                        + "  d ROW<d1 INT, d2 INT, d3 INT>,\n"
                        + "WATERMARK FOR c AS c"
                        + ") WITH ("
                        + "  'connector' = 'values',\n"
                        + "  'bounded' = 'false'\n"
                        + ")";
        util.tableEnv().executeSql(ddl1);

        String ddl2 =
                "CREATE TABLE VirtualTable("
                        + "  a int,\n"
                        + "  b BIGINT,\n"
                        + "  c ROW<c1 TIMESTAMP(3)>,\n"
                        + "  d AS c.c1 + INTERVAL '5' SECOND,\n"
                        + "WATERMARK FOR d as d - INTERVAL '5' second"
                        + ") WITH ("
                        + "  'connector' = 'values',\n"
                        + "  'bounded' = 'false'\n"
                        + ")";
        util.tableEnv().executeSql(ddl2);

        JavaFunc5.openCalled = false;
        JavaFunc5.closeCalled = false;
        util.addTemporarySystemFunction("myFunc", new JavaFunc5());
        String ddl3 =
                "CREATE TABLE UdfTable("
                        + "  a INT,\n"
                        + "  b TIMESTAMP(3),\n"
                        + "  c INT,\n"
                        + "  d STRING,\n"
                        + "  WATERMARK FOR b AS myFunc(b, c)"
                        + ") WITH ("
                        + "  'connector' = 'values',\n"
                        + "  'bounded' = 'false'\n"
                        + ")";
        util.tableEnv().executeSql(ddl3);

        String ddl4 =
                "CREATE TABLE NestedTable(\n"
                        + "  a int,\n"
                        + "  b BIGINT,\n"
                        + "  c ROW<c1 TIMESTAMP(3), c2 INT>,\n"
                        + "  d AS c.c1 + INTERVAL '5' SECOND,\n"
                        + "WATERMARK FOR d as myFunc(d, c.c2)\n"
                        + ") WITH ("
                        + "  'connector' = 'values',\n"
                        + "  'bounded' = 'false'\n"
                        + ")";
        util.tableEnv().executeSql(ddl4);

        String ddl5 =
                "CREATE TABLE DeepNestedTable(\n"
                        + "  a INT,\n"
                        + "  d_d1 INT,\n"
                        + "  ts TIMESTAMP(3),\n"
                        + "  d ROW<d1 INT NOT NULL, d2 ROW<x INT NOT NULL, y INT> NOT NULL>,\n"
                        + "WATERMARK FOR ts AS ts\n"
                        + ") WITH ("
                        + "  'connector' = 'values',\n"
                        + "  'bounded' = 'false'\n"
                        + ")";
        util.tableEnv().executeSql(ddl5);

        String ddl6 =
                "CREATE TABLE IndependentWatermarkTable(\n"
                        + "  a INT,\n"
                        + "  b INT,\n"
                        + "  ts TIMESTAMP(3),\n"
                        + "  ts2 TIMESTAMP(3),\n"
                        + "WATERMARK FOR ts AS ts2\n"
                        + ") WITH ("
                        + "  'connector' = 'values',\n"
                        + "  'bounded' = 'false'\n"
                        + ")";
        util.tableEnv().executeSql(ddl6);

        String ddl7 =
                "CREATE TABLE CollisionTable(\n"
                        + "  a INT,\n"
                        + "  c_d ROW<e INT, x INT>,\n"
                        + "  c ROW<d_e INT, y INT>,\n"
                        + "  ts TIMESTAMP(3),\n"
                        + "WATERMARK FOR ts AS ts\n"
                        + ") WITH ("
                        + "  'connector' = 'values',\n"
                        + "  'bounded' = 'false'\n"
                        + ")";
        util.tableEnv().executeSql(ddl7);
    }

    @Test
    void simpleTranspose() {
        util.verifyRelPlan("SELECT a, c FROM SimpleTable");
    }

    @Test
    void transposeWithReorder() {
        util.verifyRelPlan("SELECT b, a FROM SimpleTable");
    }

    @Test
    void transposeWithNestedField() {
        util.verifyRelPlan("SELECT b, d.d1, d.d2 FROM SimpleTable");
    }

    @Test
    void complicatedTranspose() {
        util.verifyRelPlan("SELECT d.d1, d.d2 + b FROM SimpleTable");
    }

    @Test
    void transposeExcludeRowTime() {
        util.verifyRelPlan("SELECT SECOND(c) FROM SimpleTable");
    }

    @Test
    void transposeWithIncludeComputedRowTime() {
        util.verifyRelPlan("SELECT a, b, d FROM VirtualTable");
    }

    @Test
    void transposeWithExcludeComputedRowTime() {
        util.verifyRelPlan("SELECT a, b FROM VirtualTable");
    }

    @Test
    void transposeWithExcludeComputedRowTime2() {
        util.verifyRelPlan("SELECT a, b, SECOND(d) FROM VirtualTable");
    }

    @Test
    void transposeWithExcludeComputedRowTime3() {
        util.verifyRelPlan("SELECT a, SECOND(d) FROM NestedTable");
    }

    @Test
    void transposeWithDuplicateColumns() {
        util.verifyRelPlan("SELECT a, b, b as e FROM VirtualTable");
    }

    @Test
    void transposeWithWatermarkWithMultipleInput() {
        util.verifyRelPlan("SELECT a FROM UdfTable");
    }

    @Test
    void transposeWithAllTopLevelFieldsAndPartialNestedField() {
        util.verifyRelPlan("SELECT a, b, c, d.d1 FROM SimpleTable");
    }

    @Test
    void transposeWithWholeAndPartialNestedField() {
        util.verifyRelPlan("SELECT d, d.d1 FROM SimpleTable");
    }

    @Test
    void transposeWithDeepNestedField() {
        util.verifyRelPlan("SELECT a, d.d2.x FROM DeepNestedTable");
    }

    @Test
    void transposeWithNotNullNestedFieldInNullableRow() {
        util.verifyRelPlan("SELECT d.d1 + 1, d.d2.y FROM DeepNestedTable");
    }

    @Test
    void transposeWithWatermarkNotReferencingRowTime() {
        util.verifyRelPlan("SELECT a FROM IndependentWatermarkTable");
    }

    @Test
    void transposeWithNestedFieldNameCollision() {
        util.verifyRelPlan("SELECT d_d1, d.d1 FROM DeepNestedTable");
    }

    @Test
    void transposeWithCollidingNestedFieldNames() {
        util.verifyRelPlan("SELECT c_d.e, c.d_e, c_d.e + c.d_e FROM CollisionTable");
    }
}
