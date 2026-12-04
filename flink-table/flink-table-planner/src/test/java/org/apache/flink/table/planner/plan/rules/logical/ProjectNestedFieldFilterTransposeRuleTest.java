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
import org.apache.flink.table.planner.plan.optimize.program.FlinkHepRuleSetProgramBuilder;
import org.apache.flink.table.planner.plan.optimize.program.FlinkStreamProgram;
import org.apache.flink.table.planner.plan.optimize.program.HEP_RULES_EXECUTION_TYPE;
import org.apache.flink.table.planner.plan.optimize.program.StreamOptimizeContext;
import org.apache.flink.table.planner.utils.StreamTableTestUtil;
import org.apache.flink.table.planner.utils.TableConfigUtils;
import org.apache.flink.table.planner.utils.TableTestBase;

import org.apache.calcite.plan.hep.HepMatchOrder;
import org.apache.calcite.rel.rules.CoreRules;
import org.apache.calcite.tools.RuleSets;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Tests for {@link ProjectNestedFieldFilterTransposeRule}. */
class ProjectNestedFieldFilterTransposeRuleTest extends TableTestBase {

    private final StreamTableTestUtil util = streamTestUtil(TableConfig.getDefault());

    @BeforeEach
    void setup() {
        util.buildStreamProgram(FlinkStreamProgram.PROJECT_REWRITE());
        TableConfigUtils.getCalciteConfig(util.tableEnv().getConfig())
                .getStreamProgram()
                .get()
                .addLast(
                        "rules",
                        FlinkHepRuleSetProgramBuilder.<StreamOptimizeContext>newBuilder()
                                .setHepRulesExecutionType(
                                        HEP_RULES_EXECUTION_TYPE.RULE_COLLECTION())
                                .setHepMatchOrder(HepMatchOrder.BOTTOM_UP)
                                .add(
                                        RuleSets.ofList(
                                                ProjectNestedFieldFilterTransposeRule.INSTANCE,
                                                FlinkProjectMergeRule.INSTANCE,
                                                CoreRules.PROJECT_REMOVE,
                                                // folds IS NULL on a NOT NULL reference, which
                                                // exposes wrongly typed conditions
                                                CoreRules.FILTER_REDUCE_EXPRESSIONS))
                                .build());
        createTable("T", "id int, s row<a row<b string, c int>, d int>, z string");
        createTable("U", "id int, s row<a string, d int>, t row<x int, y string>");
        createTable("N", "id int, ns row<v int not null, w string, u int>");
        createTable("D", "id int, deep row<l1 row<l2 row<l3 int, x int>, y int>, z int>");
    }

    private void createTable(String name, String columns) {
        util.tableEnv()
                .executeSql(
                        String.format(
                                "CREATE TABLE %s (%s) WITH ('connector' = 'values', 'bounded' = 'false')",
                                name, columns));
    }

    @Test
    void testConditionOnSiblingLeaf() {
        util.verifyRelPlan("SELECT s.a.b, z FROM T WHERE s.d > 0");
    }

    @Test
    void testLeafInProjectionAndCondition() {
        // the leaf is pushed once and read by both the condition and the projection
        util.verifyRelPlan("SELECT s.a.b FROM T WHERE s.a.b > 'x'");
    }

    @Test
    void testConditionOnOtherStruct() {
        util.verifyRelPlan("SELECT id, s.a FROM U WHERE t.x > 0");
    }

    @Test
    void testExpressionIsEvaluatedAboveFilter() {
        // the filter guards the division, so only the field access may move below it
        util.verifyRelPlan("SELECT 10 / s.d, z FROM T WHERE s.d <> 0");
    }

    @Test
    void testNotNullLeafOfNullableStructInCondition() {
        // the leaf is nullable through its nullable struct, so IS NULL must not be folded to false
        util.verifyRelPlan("SELECT id, ns.w FROM N WHERE ns.v IS NULL");
    }

    @Test
    void testDeeplyNestedLeavesAtDifferentDepths() {
        util.verifyRelPlan("SELECT deep.l1.l2.l3, deep.z FROM D WHERE deep.l1.y > 0");
    }

    @Test
    void testStructUsedWholeInConditionIsNotTransposed() {
        util.verifyRelPlan("SELECT s.a FROM U WHERE s IS NOT NULL");
    }

    @Test
    void testAllLeavesUsedIsNotTransposed() {
        util.verifyRelPlan("SELECT s.a FROM U WHERE s.d > 0 AND t IS NOT NULL");
    }
}
