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

package org.apache.flink.table.planner.plan.hints.batch;

import org.apache.flink.table.api.ExplainDetail;
import org.apache.flink.table.api.SqlParserException;
import org.apache.flink.table.api.StatementSet;
import org.apache.flink.table.api.TableConfig;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.api.config.ExecutionConfigOptions;
import org.apache.flink.table.api.config.OptimizerConfigOptions;
import org.apache.flink.table.planner.hint.JoinStrategy;
import org.apache.flink.table.planner.plan.utils.FlinkRelOptUtil;
import org.apache.flink.table.planner.utils.BatchTableTestUtil;
import org.apache.flink.table.planner.utils.PlanKind;
import org.apache.flink.table.planner.utils.TableTestBase;

import org.apache.flink.shaded.curator5.org.apache.curator.shaded.com.google.common.collect.Lists;

import org.apache.calcite.rel.RelNode;
import org.apache.calcite.sql.SqlExplainLevel;
import org.apache.logging.log4j.util.Strings;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.stream.Collectors;

import scala.Enumeration;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static scala.runtime.BoxedUnit.UNIT;

/**
 * A test base for join hint.
 *
 * <p>TODO add test to cover legacy table source.
 */
public abstract class JoinHintTestBase extends TableTestBase {

    protected BatchTableTestUtil util;

    private final List<String> allJoinHintNames =
            Lists.newArrayList(JoinStrategy.values()).stream()
                    // LOOKUP and EARLY_FIRE hints only support key-value options, unlike the
                    // list-option join hints exercised here
                    .filter(hint -> hint != JoinStrategy.LOOKUP && hint != JoinStrategy.EARLY_FIRE)
                    .map(JoinStrategy::getJoinHintName)
                    .collect(Collectors.toList());

    @BeforeEach
    void before() {
        util = batchTestUtil(TableConfig.getDefault());
        util.tableEnv()
                .executeSql(
                        "CREATE TABLE T1 (\n"
                                + "  a1 BIGINT,\n"
                                + "  b1 VARCHAR\n"
                                + ") WITH (\n"
                                + " 'connector' = 'values',\n"
                                + " 'bounded' = 'true'\n"
                                + ")");
        util.tableEnv()
                .executeSql(
                        "CREATE TABLE T2 (\n"
                                + "  a2 BIGINT,\n"
                                + "  b2 VARCHAR\n"
                                + ") WITH (\n"
                                + " 'connector' = 'values',\n"
                                + " 'bounded' = 'true'\n"
                                + ")");

        util.tableEnv()
                .executeSql(
                        "CREATE TABLE T3 (\n"
                                + "  a3 BIGINT,\n"
                                + "  b3 VARCHAR\n"
                                + ") WITH (\n"
                                + " 'connector' = 'values',\n"
                                + " 'bounded' = 'true'\n"
                                + ")");

        util.tableEnv()
                .executeSql(
                        "CREATE TABLE T4 (\n"
                                + "  a4 BIGINT,\n"
                                + "  b4 VARCHAR\n"
                                + ") WITH (\n"
                                + " 'connector' = 'values',\n"
                                + " 'bounded' = 'true'\n"
                                + ")");

        util.tableEnv().executeSql("CREATE View V4 as select a3 as a4, b3 as b4 from T3");

        util.tableEnv()
                .executeSql("create view V5 as select T1.* from T1 join T2 on T1.a1 = T2.a2");
    }

    protected abstract String getTestSingleJoinHint();

    protected abstract String getDisabledOperatorName();

    protected void verifyRelPlanByCustom(String sql) {
        util.doVerifyPlan(
                sql,
                new ExplainDetail[] {},
                false,
                new Enumeration.Value[] {PlanKind.AST(), PlanKind.OPT_REL()},
                true);
    }

    protected void verifyRelPlanByCustom(StatementSet set) {
        util.doVerifyPlan(
                set,
                new ExplainDetail[] {},
                false,
                new Enumeration.Value[] {PlanKind.AST(), PlanKind.OPT_REL()},
                () -> UNIT,
                true,
                false);
    }

    protected List<String> getOtherJoinHints() {
        return allJoinHintNames.stream()
                .filter(name -> !name.equals(getTestSingleJoinHint()))
                .collect(Collectors.toList());
    }

    @Test
    void testSimpleJoinHintWithLeftSideAsBuildSide() {
        String sql = "select /*+ %s(T1) */* from T1 join T2 on T1.a1 = T2.a2";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    @Test
    void testSimpleJoinHintWithRightSideAsBuildSide() {
        String sql = "select /*+ %s(T2) */* from T1 join T2 on T1.a1 = T2.a2";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintWithMultiJoinAndFirstSideAsBuildSide1() {
        // the T1 will be the build side in first join
        String sql =
                "select /*+ %s(T1, T2) */* from T1, T2, T3 where T1.a1 = T2.a2 and T1.b1 = T3.b3";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintWithMultiJoinAndFirstSideAsBuildSide2() {
        String sql =
                "select /*+ %s(T1, T2) */* from T1, T2, T3 where T1.a1 = T2.a2 and T2.b2 = T3.b3";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintWithMultiJoinAndSecondThirdSideAsBuildSides1() {
        String sql =
                "select /*+ %s(T2, T3) */* from T1, T2, T3 where T1.a1 = T2.a2 and T1.b1 = T3.b3";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintWithMultiJoinAndSecondThirdSideAsBuildSides2() {
        String sql =
                "select /*+ %s(T2, T3) */* from T1, T2, T3 where T1.a1 = T2.a2 and T2.b2 = T3.b3";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintWithMultiJoinAndFirstThirdSideAsBuildSides() {
        String sql =
                "select /*+ %s(T1, T3) */* from T1, T2, T3 where T1.a1 = T2.a2 and T2.b2 = T3.b3";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintWithUnknownTable() {
        String sql = "select /*+ %s(T99) */* from T1 join T2 on T1.a1 = T2.a2";

        assertThatThrownBy(() -> verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint())))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining(
                        "The options of following hints cannot match the name of input tables or views: \n`%s` in `%s`",
                        "T99", getTestSingleJoinHint());
    }

    @Test
    void testJoinHintWithUnknownTableNameMixedWithValidTableNames1() {
        String sql = "select /*+ %s(T1, T99) */* from T1 join T2 on T1.a1 = T2.a2";

        assertThatThrownBy(() -> verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint())))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining(
                        "The options of following hints cannot match the name of input tables or views: \n`%s` in `%s`",
                        "T99", getTestSingleJoinHint());
    }

    @Test
    void testJoinHintWithUnknownTableNameMixedWithValidTableNames2() {
        String sql = "select /*+ %s(T1, T99, T2) */* from T1 join T2 on T1.a1 = T2.a2";

        assertThatThrownBy(() -> verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint())))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining(
                        "The options of following hints cannot match the name of input tables or views: \n`%s` in `%s`",
                        "T99", getTestSingleJoinHint());
    }

    @Test
    void testJoinHintWithMultiUnknownTableNamesMixedWithValidTableNames() {
        String sql = "select /*+ %s(T1, T99, T98) */* from T1 join T2 on T1.a1 = T2.a2";

        assertThatThrownBy(() -> verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint())))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining(
                        "The options of following hints cannot match the name of input tables or views: \n`%s` in `%s`",
                        "T98, T99", getTestSingleJoinHint());
    }

    @Test
    void testJoinHintWithView() {
        String sql = "select /*+ %s(V4) */* from T1 join V4 on T1.a1 = V4.a4";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintWithUnknownView() {
        String sql = "select /*+ %s(V99) */* from T1 join V4 on T1.a1 = V4.a4";

        assertThatThrownBy(() -> verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint())))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining(
                        "The options of following hints cannot match the name of input tables or views: \n`%s` in `%s`",
                        "V99", getTestSingleJoinHint());
    }

    @Test
    void testJoinHintWithEquiPred() {
        String sql = "select /*+ %s(T1) */* from T1, T2 where T1.a1 = T2.a2";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintWithEquiPredAndFilter() {
        String sql = "select /*+ %s(T1) */* from T1, T2 where T1.a1 = T2.a2 and T1.a1 > 1";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintWithEquiAndLocalPred() {
        String sql = "select /*+ %s(T1) */* from T1 inner join T2 on T1.a1 = T2.a2 and T1.a1 < 1";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintWithEquiAndNonEquiPred() {
        String sql =
                "select /*+ %s(T1) */* from T1 inner join T2 on T1.b1 = T2.b2 and T1.a1 < 1 and T1.a1 < T2.a2";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintWithoutJoinPred() {
        String sql = "select /*+ %s(T1) */* from T1, T2";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintWithNonEquiPred() {
        String sql = "select /*+ %s(T1) */* from T1 inner join T2 on T1.a1 > T2.a2";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintWithLeftJoinAndLeftSideAsBuildSide() {
        String sql = "select /*+ %s(T1) */* from T1 left join T2 on T1.a1 = T2.a2";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintWithLeftJoinAndRightSideAsBuildSide() {
        String sql = "select /*+ %s(T2) */* from T1 left join T2 on T1.a1 = T2.a2";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintWithRightJoinAndLeftSideAsBuildSide() {
        String sql = "select /*+ %s(T1) */* from T1 right join T2 on T1.a1 = T2.a2";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintWithRightJoinAndRightSideAsBuildSide() {
        String sql = "select /*+ %s(T2) */* from T1 right join T2 on T1.a1 = T2.a2";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintWithFullJoinAndLeftSideAsBuildSide() {
        String sql = "select /*+ %s(T1) */* from T1 full join T2 on T1.a1 = T2.a2";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintWithFullJoinAndRightSideAsBuildSide() {
        String sql = "select /*+ %s(T2) */* from T1 full join T2 on T1.a1 = T2.a2";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    // TODO currently join hint is not supported on SEMI join, it will use default join strategy by
    // planner
    @Test
    void testJoinHintWithSemiJoinAndLeftSideAsBuildSide() {
        String sql = "select /*+ %s(T1) */* from T1 where a1 in (select a2 from T2)";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    // TODO currently join hint is not supported on SEMI join, it will use default join strategy by
    // planner
    @Test
    void testJoinHintWithSemiJoinAndRightSideAsBuildSide() {
        String sql = "select /*+ %s(T2) */* from T1 where a1 in (select a2 from T2)";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    // TODO currently join hint is not supported on ANTI join, it will use default join strategy by
    // planner
    @Test
    void testJoinHintWithAntiJoinAndLeftSideAsBuildSide() {
        String sql = "select /*+ %s(T1) */* from T1 where a1 not in (select a2 from T2)";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    // TODO currently join hint is not supported on ANTI join, it will use default join strategy by
    // planner
    @Test
    void testJoinHintWithAntiJoinAndRightSideAsBuildSide() {
        String sql = "select /*+ %s(T2) */* from T1 where a1 not in (select a2 from T2)";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintWithMultiArgsAndLeftSideFirst() {
        // the first arg will be chosen as the build side
        String sql = "select /*+ %s(T1, T2) */* from T1 right join T2 on T1.a1 = T2.a2";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintWithMultiArgsAndRightSideFirst() {
        // the first arg will be chosen as the build side
        String sql = "select /*+ %s(T2, T1) */* from T1 right join T2 on T1.a1 = T2.a2";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    @Test
    void testMultiJoinHints() {
        // the first join hint will be chosen
        String sql = "select /*+ %s(T1), %s */* from T1 join T2 on T1.a1 = T2.a2";

        String otherJoinHints =
                Strings.join(
                        getOtherJoinHints().stream()
                                .map(name -> String.format("%s(T1)", name))
                                .collect(Collectors.toList()),
                        ',');

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint(), otherJoinHints));
    }

    @Test
    void testMultiJoinHintsWithTheFirstOneIsInvalid() {
        // the first join hint is invalid because it is not equi join except NEST_LOOP
        String sql = "select /*+ %s(T1), NEST_LOOP(T1) */* from T1 join T2 on T1.a1 > T2.a2";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintWithoutAffectingJoinInViewWhileArgsCanBeFoundInOuterJoin() {
        // the join in V2 will use the planner's default join strategy,
        // and the join between T1 and V5 will use the tested join hint
        String sql = "select /*+ %s(T1)*/T1.* from T1 join V5 on T1.a1 = V5.a1";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintWithoutAffectingJoinInViewWhileOuterQueryIsNotJoin() {
        // the join in V2 will use the planner's default join strategy,
        // and the join between T1 and V5 will use the tested join hint
        String sql = "select /*+ %s(T1)*/* from V5";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintWithoutAffectingJoinInViewWhileRootOfViewIsFilter() {
        // the join in V2 will use the planner's default join strategy,
        // and the join between T1 and V2 will use the tested join hint
        util.tableEnv()
                .executeSql(
                        "create view V2 as select T1.* from T1 join T2 on T1.a1 = T2.a2 where T1.b1 = 'abc'");

        String sql = "select /*+ %s(T1)*/* from V2";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintWithSimpleSumInSelectList() {
        String sql =
                "select /*+ %s(T1)*/T1.b1, sum(T1.a1) from T1 join T2 on T1.b1 = T2.b2 group by T1.b1";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintWithCastInSelectList() {
        String sql =
                "select /*+ %s(T1)*/T1.b1, cast(T1.a1 as int) from T1 join T2 on T1.b1 = T2.b2";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintWithoutAffectingJoinInSubQueryWhileArgsCanBeFoundInOuterJoin() {
        // the join in sub-query will use the planner's default join strategy,
        // and the join outside will use the tested join hint
        String sql =
                "select /*+ %s(T1)*/T1.* from T1 join (select T1.* from T1 join T2 on T1.a1 = T2.a2) V2 on T1.a1 = V2.a1";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintWithoutAffectingJoinInSubQueryWhileOuterQueryIsNotJoin() {
        String sql = "select /*+ %s(T1)*/* from (select T1.* from T1 join T2 on T1.a1 = T2.a2)";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintWithoutAffectingJoinInSubQueryWhileRootOfSubQueryIsFilter() {
        String sql =
                "select /*+ %s(T1)*/* from (select T1.* from T1 join T2 on T1.a1 = T2.a2 where T1.b1 = 'abc')";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintWithoutAffectingJoinInSubQueryWhileContainsSumInQueryBlock() {
        String sql =
                "select /*+ %s(T1)*/T4.a1, (select count(*) from T1 join T3 on T1.a1 = T3.a3) as cnt from (select T1.* from T1 join T2 on T1.a1 = T2.a2 where T1.b1 = 'abc') T4";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintWithoutAffectingJoinInSubQueryWhileContainsUnionAndJoinInSelectList() {
        String sql =
                "select /*+ %s(T1)*/T4.a1, (select count(*) from T1 join ((select T1.a1 as a3 from T1) union (select a3 from T3)) T3 on T1.a1 = T3.a3 where T3.a3 = 1) as cnt from (select T1.* from T1 join T2 on T1.a1 = T2.a2) T4";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintWithoutAffectingJoinInSubQueryWhileContainsUnionAndJoinInSelectFrom() {
        String sql =
                "select /*+ %s(T1)*/T4.a1 from (select T1.* from T1 join ((select T1.a1 as a2 from T1) union (select a2 from T2)) T2 on T1.a1 = T2.a2) T4";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintWithTableAlias() {
        // the join in sub-query will use the planner's default join strategy,
        // and the join between T1 and alias V2 will use the tested join hint
        String sql =
                "select /*+ %s(V2)*/T1.* from T1 join (select T1.* from T1 join T2 on T1.a1 = T2.a2) V2 on T1.a1 = V2.a1";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintsWithMultiSameJoinHintsAndSingleArg() {
        // the first join hint will be chosen and T1 will be chosen as the build side
        String sql = "select /*+ %s(T1), %s(T2) */* from T1 join T2 on T1.a1 = T2.a2";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint(), getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintsWithDuplicatedArgs() {
        // T1 will be chosen as the build side
        String sql = "select /*+ %s(T1, T1) */* from T1 join T2 on T1.a1 = T2.a2";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint(), getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintsWithMultiSameJoinHintsAndMultiArgs() {
        // the first join hint will be chosen and T1 will be chosen as the build side
        String sql = "select /*+ %s(T1, T2), %s(T2, T1) */* from T1 join T2 on T1.a1 = T2.a2";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint(), getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintsWithMultiHintsThrowException() {
        String sql = "select /*+ %s(T1) */ /*+ %s(T2) */ * from T1 join T2 on T1.a1 = T2.a2";

        assertThatThrownBy(
                        () ->
                                verifyRelPlanByCustom(
                                        String.format(
                                                sql,
                                                getTestSingleJoinHint(),
                                                getTestSingleJoinHint())))
                .isInstanceOf(SqlParserException.class)
                .hasMessageContaining("SQL parse failed.");
    }

    @Test
    void testJoinHintWithDisabledOperator() {
        util.tableEnv()
                .getConfig()
                .set(
                        ExecutionConfigOptions.TABLE_EXEC_DISABLED_OPERATORS,
                        getDisabledOperatorName());

        String sql = "select /*+ %s(T1) */* from T1 join T2 on T1.a1 = T2.a2";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintsWithUnion() {
        // there are two query blocks and join hints are independent
        String sql =
                "select /*+ %s(T1) */* from T1 join T2 on T1.a1 = T2.a2 union select /*+ %s(T3) */* from T3 join T1 on T3.a3 = T1.a1";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint(), getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintsWithFilter() {
        // there are two query blocks and join hints are independent
        String sql = "select /*+ %s(T1) */* from T1 join T2 on T1.a1 = T2.a2 where T1.a1 > 5";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintsWithCalc() {
        // there are two query blocks and join hints are independent
        String sql = "select /*+ %s(T1) */a1 + 1, a1 * 10 from T1 join T2 on T1.a1 = T2.a2";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintInView() {
        // the build side in view is left
        util.tableEnv()
                .executeSql(
                        String.format(
                                "create view V2 as select /*+ %s(T1)*/ T1.* from T1 join T2 on T1.a1 = T2.a2",
                                getTestSingleJoinHint()));

        // the build side outside is right
        String sql = "select /*+ %s(V2)*/T3.* from T3 join V2 on T3.a3 = V2.a1";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintInMultiLevelView() {
        // the inside view keeps multi alias
        // the build side in this view is left
        util.tableEnv()
                .executeSql(
                        String.format(
                                "create view V2 as select /*+ %s(T1)*/ T1.* from T1 join T2 on T1.a1 = T2.a2",
                                getTestSingleJoinHint()));

        // the build side in this view is right
        util.tableEnv()
                .executeSql(
                        String.format(
                                "create view V3 as select /*+ %s(V2)*/ T1.* from T1 join V2 on T1.a1 = V2.a1",
                                getTestSingleJoinHint()));

        // the build side outside is left
        String sql = "select /*+ %s(V3)*/V3.* from V3 join T1 on V3.a1 = T1.a1";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintsOnSameViewWithoutReusingView() {
        // the build side in this view is left
        util.tableEnv()
                .executeSql(
                        String.format(
                                "create view V2 as select /*+ %s(T1)*/ T1.* from T1 join T2 on T1.a1 = T2.a2",
                                getTestSingleJoinHint()));

        util.tableEnv()
                .executeSql(
                        "CREATE TABLE S1 (\n"
                                + "  a1 BIGINT,\n"
                                + "  b1 VARCHAR\n"
                                + ") WITH (\n"
                                + " 'connector' = 'values',\n"
                                + " 'bounded' = 'true'\n"
                                + ")");

        util.tableEnv()
                .executeSql(
                        "CREATE TABLE S2 (\n"
                                + "  a1 BIGINT,\n"
                                + "  b1 VARCHAR\n"
                                + ") WITH (\n"
                                + " 'connector' = 'values',\n"
                                + " 'bounded' = 'true'\n"
                                + ")");

        StatementSet set = util.tableEnv().createStatementSet();

        // the calc will be pushed down
        set.addInsertSql(
                String.format(
                        "insert into S1 select /*+ %s(V2)*/ T1.* from T1 join V2 on T1.a1 = V2.a1 where V2.a1 > 2",
                        getTestSingleJoinHint()));
        set.addInsertSql(
                String.format(
                        "insert into S2 select /*+ %s(T1)*/ T1.* from T1 join V2 on T1.a1 = V2.a1 where V2.a1 > 5",
                        getTestSingleJoinHint()));

        verifyRelPlanByCustom(set);
    }

    @Test
    void testJoinHintsOnSameViewWithReusingView() {
        util.tableEnv()
                .getConfig()
                .set(
                        OptimizerConfigOptions
                                .TABLE_OPTIMIZER_REUSE_OPTIMIZE_BLOCK_WITH_DIGEST_ENABLED,
                        true);

        // the build side in this view is left
        util.tableEnv()
                .executeSql(
                        String.format(
                                "create view V2 as select /*+ %s(T1)*/ T1.* from T1 join T2 on T1.a1 = T2.a2",
                                getTestSingleJoinHint()));

        util.tableEnv()
                .executeSql(
                        "CREATE TABLE S1 (\n"
                                + "  a1 BIGINT,\n"
                                + "  b1 VARCHAR\n"
                                + ") WITH (\n"
                                + " 'connector' = 'values',\n"
                                + " 'bounded' = 'true'\n"
                                + ")");

        util.tableEnv()
                .executeSql(
                        "CREATE TABLE S2 (\n"
                                + "  a1 BIGINT,\n"
                                + "  b1 VARCHAR\n"
                                + ") WITH (\n"
                                + " 'connector' = 'values',\n"
                                + " 'bounded' = 'true'\n"
                                + ")");

        StatementSet set = util.tableEnv().createStatementSet();

        // the calc will be pushed down because the view has same digest
        set.addInsertSql(
                String.format(
                        "insert into S1 select /*+ %s(V2)*/ T1.* from T1 join V2 on T1.a1 = V2.a1 where V2.a1 > 2",
                        getTestSingleJoinHint()));
        set.addInsertSql(
                String.format(
                        "insert into S2 select /*+ %s(T1)*/ T1.* from T1 join V2 on T1.a1 = V2.a1 where V2.a1 > 5",
                        getTestSingleJoinHint()));

        verifyRelPlanByCustom(set);
    }

    @Test
    void testJoinHintsOnSameViewWithoutReusingViewBecauseDifferentJoinHints() {
        util.tableEnv()
                .getConfig()
                .set(
                        OptimizerConfigOptions
                                .TABLE_OPTIMIZER_REUSE_OPTIMIZE_BLOCK_WITH_DIGEST_ENABLED,
                        true);

        // the build side in this view is left
        util.tableEnv()
                .executeSql(
                        String.format(
                                "create view V2 as select /*+ %s(T1)*/ T1.* from T1 join T2 on T1.a1 = T2.a2",
                                getTestSingleJoinHint()));

        // the build side in this view is left
        // V2 and V3 have different join hints
        util.tableEnv()
                .executeSql(
                        String.format(
                                "create view V3 as select /*+ %s(T1)*/ T1.* from T1 join T2 on T1.a1 = T2.a2",
                                getOtherJoinHints().get(0)));

        util.tableEnv()
                .executeSql(
                        "CREATE TABLE S1 (\n"
                                + "  a1 BIGINT,\n"
                                + "  b1 VARCHAR\n"
                                + ") WITH (\n"
                                + " 'connector' = 'values',\n"
                                + " 'bounded' = 'true'\n"
                                + ")");

        util.tableEnv()
                .executeSql(
                        "CREATE TABLE S2 (\n"
                                + "  a1 BIGINT,\n"
                                + "  b1 VARCHAR\n"
                                + ") WITH (\n"
                                + " 'connector' = 'values',\n"
                                + " 'bounded' = 'true'\n"
                                + ")");

        StatementSet set = util.tableEnv().createStatementSet();

        // the calc will not be pushed down because the view has different digest
        set.addInsertSql(
                String.format(
                        "insert into S1 select /*+ %s(V2)*/ T1.* from T1 join V2 on T1.a1 = V2.a1 where V2.a1 > 2",
                        getTestSingleJoinHint()));
        set.addInsertSql(
                String.format(
                        "insert into S2 select /*+ %s(T1)*/ T1.* from T1 join V3 on T1.a1 = V3.a1 where V3.a1 > 5",
                        getOtherJoinHints().get(0)));

        verifyRelPlanByCustom(set);
    }

    @Test
    void testJoinHintWithSubStringViewName1() {
        util.tableEnv()
                .executeSql(
                        String.format(
                                "create view V2 as select /*+ %s(T1)*/ T1.* from T1 join T2 on T1.a1 = T2.a2",
                                getTestSingleJoinHint()));

        // the build side in this view is right
        util.tableEnv()
                .executeSql(
                        String.format(
                                "create view V22 as select /*+ %s(V2)*/ T1.* from T1 join V2 on T1.a1 = V2.a1",
                                getTestSingleJoinHint()));

        // the build side outside is left
        String sql = "select /*+ %s(V22)*/V22.* from V22 join T1 on V22.a1 = T1.a1";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintWithSubStringViewName2() {
        util.tableEnv()
                .executeSql(
                        String.format(
                                "create view V22 as select /*+ %s(T1)*/ T1.* from T1 join T2 on T1.a1 = T2.a2",
                                getTestSingleJoinHint()));

        // the build side in this view is right
        util.tableEnv()
                .executeSql(
                        String.format(
                                "create view V2 as select /*+ %s(V22)*/ T1.* from T1 join V22 on T1.a1 = V22.a1",
                                getTestSingleJoinHint()));

        // the build side outside is left
        String sql = "select /*+ %s(V2)*/V2.* from V2 join T1 on V2.a1 = T1.a1";

        verifyRelPlanByCustom(String.format(sql, getTestSingleJoinHint()));
    }

    @Test
    void testJoinHintWithoutCaseSensitive() {
        String sql = "select /*+ %s(T1) */* from T1 join T2 on T1.a1 = T2.a2";

        verifyRelPlanByCustom(String.format(sql, buildCaseSensitiveStr(getTestSingleJoinHint())));
    }

    @Test
    void testJoinHintWithJoinHintInSubQuery() {
        String sql =
                "select * from T1 WHERE a1 IN (select /*+ %s(T2) */ a2 from T2 join T3 on T2.a2 = T3.a3)";

        verifyRelPlanByCustom(String.format(sql, buildCaseSensitiveStr(getTestSingleJoinHint())));
    }

    @Test
    void testJoinHintsInNestedRexSubQuery() {
        String sql =
                "select * from T1 where a1 in ("
                        + "select /*+ %s(T2) */ a2 from T2 join T3 on T2.a2 = T3.a3 "
                        + "where a2 in ("
                        + "select /*+ %s(T1) */ a1 from T1 join T3 T4 on T1.a1 = T4.a3))";

        verifyRelPlanByCustom(
                String.format(
                        sql,
                        buildCaseSensitiveStr(getTestSingleJoinHint()),
                        buildCaseSensitiveStr(getOtherJoinHints().get(0))));
    }

    @Test
    void testJoinHintWithDifferentHintsInSiblingSubQueries() {
        String sql =
                "select * from T1 WHERE a1 IN "
                        + "(select /*+ %s(T2) */ a2 from T2 join T3 on T2.a2 = T3.a3) "
                        + "OR a1 IN "
                        + "(select /*+ %s(T1) */ a1 from T1 join T3 T4 on T1.a1 = T4.a3)";

        verifyRelPlanByCustom(
                String.format(
                        sql,
                        buildCaseSensitiveStr(getTestSingleJoinHint()),
                        buildCaseSensitiveStr(getOtherJoinHints().get(0))));
    }

    @Test
    void testJoinHintWithJoinHintInCorrelateAndWithFilter() {
        String sql =
                "select * from T1 WHERE a1 IN (select /*+ %s(T2) */ a2 from T2 join T3 on T2.a2 = T3.a3 where T1.a1 = T2.a2)";

        verifyRelPlanByCustom(String.format(sql, buildCaseSensitiveStr(getTestSingleJoinHint())));
    }

    @Test
    void testJoinHintWithJoinHintInCorrelateAndWithProject() {
        String sql =
                "select * from T1 WHERE a1 IN (select /*+ %s(T2) */ a2 + T1.a1 from T2 join T3 on T2.a2 = T3.a3)";

        verifyRelPlanByCustom(String.format(sql, buildCaseSensitiveStr(getTestSingleJoinHint())));
    }

    @Test
    void testJoinHintWithJoinHintInCorrelateAndWithAgg() {
        String sql =
                "select * from T1 WHERE a1 IN (select /*+ %s(T2) */ count(T2.a2) from T2 join T1 on T2.a2 = T1.a1 group by T1.a1)";

        verifyRelPlanByCustom(String.format(sql, buildCaseSensitiveStr(getTestSingleJoinHint())));
    }

    @Test
    void testJoinHintWithJoinHintInCorrelateAndWithSortLimit() {
        String sql =
                "select * from T1 WHERE a1 IN (select /*+ %s(T2) */ T2.a2 from T2 join T1 on T2.a2 = T1.a1 order by T1.a1 limit 10)";

        verifyRelPlanByCustom(String.format(sql, buildCaseSensitiveStr(getTestSingleJoinHint())));
    }

    @Test
    public void testJoinHintWithJoinHintInNestedCorrelatedSubQuery() {
        String sql =
                "select * from T1 WHERE a1 IN (select /*+ %s(T2) */ a2 + T1.a1 from T2 join (select T3.* from T2 join T3 on T2.a2 = T3.a3) T3 on T2.a2 = T3.a3)";

        verifyRelPlanByCustom(String.format(sql, buildCaseSensitiveStr(getTestSingleJoinHint())));
    }

    protected String buildAstPlanWithQueryBlockAlias(List<RelNode> relNodes) {
        StringBuilder astBuilder = new StringBuilder();
        relNodes.forEach(
                node ->
                        astBuilder
                                .append(System.lineSeparator())
                                .append(
                                        FlinkRelOptUtil.toString(
                                                node,
                                                SqlExplainLevel.EXPPLAN_ATTRIBUTES,
                                                false,
                                                false,
                                                true,
                                                false,
                                                true,
                                                false)));
        return astBuilder.toString();
    }

    private String buildCaseSensitiveStr(String str) {
        char[] chars = str.toCharArray();

        for (int i = 0; i < chars.length; i++) {
            boolean needCapitalize = i % 2 == 0;
            if (needCapitalize) {
                chars[i] = Character.toUpperCase(chars[i]);
            } else {
                chars[i] = Character.toLowerCase(chars[i]);
            }
        }

        return new String(chars);
    }
}
