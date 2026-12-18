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

package org.apache.flink.table.planner.plan.stream.sql;

import org.apache.flink.table.annotation.ArgumentHint;
import org.apache.flink.table.annotation.StateHint;
import org.apache.flink.table.annotation.StateKind;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.ExplainDetail;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.TableConfig;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.dataview.MapView;
import org.apache.flink.table.catalog.DataTypeFactory;
import org.apache.flink.table.functions.ProcessTableFunction;
import org.apache.flink.table.functions.TableFunction;
import org.apache.flink.table.functions.UserDefinedFunction;
import org.apache.flink.table.planner.plan.nodes.exec.stream.ProcessTableFunctionTestUtils.AppendProcessTableFunctionBase;
import org.apache.flink.table.planner.plan.nodes.exec.stream.ProcessTableFunctionTestUtils.BroadcastFilterFunction;
import org.apache.flink.table.planner.plan.nodes.exec.stream.ProcessTableFunctionTestUtils.BroadcastLookupFunction;
import org.apache.flink.table.planner.plan.nodes.exec.stream.ProcessTableFunctionTestUtils.BroadcastTimersFunction;
import org.apache.flink.table.planner.plan.nodes.exec.stream.ProcessTableFunctionTestUtils.DescriptorFunction;
import org.apache.flink.table.planner.plan.nodes.exec.stream.ProcessTableFunctionTestUtils.EmptyArgFunction;
import org.apache.flink.table.planner.plan.nodes.exec.stream.ProcessTableFunctionTestUtils.EmptyOutputFunction;
import org.apache.flink.table.planner.plan.nodes.exec.stream.ProcessTableFunctionTestUtils.EmptyOutputRowSemanticFunction;
import org.apache.flink.table.planner.plan.nodes.exec.stream.ProcessTableFunctionTestUtils.IntervalDayArgFunction;
import org.apache.flink.table.planner.plan.nodes.exec.stream.ProcessTableFunctionTestUtils.IntervalYearArgFunction;
import org.apache.flink.table.planner.plan.nodes.exec.stream.ProcessTableFunctionTestUtils.InvalidUpdatingSemanticsFunction;
import org.apache.flink.table.planner.plan.nodes.exec.stream.ProcessTableFunctionTestUtils.MultiBroadcastFunction;
import org.apache.flink.table.planner.plan.nodes.exec.stream.ProcessTableFunctionTestUtils.MultiInputFunction;
import org.apache.flink.table.planner.plan.nodes.exec.stream.ProcessTableFunctionTestUtils.NoSystemArgsScalarFunction;
import org.apache.flink.table.planner.plan.nodes.exec.stream.ProcessTableFunctionTestUtils.NoSystemArgsTableFunction;
import org.apache.flink.table.planner.plan.nodes.exec.stream.ProcessTableFunctionTestUtils.RequiredTimeFunction;
import org.apache.flink.table.planner.plan.nodes.exec.stream.ProcessTableFunctionTestUtils.RowSemanticTableFunction;
import org.apache.flink.table.planner.plan.nodes.exec.stream.ProcessTableFunctionTestUtils.RowSemanticTableIgnoreRetractionsArgFunction;
import org.apache.flink.table.planner.plan.nodes.exec.stream.ProcessTableFunctionTestUtils.RowSemanticTablePassThroughFunction;
import org.apache.flink.table.planner.plan.nodes.exec.stream.ProcessTableFunctionTestUtils.ScalarArgsFunction;
import org.apache.flink.table.planner.plan.nodes.exec.stream.ProcessTableFunctionTestUtils.ScalarDecimalArgFunction;
import org.apache.flink.table.planner.plan.nodes.exec.stream.ProcessTableFunctionTestUtils.SetSemanticTableFunction;
import org.apache.flink.table.planner.plan.nodes.exec.stream.ProcessTableFunctionTestUtils.SetSemanticTablePassThroughFunction;
import org.apache.flink.table.planner.plan.nodes.exec.stream.ProcessTableFunctionTestUtils.SetSemanticTableRetractArgFunction;
import org.apache.flink.table.planner.plan.nodes.exec.stream.ProcessTableFunctionTestUtils.TypedRowSemanticTableFunction;
import org.apache.flink.table.planner.plan.nodes.exec.stream.ProcessTableFunctionTestUtils.TypedSetSemanticTableFunction;
import org.apache.flink.table.planner.plan.nodes.exec.stream.ProcessTableFunctionTestUtils.UpdatingRetractRowSemanticFunction;
import org.apache.flink.table.planner.plan.nodes.exec.stream.ProcessTableFunctionTestUtils.UpdatingUpsertFunction;
import org.apache.flink.table.planner.plan.nodes.exec.stream.ProcessTableFunctionTestUtils.UpdatingUpsertKeyOnlyDeletesFunction;
import org.apache.flink.table.planner.plan.nodes.exec.stream.ProcessTableFunctionTestUtils.User;
import org.apache.flink.table.planner.utils.JavaScalaConversionUtil;
import org.apache.flink.table.planner.utils.TableTestBase;
import org.apache.flink.table.planner.utils.TableTestUtil;
import org.apache.flink.table.types.inference.StaticArgument;
import org.apache.flink.table.types.inference.StaticArgumentTrait;
import org.apache.flink.table.types.inference.TypeInference;
import org.apache.flink.types.Row;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import javax.annotation.Nullable;

import java.math.BigDecimal;
import java.util.EnumSet;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Stream;

import static java.util.Collections.singletonList;
import static org.apache.flink.core.testutils.FlinkAssertions.anyCauseMatches;
import static org.apache.flink.table.annotation.ArgumentTrait.BROADCAST_SEMANTIC_TABLE;
import static org.apache.flink.table.annotation.ArgumentTrait.IGNORE_RETRACTIONS;
import static org.apache.flink.table.annotation.ArgumentTrait.NOTIFY_STATEFUL_SETS;
import static org.apache.flink.table.annotation.ArgumentTrait.OPTIONAL_PARTITION_BY;
import static org.apache.flink.table.annotation.ArgumentTrait.PASS_COLUMNS_THROUGH;
import static org.apache.flink.table.annotation.ArgumentTrait.ROW_SEMANTIC_TABLE;
import static org.apache.flink.table.annotation.ArgumentTrait.SET_SEMANTIC_TABLE;
import static org.apache.flink.table.annotation.ArgumentTrait.SUPPORT_UPDATES;
import static org.apache.flink.table.api.Expressions.$;
import static org.apache.flink.table.api.Expressions.lit;
import static org.apache.flink.table.api.Expressions.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for the type inference and planning part of {@link ProcessTableFunction}. */
class ProcessTableFunctionTest extends TableTestBase {

    private TableTestUtil util;

    @BeforeEach
    void setup() {
        util = streamTestUtil(TableConfig.getDefault());
        util.tableEnv()
                .executeSql(
                        "CREATE VIEW t AS SELECT * FROM (VALUES ('Bob', 12), ('Alice', 42)) AS T(name, score)");
        util.tableEnv()
                .executeSql("CREATE VIEW t_name_diff AS SELECT 'Bob' AS name, 12 AS different");
        util.tableEnv()
                .executeSql("CREATE VIEW t_type_diff AS SELECT 'Bob' AS name, TRUE AS isValid");
        util.tableEnv()
                .executeSql("CREATE VIEW t_updating AS SELECT name, COUNT(*) FROM t GROUP BY name");

        util.addTemporarySystemFunction("upsertPtf", UpdatingUpsertFunction.class);
        util.tableEnv()
                .executeSql(
                        "CREATE VIEW t_upsert AS SELECT * FROM upsertPtf(r => TABLE t_updating PARTITION BY name)");
        util.tableEnv()
                .executeSql(
                        "CREATE TABLE t_watermarked (name STRING, score INT, ts TIMESTAMP_LTZ(3), WATERMARK FOR ts AS ts) "
                                + "WITH ('connector' = 'datagen')");
        util.tableEnv()
                .executeSql(
                        "CREATE VIEW t_rules AS SELECT * FROM (VALUES ('Bob', 1)) AS T(name, weight)");
        util.tableEnv()
                .executeSql(
                        "CREATE TABLE t_watermarked_rules (name STRING, weight INT, ts TIMESTAMP_LTZ(3), WATERMARK FOR ts AS ts) "
                                + "WITH ('connector' = 'datagen')");
        util.tableEnv()
                .executeSql("CREATE TABLE t_sink (`out` STRING) WITH ('connector' = 'blackhole')");
        util.tableEnv()
                .executeSql(
                        "CREATE TABLE t_keyed_sink (`name` STRING, `out` STRING) WITH ('connector' = 'blackhole')");
        util.tableEnv()
                .executeSql(
                        "CREATE TABLE t_full_delete_sink (`name` STRING PRIMARY KEY NOT ENFORCED, `name0` STRING, `count` BIGINT, `mode` STRING) "
                                + "WITH ('connector' = 'values')");
        util.tableEnv()
                .executeSql(
                        "CREATE TABLE t_upsert_source (`name` STRING PRIMARY KEY NOT ENFORCED, `score` INT) "
                                + "WITH ('connector' = 'values', 'changelog-mode' = 'I,UA,D', "
                                + "'source.produces-delete-by-key' = 'true')");
        util.tableEnv()
                .executeSql(
                        "CREATE TABLE t_full_delete_upsert_source (`name` STRING PRIMARY KEY NOT ENFORCED, `score` INT) "
                                + "WITH ('connector' = 'values', 'changelog-mode' = 'I,UA,D')");
        util.tableEnv()
                .executeSql(
                        "CREATE TABLE t_key_only_delete_sink (`name` STRING PRIMARY KEY NOT ENFORCED, `name0` STRING, `count` BIGINT, `mode` STRING) "
                                + "WITH ('connector' = 'values', 'sink-insert-only' = 'false', "
                                + "'sink.supports-delete-by-key' = 'true')");
        util.tableEnv()
                .executeSql(
                        "CREATE TABLE t_no_pk_sink (`name` STRING, `name0` STRING, `count` BIGINT, `mode` STRING) "
                                + "WITH ('connector' = 'values', 'sink-insert-only' = 'false')");
    }

    @Test
    void testScalarArgsNoUid() {
        util.addTemporarySystemFunction("f", ScalarArgsFunction.class);
        util.verifyRelPlan("SELECT * FROM f(i => 1, b => true)");
    }

    @Test
    void testInsertWithColumnListSetSemanticTableAndPadding() {
        util.addTemporarySystemFunction("f", SetSemanticTableFunction.class);
        // reorders the query columns and pads `name0` and `count` with NULL
        util.verifyRelPlanInsert(
                "INSERT INTO t_no_pk_sink (`mode`, `name`) "
                        + "SELECT `out`, `name` FROM f(r => TABLE t PARTITION BY name, i => 1)");
    }

    @Test
    void testInsertWithStaticPartitionSetSemanticTable() {
        util.addTemporarySystemFunction("f", SetSemanticTableFunction.class);
        util.tableEnv()
                .executeSql(
                        "CREATE TABLE t_partitioned_sink (`name` STRING, `out` STRING, `p` STRING) "
                                + "PARTITIONED BY (`p`) "
                                + "WITH ('connector' = 'filesystem', 'path' = '/non', 'format' = 'testcsv')");
        util.verifyRelPlanInsert(
                "INSERT INTO t_partitioned_sink PARTITION (`p` = 'x') "
                        + "SELECT `name`, `out` FROM f(r => TABLE t PARTITION BY name, i => 1)");
    }

    @Test
    void testFunctionWithMultipleTableArgs() {
        util.addTemporarySystemFunction("f", MultiInputFunction.class);
        util.tableEnv()
                .executeSql(
                        "CREATE VIEW v AS SELECT * FROM f("
                                + "in1 => TABLE t PARTITION BY name,"
                                + "in2 => TABLE t PARTITION BY name)");
        util.verifyRelPlan("SELECT * FROM v");
    }

    @Test
    void testScalarArgsWithUid() {
        util.addTemporarySystemFunction("f", ScalarArgsFunction.class);
        // argument 'uid' is also reordered
        util.verifyRelPlan("SELECT * FROM f(uid => 'my-uid', i => 1, b => true)");
    }

    @Test
    void testUnknownScalarArg() {
        util.addTemporarySystemFunction("f", ScalarArgsFunction.class);
        // argument 'invalid' is ignored
        util.verifyRelPlan("SELECT * FROM f(i => 1, b => true, invalid => 'invalid')");
    }

    @Test
    void testTypedRowSemanticTableIgnoringColumnNames() {
        util.addTemporarySystemFunction("f", TypedRowSemanticTableFunction.class);
        // Function expects <STRING s, INT i> but table is <STRING name, INT different>
        util.verifyRelPlan("SELECT * FROM f(u => TABLE t_name_diff, i => 1)");
    }

    @Test
    void testTypedSetSemanticTableForwardingOriginalColumnName() {
        util.addTemporarySystemFunction("f", TypedSetSemanticTableFunction.class);
        // Function expects <STRING s, INT i> but table is <STRING name, INT different>.
        // The partition key is a valid pass-through column and its name should be preserved.
        util.verifyRelPlan("SELECT * FROM f(u => TABLE t_name_diff PARTITION BY name, i => 1)");
    }

    @Test
    void testTypedSetSemanticTableForwardingOriginalColumnNameTableApi() {
        util.addTemporarySystemFunction("f", TypedSetSemanticTableFunction.class);
        // Function expects <STRING s, INT i> but table is <STRING name, INT different>.
        // The partition key is a valid pass-through column and its name should be preserved.
        util.verifyRelPlan(
                util.tableEnv().from("t_name_diff").partitionBy($("name")).process("f", 1));
    }

    @Test
    void testDifferentPartitionKey() {
        util.addTemporarySystemFunction("f", SetSemanticTableFunction.class);
        util.verifyRelPlan("SELECT * FROM f(r => TABLE t PARTITION BY score, i => 1)");
    }

    @Test
    void testViewOfDifferentPartitionKey() {
        util.addTemporarySystemFunction("f", SetSemanticTableFunction.class);
        // Parses create view in `SqlNodeConvertUtils#toCatalogView` will trigger
        // [CALCITE-6944] Align toSqlString with SQL std for Table Args in PTF
        util.tableEnv()
                .executeSql(
                        "CREATE VIEW v AS SELECT * FROM f(r => TABLE t PARTITION BY score, i => 1)");
        util.verifyRelPlan("SELECT * FROM v");
    }

    @Test
    void testEmptyArgs() {
        util.addTemporarySystemFunction("f", EmptyArgFunction.class);
        util.verifyRelPlan("SELECT * FROM f(uid => 'my-ptf')");
    }

    @Test
    void testPartitionOnlyColumnOutput() {
        util.addTemporarySystemFunction("f", EmptyOutputFunction.class);
        assertThat(
                        util.tableEnv()
                                .sqlQuery("SELECT * FROM f(r => TABLE t PARTITION BY name)")
                                .getResolvedSchema()
                                .getColumnNames())
                .containsExactly("name");
    }

    @Test
    void testZeroColumnOutput() {
        util.addTemporarySystemFunction("f", EmptyOutputRowSemanticFunction.class);
        assertThat(
                        util.tableEnv()
                                .sqlQuery("SELECT * FROM f(r => TABLE t)")
                                .getResolvedSchema()
                                .getColumnNames())
                .isEmpty();
    }

    @Test
    void testIntervalDayArgs() {
        util.addTemporarySystemFunction("f", IntervalDayArgFunction.class);
        util.verifyRelPlan("SELECT * FROM f(d => INTERVAL '1' SECOND)");
    }

    @Test
    void testIntervalYearArgs() {
        util.addTemporarySystemFunction("f", IntervalYearArgFunction.class);
        util.verifyRelPlan("SELECT * FROM f(p => INTERVAL '1' YEAR)");
    }

    @Test
    void testSetSemanticTablePassThroughColumns() {
        util.addTemporarySystemFunction("f", SetSemanticTablePassThroughFunction.class);
        util.verifyRelPlan("SELECT * FROM f(r => TABLE t PARTITION BY name, i => 1)");
    }

    @Test
    void testRowSemanticTablePassThroughColumns() {
        util.addTemporarySystemFunction("f", RowSemanticTablePassThroughFunction.class);
        util.verifyRelPlan("SELECT * FROM f(r => TABLE t, i => 1)");
    }

    @Test
    void testDescriptors() {
        util.addTemporarySystemFunction("f", DescriptorFunction.class);
        util.verifyRelPlan(
                "SELECT * FROM f("
                        + "columnList1 => DESCRIPTOR(a), "
                        + "columnList2 => DESCRIPTOR(b, c), "
                        + "columnList3 => DESCRIPTOR())");
    }

    @Test
    void testOnTime() {
        util.addTemporarySystemFunction("f", RequiredTimeFunction.class);
        util.verifyRelPlan(
                "SELECT `out`, `rowtime` FROM f(r => TABLE t_watermarked, on_time => DESCRIPTOR(ts))");
    }

    @Test
    void testPartitionByTimeAttributeIsNotForwardedAsTimeAttribute() {
        util.addTemporarySystemFunction("f", SetSemanticTableFunction.class);
        util.verifyRelPlan("SELECT * FROM f(r => TABLE t_watermarked PARTITION BY ts, i => 42)");
    }

    @Test
    void testOrderBy() {
        util.addTemporarySystemFunction("f", SetSemanticTableFunction.class);
        util.verifyRelPlan(
                "SELECT `out`, `rowtime` FROM f("
                        + "r => TABLE t_watermarked PARTITION BY name ORDER BY (ts ASC, score DESC NULLS FIRST), "
                        + "i => 42, "
                        + "on_time => DESCRIPTOR(ts))");
    }

    @Test
    void testMissingUid() {
        // Function name contains special characters and can thus not be used as UID
        util.addTemporarySystemFunction("f*", SetSemanticTableFunction.class);
        assertThatThrownBy(
                        () ->
                                util.verifyRelPlan(
                                        "SELECT * FROM `f*`(r => TABLE t PARTITION BY name, i => 1)"))
                .satisfies(
                        anyCauseMatches(
                                "Could not derive a unique identifier for process table function 'f*'. "
                                        + "The function's name does not qualify for a UID. "
                                        + "Please provide a custom identifier using the implicit `uid` argument. "
                                        + "For example: myFunction(..., uid => 'my-id')"));
    }

    @Test
    void testNoSystemArgsAllowedForScalarPtf() {
        util.addTemporarySystemFunction("f", NoSystemArgsScalarFunction.class);
        assertThatThrownBy(() -> util.verifyRelPlan("SELECT * FROM f(i => 1);"))
                .satisfies(
                        anyCauseMatches(
                                "Disabling system arguments is not supported for user-defined PTF."));
    }

    @Test
    void testNoSystemArgsAllowedForTablePtf() {
        util.addTemporarySystemFunction("f", NoSystemArgsTableFunction.class);
        assertThatThrownBy(() -> util.verifyRelPlan("SELECT * FROM f(r => TABLE t, i => 1);"))
                .satisfies(
                        anyCauseMatches(
                                "Disabling system arguments is not supported for user-defined PTF."));
    }

    @Test
    void testOnTimeArgRejectedForDisabledPtf() {
        util.addTemporarySystemFunction("f", NoSystemArgsTableFunction.class);
        assertThatThrownBy(
                        () ->
                                util.verifyRelPlan(
                                        "SELECT * FROM f(r => TABLE t_watermarked, i => 1, "
                                                + "on_time => DESCRIPTOR(ts));"))
                .satisfies(
                        anyCauseMatches(
                                "The 'on_time' argument is not supported because function "
                                        + "'f' does not use system arguments."));
    }

    @Test
    void testUidArgRejectedForDisabledPtf() {
        util.addTemporarySystemFunction("f", NoSystemArgsScalarFunction.class);
        assertThatThrownBy(() -> util.verifyRelPlan("SELECT * FROM f(i => 1, uid => 'my-uid');"))
                .satisfies(
                        anyCauseMatches(
                                "The 'uid' argument is not supported because function "
                                        + "'f' does not use system arguments."));
    }

    @Test
    void testSystemArgRejectedByNameBeforeTypeCheck() {
        // System arguments are rejected by name, rather than a type mismatch.
        util.addTemporarySystemFunction("f", NoSystemArgsTableFunction.class);
        assertThatThrownBy(
                        () ->
                                util.verifyRelPlan(
                                        "SELECT * FROM f(r => TABLE t, i => 1, on_time => 1);"))
                .satisfies(
                        anyCauseMatches(
                                "The 'on_time' argument is not supported because function "
                                        + "'f' does not use system arguments."));
    }

    @Test
    void testSystemArgRejectedForDisabledPtfViaTableApi() {
        // The same enforcement applies to the Table API path, which resolves calls via
        // ResolveCallByArgumentsRule instead of the SQL validator.
        util.addTemporarySystemFunction("f", NoSystemArgsTableFunction.class);
        assertThatThrownBy(
                        () ->
                                util.tableEnv()
                                        .fromCall(
                                                "f",
                                                util.tableEnv().from("t").asArgument("r"),
                                                lit(1).asArgument("i"),
                                                lit("my-uid").asArgument("uid")))
                .satisfies(
                        anyCauseMatches(
                                "The 'uid' argument is not supported because function "
                                        + "'f' does not use system arguments."));
    }

    @Test
    void testUidPipelineSplitIntoTwoFunctions() {
        util.addTemporarySystemFunction("f", SetSemanticTableFunction.class);
        util.verifyExecPlan(
                util.tableEnv()
                        .createStatementSet()
                        .addInsertSql(
                                "INSERT INTO t_keyed_sink SELECT * FROM f(r => TABLE t PARTITION BY name, i => 1, uid => 'a')")
                        .addInsertSql(
                                "INSERT INTO t_keyed_sink SELECT * FROM f(r => TABLE t PARTITION BY name, i => 1, uid => 'b')"));
    }

    @Test
    void testUidPipelineMergeIntoOneFunction() {
        util.addTemporarySystemFunction("f", SetSemanticTableFunction.class);
        util.verifyExecPlan(
                util.tableEnv()
                        .createStatementSet()
                        .addInsertSql(
                                "INSERT INTO t_keyed_sink SELECT * FROM f(r => TABLE t PARTITION BY name, i => 1, uid => 'same')")
                        .addInsertSql(
                                "INSERT INTO t_keyed_sink SELECT * FROM f(r => TABLE t PARTITION BY name, i => 1, uid => 'same')"));
    }

    @Test
    void testUidPipelineMergeWithFanOut() {
        util.addTemporarySystemFunction("f", SetSemanticTableFunction.class);
        util.verifyExecPlan(
                util.tableEnv()
                        .createStatementSet()
                        .addInsertSql(
                                "INSERT INTO t_keyed_sink SELECT * FROM f(r => TABLE t PARTITION BY name, i => 1, uid => 'same') WHERE name = 'Bob'")
                        .addInsertSql(
                                "INSERT INTO t_keyed_sink SELECT * FROM f(r => TABLE t PARTITION BY name, i => 1, uid => 'same') WHERE name = 'Alice'"));
    }

    @Test
    void testRowSemanticTableOptionalUid() {
        util.addTemporarySystemFunction("f", RowSemanticTableFunction.class);
        util.verifyExecPlan(
                util.tableEnv()
                        .createStatementSet()
                        .addInsertSql("INSERT INTO t_sink SELECT * FROM f(r => TABLE t, i => 1)")
                        .addInsertSql("INSERT INTO t_sink SELECT * FROM f(r => TABLE t, i => 42)"));
    }

    @Test
    void testRetractModeWithRowSemantics() {
        util.addTemporarySystemFunction("f", UpdatingRetractRowSemanticFunction.class);
        util.verifyRelPlan(
                "SELECT * FROM f(r => TABLE t)", singletonList(ExplainDetail.CHANGELOG_MODE));
    }

    @Test
    void testUpsertInputWithRowSemantics() {
        util.addTemporarySystemFunction("f", RowSemanticUpdatingFunction.class);
        util.verifyRelPlan(
                "SELECT * FROM f(r => TABLE t_upsert_source)",
                singletonList(ExplainDetail.CHANGELOG_MODE));
    }

    @Test
    void testUpsertInputWithRowSemanticsAndFullDeletes() {
        util.addTemporarySystemFunction("f", RowSemanticUpdatingFunction.class);
        util.verifyRelPlan(
                "SELECT * FROM f(r => TABLE t_full_delete_upsert_source)",
                singletonList(ExplainDetail.CHANGELOG_MODE));
    }

    @Test
    void testUpsertInputWithRowSemanticsWithoutUpsertKey() {
        util.addTemporarySystemFunction("f", RowSemanticUpdatingFunction.class);
        util.tableEnv().executeSql("CREATE VIEW v AS SELECT score FROM t_upsert_source");
        util.verifyRelPlan(
                "SELECT * FROM f(r => TABLE v)", singletonList(ExplainDetail.CHANGELOG_MODE));
    }

    @Test
    void testUpsertInputWithRowSemanticsFilteredOnNonKeyColumn() {
        util.addTemporarySystemFunction("f", RowSemanticUpdatingFunction.class);
        util.tableEnv().executeSql("CREATE VIEW v AS SELECT * FROM t_updating WHERE `EXPR$1` > 1");
        util.verifyRelPlan(
                "SELECT * FROM f(r => TABLE v)", singletonList(ExplainDetail.CHANGELOG_MODE));
    }

    @Test
    void testUpsertInputIgnoringRetractions() {
        util.addTemporarySystemFunction("f", RowSemanticTableIgnoreRetractionsArgFunction.class);
        util.tableEnv()
                .executeSql("CREATE VIEW v AS SELECT score FROM t_upsert_source WHERE score > 1");
        util.verifyRelPlan(
                "SELECT * FROM f(r => TABLE v)", singletonList(ExplainDetail.CHANGELOG_MODE));
    }

    @Test
    void testUpsertInputIgnoringRetractionsPartitionedByKey() {
        util.addTemporarySystemFunction("f", SetSemanticIgnoreRetractionsFunction.class);
        util.verifyRelPlan(
                "SELECT * FROM f(r => TABLE t_upsert_source PARTITION BY name)",
                singletonList(ExplainDetail.CHANGELOG_MODE));
    }

    @Test
    void testUpsertInputIgnoringRetractionsPartitionedByNonKey() {
        util.addTemporarySystemFunction("f", SetSemanticIgnoreRetractionsFunction.class);
        util.verifyRelPlan(
                "SELECT * FROM f(r => TABLE t_upsert_source PARTITION BY score)",
                singletonList(ExplainDetail.CHANGELOG_MODE));
    }

    @Test
    void testKeyOnlyDeletesInputChangelogFunction() {
        util.addTemporarySystemFunction("f", UpdatingUpsertKeyOnlyDeletesFunction.class);
        util.verifyRelPlanInsert(
                "INSERT INTO t_key_only_delete_sink "
                        + "SELECT * FROM f(r => TABLE t_upsert_source PARTITION BY name)",
                JavaScalaConversionUtil.toScala(singletonList(ExplainDetail.CHANGELOG_MODE)));
    }

    @Test
    void testFullDeletesInputChangelogFunction() {
        util.addTemporarySystemFunction("f", UpdatingUpsertKeyOnlyDeletesFunction.class);
        util.verifyRelPlanInsert(
                "INSERT INTO t_key_only_delete_sink "
                        + "SELECT * FROM f(r => TABLE t_full_delete_upsert_source PARTITION BY name)",
                JavaScalaConversionUtil.toScala(singletonList(ExplainDetail.CHANGELOG_MODE)));
    }

    @Test
    void testBroadcastTableWithSetSemanticTable() {
        util.addTemporarySystemFunction("f", BroadcastLookupFunction.class);
        util.verifyExecPlan(
                "SELECT * FROM f(input => TABLE t PARTITION BY name, rules => TABLE t_rules)");
    }

    @Test
    void testBroadcastTableWithRowSemanticTable() {
        util.addTemporarySystemFunction("f", BroadcastFilterFunction.class);
        util.verifyExecPlan("SELECT * FROM f(input => TABLE t, rule => TABLE t_rules)");
    }

    @Test
    void testBroadcastTableWithMultipleTables() {
        util.addTemporarySystemFunction("f", MultiBroadcastFunction.class);
        util.verifyExecPlan(
                "SELECT * FROM f("
                        + "in1 => TABLE t PARTITION BY name, "
                        + "rules1 => TABLE t_rules, "
                        + "in2 => TABLE t PARTITION BY name, "
                        + "rules2 => TABLE t_rules)");
    }

    @Test
    void testBroadcastTableWithOnTime() {
        util.addTemporarySystemFunction("f", BroadcastTimersFunction.class);
        util.verifyExecPlan(
                "SELECT * FROM f("
                        + "input => TABLE t_watermarked PARTITION BY name, "
                        + "rule => TABLE t_watermarked_rules, "
                        + "on_time => DESCRIPTOR(ts))");
    }

    @Test
    void testBroadcastTableWithUpdates() {
        util.addTemporarySystemFunction("f", UpdatingBroadcastFunction.class);
        util.verifyRelPlan(
                "SELECT * FROM f(input => TABLE t PARTITION BY name, rule => TABLE t_updating)",
                singletonList(ExplainDetail.CHANGELOG_MODE));
    }

    @ParameterizedTest
    @MethodSource("errorSpecs")
    void testErrorBehavior(ErrorSpec spec) {
        util.addTemporarySystemFunction("f", spec.functionClass);
        assertThatThrownBy(
                        () -> {
                            if (spec.selectSql != null) {
                                util.verifyExecPlan(spec.selectSql);
                            } else if (spec.insertIntoSql != null) {
                                util.verifyExecPlan(
                                        util.tableEnv()
                                                .createStatementSet()
                                                .addInsertSql(spec.insertIntoSql));
                            } else {
                                assert spec.selectTableApi != null;
                                util.verifyExecPlan(spec.selectTableApi.apply(util.tableEnv()));
                            }
                        })
                .satisfies(anyCauseMatches(spec.errorMessage));
    }

    private static Stream<ErrorSpec> errorSpecs() {
        return Stream.of(
                ErrorSpec.ofSelect(
                        "mixed positional and named arguments",
                        ScalarArgsFunction.class,
                        "SELECT * FROM f(1, b => true)",
                        "Cannot mix positional and named arguments when calling function 'f'"),
                ErrorSpec.ofSelect(
                        "invalid uid",
                        ScalarArgsFunction.class,
                        "SELECT * FROM f(uid => '%', i => 1, b => true)",
                        "Invalid unique identifier for process table function. "
                                + "The `uid` argument must be a string literal that follows the pattern [a-zA-Z_][a-zA-Z-_0-9]*. "
                                + "But found: %"),
                ErrorSpec.ofSelect(
                        "typed table as row with invalid input",
                        TypedRowSemanticTableFunction.class,
                        // function expects <STRING name, INT score>
                        "SELECT * FROM f(u => TABLE t_type_diff, i => 1)",
                        "No match found for function signature "
                                + "f(<RecordType(CHAR(3) name, BOOLEAN isValid)>, <NUMERIC>, <COLUMN_LIST>, <CHARACTER>)"),
                ErrorSpec.ofSelect(
                        "table as set with missing partition by",
                        SetSemanticTableFunction.class,
                        "SELECT * FROM f(r => TABLE t, i => 1)",
                        "Table argument 'r' requires a PARTITION BY clause for parallel processing."),
                ErrorSpec.ofSelect(
                        "typed table as set with invalid input",
                        TypedSetSemanticTableFunction.class,
                        // function expects <STRING name, INT score>
                        "SELECT * FROM f(u => TABLE t_type_diff PARTITION BY name, i => 1)",
                        "No match found for function signature "
                                + "f(<RecordType(CHAR(3) name, BOOLEAN isValid)>, <NUMERIC>, <COLUMN_LIST>, <CHARACTER>)"),
                ErrorSpec.ofSelect(
                        "table function instead of process table function",
                        NoProcessTableFunction.class,
                        "SELECT * FROM f(r => TABLE t)",
                        "Only scalar arguments are supported at this location. "
                                + "But argument 'r' declared the following traits: [TABLE, ROW_SEMANTIC_TABLE]"),
                ErrorSpec.ofSelect(
                        "reserved args",
                        ReservedArgFunction.class,
                        "SELECT * FROM f(uid => 'my-ptf')",
                        "Function signature must not declare system arguments. Reserved argument names are: [on_time, uid]"),
                ErrorSpec.ofSelect(
                        "multiple table args",
                        InvalidMultiTableWithRowFunction.class,
                        "SELECT * FROM f(r1 => TABLE t, r2 => TABLE t)",
                        "All main table arguments must use set semantics if multiple table arguments are declared."),
                ErrorSpec.ofSelect(
                        "only broadcast table args",
                        InvalidBroadcastOnlyFunction.class,
                        "SELECT * FROM f(rule => TABLE t)",
                        "Table arguments with broadcast semantics require at least one table "
                                + "argument with row or set semantics."),
                ErrorSpec.ofSelect(
                        "partition by on broadcast table",
                        BroadcastLookupFunction.class,
                        "SELECT * FROM f(input => TABLE t PARTITION BY name, rules => TABLE t_rules PARTITION BY name)",
                        "PARTITION BY or ORDER BY are not supported for table arguments with broadcast semantics."),
                ErrorSpec.ofSelect(
                        "broadcast state without broadcast table",
                        InvalidBroadcastStateFunction.class,
                        "SELECT * FROM f(input => TABLE t PARTITION BY name)",
                        "Broadcast state entry 's' requires at least one table argument with broadcast semantics."),
                ErrorSpec.ofSelect(
                        "notify stateful sets without set semantic table",
                        InvalidNotifyStatefulSetsWithRowFunction.class,
                        "SELECT * FROM f(input => TABLE t, rule => TABLE t_rules)",
                        "Table argument 'rule' notifies stateful sets which requires at least one "
                                + "table argument with set semantics."),
                ErrorSpec.ofSelect(
                        "missing on_time for broadcast table",
                        BroadcastTimersFunction.class,
                        "SELECT * FROM f(input => TABLE t_watermarked PARTITION BY name, rule => TABLE t_rules, on_time => DESCRIPTOR(ts))",
                        "Invalid time attribute declaration. If multiple tables are declared, the `on_time` argument "
                                + "must reference a time column for each table argument or none. "
                                + "Missing time attributes for: [rule]"),
                ErrorSpec.ofSelect(
                        "order by on broadcast table",
                        BroadcastTimersFunction.class,
                        "SELECT * FROM f(input => TABLE t_watermarked PARTITION BY name, rule => TABLE t_watermarked_rules ORDER BY ts, on_time => DESCRIPTOR(ts))",
                        "PARTITION BY or ORDER BY are not supported for table arguments with broadcast semantics."),
                ErrorSpec.ofSelect(
                        "pass-through columns next to broadcast table",
                        InvalidPassThroughBroadcastFunction.class,
                        "SELECT * FROM f(input => TABLE t, rule => TABLE t_rules)",
                        "Pass-through columns are not supported if multiple table arguments are declared."),
                ErrorSpec.ofSelect(
                        "updates into insert-only broadcast table arg",
                        BroadcastLookupFunction.class,
                        "SELECT * FROM f(input => TABLE t PARTITION BY name, rules => TABLE t_updating)",
                        "StreamPhysicalProcessTableFunction doesn't support consuming update changes"),
                ErrorSpec.ofSelect(
                        "row instead of table",
                        RowSemanticTableFunction.class,
                        "SELECT * FROM f(r => ROW(42), i => 1)",
                        "Invalid argument value. Argument 'r' expects a table to be passed."),
                ErrorSpec.ofSelect(
                        "table as row partition by",
                        RowSemanticTableFunction.class,
                        "SELECT * FROM f(r => TABLE t PARTITION BY name, i => 1)",
                        "Only tables with set semantics may be partitioned. "
                                + "Invalid PARTITION BY clause in the 0-th operand of table function 'f'"),
                ErrorSpec.ofSelect(
                        "invalid partition by clause",
                        SetSemanticTableFunction.class,
                        "SELECT * FROM f(r => TABLE t PARTITION BY invalid, i => 1)",
                        "Invalid column 'invalid' for PARTITION BY clause. Available columns are: [name, score]"),
                ErrorSpec.ofSelect(
                        "order by on row semantic table",
                        RowSemanticTableFunction.class,
                        "SELECT * FROM f(r => TABLE t_watermarked ORDER BY ts, i => 1)",
                        "Only tables with set semantics may be ordered."),
                ErrorSpec.ofSelect(
                        "order by on non-timestamp column",
                        SetSemanticTableFunction.class,
                        "SELECT * FROM f(r => TABLE t_watermarked PARTITION BY name ORDER BY score, i => 1)",
                        "Invalid ORDER BY clause for table argument 'r'. "
                                + "The first ORDER BY column must be a TIMESTAMP or TIMESTAMP_LTZ column (up to precision 3). "
                                + "However, column 'score' has data type 'INT'."),
                ErrorSpec.ofSelect(
                        "order by descending timestamp",
                        SetSemanticTableFunction.class,
                        "SELECT * FROM f(r => TABLE t_watermarked PARTITION BY name ORDER BY ts DESC, i => 1)",
                        "Invalid ORDER BY clause for table argument 'r'. "
                                + "The first ORDER BY column on a timestamp column must be in ascending order."),
                ErrorSpec.ofSelect(
                        "order by mismatch with on_time",
                        SetSemanticTableFunction.class,
                        "WITH dual_ts AS (SELECT name, score, ts, TO_TIMESTAMP_LTZ(10000, 3) AS ts2 FROM t_watermarked) "
                                + "SELECT * FROM f(r => TABLE dual_ts PARTITION BY name ORDER BY ts2, i => 1, on_time => DESCRIPTOR(ts))",
                        "Invalid ORDER BY clause for table argument 'r'. When both ORDER BY and the 'on_time' "
                                + "argument are defined, the referenced timestamp columns must match."),
                ErrorSpec.ofSelect(
                        "order by duplicate column",
                        SetSemanticTableFunction.class,
                        "SELECT * FROM f(r => TABLE t_watermarked PARTITION BY name ORDER BY (ts, score, ts), i => 1)",
                        "Invalid ORDER BY clause for table argument 'r'. "
                                + "Column 'ts' appears more than once in ORDER BY."),
                ErrorSpec.ofSelect(
                        "order by on non-time attribute",
                        SetSemanticTableFunction.class,
                        "WITH dual_ts AS (SELECT name, score, TO_TIMESTAMP_LTZ(10000, 3) AS ts FROM t_watermarked) "
                                + "SELECT * FROM f(r => TABLE dual_ts PARTITION BY name ORDER BY ts, i => 1)",
                        "Invalid ORDER BY clause for table argument 'r'. The first ORDER BY "
                                + "column 'ts' is not a valid time attribute. Only columns with "
                                + "a watermark declaration qualify for ORDER BY. Also, make sure "
                                + "that the watermarked column is forwarded without any modification."),
                ErrorSpec.ofSelect(
                        "updates into insert-only table arg",
                        SetSemanticTableFunction.class,
                        "SELECT * FROM f(r => TABLE t_updating PARTITION BY name, i => 1)",
                        "StreamPhysicalProcessTableFunction doesn't support consuming update changes"),
                ErrorSpec.ofSelect(
                        "updates into POJO table arg",
                        InvalidTypedUpdatingArgFunction.class,
                        "SELECT * FROM f(r => TABLE t_updating, i => 1)",
                        "Table arguments that support updates must use a row type."),
                ErrorSpec.ofSelect(
                        "uid conflict",
                        SetSemanticTableFunction.class,
                        "SELECT * FROM f(r => TABLE t PARTITION BY name, i => 42, uid => 'same') "
                                + "UNION ALL SELECT * FROM f(r => TABLE t PARTITION BY name, i => 999, uid => 'same')",
                        "Duplicate unique identifier 'same' detected among process table functions. "
                                + "Make sure that all PTF calls have an identifier defined that is globally unique."),
                ErrorSpec.ofSelect(
                        "no updates and pass through",
                        UpdatingPassThrough.class,
                        "SELECT * FROM f(r => TABLE t PARTITION BY name)",
                        "Signatures with updating inputs must not pass columns through."),
                ErrorSpec.ofSelect(
                        "invalid descriptor",
                        DescriptorFunction.class,
                        "SELECT * FROM f(columnList1 => NULL, columnList3 => DESCRIPTOR(b.INVALID))",
                        "column alias must be a simple identifier"),
                ErrorSpec.ofSelect(
                        "ambiguous on_time reference",
                        RowSemanticTableFunction.class,
                        "WITH duplicate_ts AS (SELECT ts AS ts1, ts AS ts2 FROM t_watermarked) "
                                + "SELECT * FROM f(r => TABLE duplicate_ts, i => 1, on_time => DESCRIPTOR(ts1, ts2))",
                        "Ambiguous time attribute found. The `on_time` argument must reference at "
                                + "most one column in a table argument. Currently, the columns in "
                                + "`on_time` point to both 'ts1' and 'ts2' in table argument 'r'."),
                ErrorSpec.ofSelect(
                        "invalid on_time data type",
                        RequiredTimeFunction.class,
                        "SELECT * FROM f(r => TABLE t_watermarked)",
                        "Table argument 'r' requires a time attribute. "
                                + "Please provide one using the implicit `on_time` argument. "
                                + "For example: myFunction(..., on_time => DESCRIPTOR(`my_timestamp`)"),
                ErrorSpec.ofSelect(
                        "invalid on_time column",
                        RowSemanticTableFunction.class,
                        "SELECT * FROM f(r => TABLE t_watermarked, i => 1, on_time => DESCRIPTOR(ts, INVALID))",
                        "Invalid time attribute declaration. Each column in the `on_time` argument must "
                                + "reference at least one column in one of the table arguments. "
                                + "Unknown references: [INVALID]"),
                ErrorSpec.ofSelect(
                        "invalid optional table argument",
                        OptionalUntypedTable.class,
                        "SELECT * FROM f()",
                        "Table arguments must not be optional."),
                ErrorSpec.ofSelect(
                        "no upsert support for tables with row semantics",
                        InvalidUpdatingSemanticsFunction.class,
                        "SELECT * FROM f(r => TABLE t)",
                        "PTFs that take table arguments with row semantics don't support upsert output. "
                                + "Table argument 'r' of function 'f' must use set semantics."),
                ErrorSpec.ofSelect(
                        "ORDER BY on a table argument that rejects it",
                        NoOrderByFunction.class,
                        "SELECT * FROM f(r => TABLE t_watermarked PARTITION BY name ORDER BY ts)",
                        "Table argument 'r' does not support an ORDER BY clause. Remove it, and use "
                                + "an argument of the function to order records if the function "
                                + "offers one."),
                ErrorSpec.ofSelect(
                        "on_time is not supported on updating output",
                        UpdatingUpsertFunction.class,
                        "SELECT * FROM f(r => TABLE t_watermarked PARTITION BY name, on_time => DESCRIPTOR(ts))",
                        "Time operations using the `on_time` argument are currently not supported for "
                                + "PTFs that consume or produce updates."),
                ErrorSpec.ofInsertInto(
                        "upsert output into sink without primary key",
                        UpdatingUpsertFunction.class,
                        "INSERT INTO t_no_pk_sink SELECT * FROM f(r => TABLE t_updating PARTITION BY name)",
                        "There is a changelog mismatch between two operators. "
                                + "One produces an upsert changelog (UPDATE_AFTER without UPDATE_BEFORE). "
                                + "The other requires a retract changelog (UPDATE_BEFORE and UPDATE_AFTER), for example a sink without a primary key. "
                                + "In such cases, ensure that the sink is able to digest upserts where the PRIMARY KEY serves as the upsert key, or make the input produce UPDATE_BEFORE.\n\n"
                                + "The conflict is at:\n"
                                + "Sink(expectedChangelogMode=[I,UB,UA,D])\n"
                                + "  +- ProcessTableFunction(changelogMode=[I,UA,D])"),
                ErrorSpec.ofSelect(
                        "upsert conflict that does not surface at a sink",
                        UpdatingUpsertFunction.class,
                        "SELECT name, SUM(`count`) OVER (PARTITION BY name ORDER BY name) "
                                + "FROM f(r => TABLE t_updating PARTITION BY name)",
                        "Can't generate a valid execution plan for the given query because of a "
                                + "changelog mismatch"),
                ErrorSpec.ofSelect(
                        // t_upsert produces an upsert changelog.
                        // the table argument for f requires a retract changelog
                        "retract requirement on an upsert table arg",
                        SetSemanticTableRetractArgFunction.class,
                        "SELECT * FROM f(r => TABLE t_upsert PARTITION BY name)",
                        "Can't generate a valid execution plan for the given query because of a "
                                + "changelog mismatch"),
                ErrorSpec.ofInsertInto(
                        "upsert conflict buried below a calc",
                        UpdatingUpsertFunction.class,
                        "INSERT INTO t_no_pk_sink SELECT name, name0, `count`, mode "
                                + "FROM f(r => TABLE t_updating PARTITION BY name) WHERE name0 <> ''",
                        "There is a changelog mismatch between two operators. "
                                + "One produces an upsert changelog (UPDATE_AFTER without UPDATE_BEFORE). "
                                + "The other requires a retract changelog (UPDATE_BEFORE and UPDATE_AFTER), for example a sink without a primary key. "
                                + "In such cases, ensure that the sink is able to digest upserts where the PRIMARY KEY serves as the upsert key, or make the input produce UPDATE_BEFORE.\n\n"
                                + "The conflict is at:\n"
                                + "Sink(expectedChangelogMode=[I,UB,UA,D])\n"
                                + "  +- Calc(changelogMode=[I,UA,D])"),
                ErrorSpec.ofSelect(
                        "no pass-through for multiple table args",
                        InvalidPassThroughTables.class,
                        "SELECT * FROM f(r1 => TABLE t, r2 => TABLE t)",
                        "Pass-through columns are not supported if multiple table arguments are declared."),
                ErrorSpec.ofSelect(
                        "on_time must be declared for multiple table args",
                        MultiInputFunction.class,
                        "SELECT * FROM f(in1 => TABLE t PARTITION BY name, in2 => TABLE t_watermarked PARTITION BY name, "
                                + "on_time => DESCRIPTOR(ts))",
                        "Invalid time attribute declaration. If multiple tables are declared, "
                                + "the `on_time` argument must reference a time column for each table argument "
                                + "or none. Missing time attributes for: [in1]"),
                ErrorSpec.ofSelect(
                        "different partition keys by data type",
                        MultiInputFunction.class,
                        "SELECT * FROM f(in1 => TABLE t PARTITION BY score, in2 => TABLE t PARTITION BY name)",
                        "Invalid PARTITION BY columns. The number of columns and their data types must match across all "
                                + "involved table arguments. Given partition key sets: [INT NOT NULL], [VARCHAR(5) NOT NULL]"),
                ErrorSpec.ofSelect(
                        "different partition keys by column count",
                        MultiInputFunction.class,
                        "SELECT * FROM f(in1 => TABLE t PARTITION BY score, in2 => TABLE t)",
                        "Invalid PARTITION BY columns. The number of columns and their data types must match across all "
                                + "involved table arguments. Given partition key sets: [INT NOT NULL], []"),
                ErrorSpec.ofSelect(
                        "maximum table arguments reached",
                        HighMultiInputFunction.class,
                        "SELECT * FROM f("
                                + "in1 => TABLE t PARTITION BY score, "
                                + "in2 => TABLE t PARTITION BY score, "
                                + "in3 => TABLE t PARTITION BY score, "
                                + "in4 => TABLE t PARTITION BY score, "
                                + "in5 => TABLE t PARTITION BY score, "
                                + "in6 => TABLE t PARTITION BY score, "
                                + "in7 => TABLE t PARTITION BY score, "
                                + "in8 => TABLE t PARTITION BY score, "
                                + "in9 => TABLE t PARTITION BY score, "
                                + "in10 => TABLE t PARTITION BY score, "
                                + "in11 => TABLE t PARTITION BY score, "
                                + "in12 => TABLE t PARTITION BY score, "
                                + "in13 => TABLE t PARTITION BY score, "
                                + "in14 => TABLE t PARTITION BY score, "
                                + "in15 => TABLE t PARTITION BY score, "
                                + "in16 => TABLE t PARTITION BY score, "
                                + "in17 => TABLE t PARTITION BY score, "
                                + "in18 => TABLE t PARTITION BY score, "
                                + "in19 => TABLE t PARTITION BY score, "
                                + "in20 => TABLE t PARTITION BY score, "
                                + "in21 => TABLE t PARTITION BY score"
                                + ")",
                        "Unsupported table argument count. Currently, the number of input tables is limited to 20."),
                ErrorSpec.ofTableApi(
                        "invalid scalar args",
                        TypedRowSemanticTableFunction.class,
                        env -> env.from("t").process("f", 1.99),
                        "Invalid argument type at position 1. Data type INT expected but DOUBLE NOT NULL passed."),
                ErrorSpec.ofTableApi(
                        "invalid table args in Table API",
                        TypedRowSemanticTableFunction.class,
                        env -> env.fromValues(row("Bob", 1.99)).process("f", 1),
                        "Invalid argument value. Argument 'u' expects a typed table, but the provided "
                                + "table is incompatible and cannot be cast to the target type."),
                ErrorSpec.ofTableApi(
                        "decimal scalar arg that overflows the declared precision",
                        ScalarDecimalArgFunction.class,
                        env -> env.fromCall("f", new BigDecimal("123.456")),
                        "The value '123.456' does not fit the expected data type"),
                ErrorSpec.ofSelect(
                        "decimal scalar arg that overflows the declared precision in SQL",
                        ScalarDecimalArgFunction.class,
                        "SELECT * FROM f(123.456)",
                        "The value '123.456' does not fit the expected data type"),
                ErrorSpec.ofSelect(
                        "non-decimal numeric constant that overflows the declared precision",
                        ScalarDecimalArgFunction.class,
                        "SELECT * FROM f(123)",
                        "The value '123' does not fit the expected data type"));
    }

    /** Testing function. */
    public static class InvalidTypedUpdatingArgFunction extends ProcessTableFunction<String> {
        @SuppressWarnings("unused")
        public void eval(@ArgumentHint({ROW_SEMANTIC_TABLE, SUPPORT_UPDATES}) User u, Integer i) {}
    }

    /** Testing function. */
    public static class InvalidBroadcastOnlyFunction extends ProcessTableFunction<String> {
        @SuppressWarnings("unused")
        public void eval(@ArgumentHint(BROADCAST_SEMANTIC_TABLE) Row rule) {}
    }

    /** Testing function. */
    public static class InvalidPassThroughBroadcastFunction extends ProcessTableFunction<String> {
        @SuppressWarnings("unused")
        public void eval(
                @ArgumentHint({ROW_SEMANTIC_TABLE, PASS_COLUMNS_THROUGH}) Row input,
                @ArgumentHint(BROADCAST_SEMANTIC_TABLE) Row rule) {}
    }

    /** Testing function. */
    public static class InvalidBroadcastStateFunction extends ProcessTableFunction<String> {
        @SuppressWarnings("unused")
        public void eval(
                @StateHint(StateKind.BROADCAST) MapView<String, Integer> s,
                @ArgumentHint(SET_SEMANTIC_TABLE) Row input) {}
    }

    /** Testing function. */
    public static class InvalidNotifyStatefulSetsWithRowFunction
            extends ProcessTableFunction<String> {
        @SuppressWarnings("unused")
        public void eval(
                @StateHint MapView<String, Integer> s,
                @ArgumentHint(ROW_SEMANTIC_TABLE) Row input,
                @ArgumentHint({BROADCAST_SEMANTIC_TABLE, NOTIFY_STATEFUL_SETS}) Row rule) {}
    }

    /** Testing function. */
    public static class UpdatingBroadcastFunction extends ProcessTableFunction<String> {
        @SuppressWarnings("unused")
        public void eval(
                @StateHint(StateKind.BROADCAST) MapView<String, Long> s,
                @ArgumentHint(SET_SEMANTIC_TABLE) Row input,
                @ArgumentHint({BROADCAST_SEMANTIC_TABLE, SUPPORT_UPDATES}) Row rule) {}
    }

    public static class InvalidMultiTableWithRowFunction extends ProcessTableFunction<String> {
        @SuppressWarnings("unused")
        public void eval(
                @ArgumentHint({SET_SEMANTIC_TABLE, OPTIONAL_PARTITION_BY}) Row r1,
                @ArgumentHint(ROW_SEMANTIC_TABLE) Row r2) {}
    }

    /** Testing function. */
    public static class NoProcessTableFunction extends TableFunction<String> {

        @Override
        public TypeInference getTypeInference(DataTypeFactory typeFactory) {
            return TypeInference.newBuilder()
                    .staticArguments(
                            StaticArgument.table(
                                    "r",
                                    Row.class,
                                    false,
                                    EnumSet.of(StaticArgumentTrait.ROW_SEMANTIC_TABLE)))
                    .outputTypeStrategy(callContext -> Optional.of(DataTypes.STRING()))
                    .build();
        }

        @SuppressWarnings("unused")
        public void eval(Row r) {}
    }

    /** Testing function. */
    public static class NoOrderByFunction extends ProcessTableFunction<String> {

        @Override
        public TypeInference getTypeInference(DataTypeFactory typeFactory) {
            return TypeInference.newBuilder()
                    .staticArguments(
                            StaticArgument.table(
                                    "r",
                                    Row.class,
                                    false,
                                    EnumSet.of(
                                            StaticArgumentTrait.TABLE,
                                            StaticArgumentTrait.SET_SEMANTIC_TABLE,
                                            StaticArgumentTrait.NO_ORDER_BY)))
                    .outputTypeStrategy(callContext -> Optional.of(DataTypes.STRING()))
                    .build();
        }

        @SuppressWarnings("unused")
        public void eval(Row r) {}
    }

    /** Testing function. */
    public static class ReservedArgFunction extends ProcessTableFunction<String> {
        @SuppressWarnings("unused")
        public void eval(String uid) {}
    }

    /** Testing function. */
    public static class RowSemanticUpdatingFunction extends ProcessTableFunction<String> {
        @SuppressWarnings("unused")
        public void eval(@ArgumentHint({ROW_SEMANTIC_TABLE, SUPPORT_UPDATES}) Row r) {}
    }

    /** Testing function. */
    public static class SetSemanticIgnoreRetractionsFunction extends ProcessTableFunction<String> {
        @SuppressWarnings("unused")
        public void eval(
                @ArgumentHint({SET_SEMANTIC_TABLE, SUPPORT_UPDATES, IGNORE_RETRACTIONS}) Row r) {}
    }

    /** Testing function. */
    public static class UpdatingPassThrough extends ProcessTableFunction<String> {
        @SuppressWarnings("unused")
        public void eval(
                @ArgumentHint({SET_SEMANTIC_TABLE, SUPPORT_UPDATES, PASS_COLUMNS_THROUGH}) Row r) {}
    }

    /** Testing function. */
    public static class OptionalUntypedTable extends ProcessTableFunction<String> {
        @SuppressWarnings("unused")
        public void eval(@ArgumentHint(value = ROW_SEMANTIC_TABLE, isOptional = true) Row r) {}
    }

    /** Testing function. */
    public static class InvalidPassThroughTables extends ProcessTableFunction<String> {
        @SuppressWarnings("unused")
        public void eval(
                @ArgumentHint({SET_SEMANTIC_TABLE, PASS_COLUMNS_THROUGH}) Row r1,
                @ArgumentHint({SET_SEMANTIC_TABLE, PASS_COLUMNS_THROUGH}) Row r2) {}
    }

    /** Testing function. */
    public static class HighMultiInputFunction extends AppendProcessTableFunctionBase {
        @SuppressWarnings("unused")
        public void eval(
                @ArgumentHint(SET_SEMANTIC_TABLE) Row in1,
                @ArgumentHint(SET_SEMANTIC_TABLE) Row in2,
                @ArgumentHint(SET_SEMANTIC_TABLE) Row in3,
                @ArgumentHint(SET_SEMANTIC_TABLE) Row in4,
                @ArgumentHint(SET_SEMANTIC_TABLE) Row in5,
                @ArgumentHint(SET_SEMANTIC_TABLE) Row in6,
                @ArgumentHint(SET_SEMANTIC_TABLE) Row in7,
                @ArgumentHint(SET_SEMANTIC_TABLE) Row in8,
                @ArgumentHint(SET_SEMANTIC_TABLE) Row in9,
                @ArgumentHint(SET_SEMANTIC_TABLE) Row in10,
                @ArgumentHint(SET_SEMANTIC_TABLE) Row in11,
                @ArgumentHint(SET_SEMANTIC_TABLE) Row in12,
                @ArgumentHint(SET_SEMANTIC_TABLE) Row in13,
                @ArgumentHint(SET_SEMANTIC_TABLE) Row in14,
                @ArgumentHint(SET_SEMANTIC_TABLE) Row in15,
                @ArgumentHint(SET_SEMANTIC_TABLE) Row in16,
                @ArgumentHint(SET_SEMANTIC_TABLE) Row in17,
                @ArgumentHint(SET_SEMANTIC_TABLE) Row in18,
                @ArgumentHint(SET_SEMANTIC_TABLE) Row in19,
                @ArgumentHint(SET_SEMANTIC_TABLE) Row in20,
                @ArgumentHint(SET_SEMANTIC_TABLE) Row in21)
                throws Exception {}
    }

    private static class ErrorSpec {
        private final String description;
        private final Class<? extends UserDefinedFunction> functionClass;
        private final @Nullable String selectSql;
        private final @Nullable String insertIntoSql;
        private final @Nullable Function<TableEnvironment, Table> selectTableApi;
        private final String errorMessage;

        private ErrorSpec(
                String description,
                Class<? extends UserDefinedFunction> functionClass,
                @Nullable String selectSql,
                @Nullable String insertIntoSql,
                @Nullable Function<TableEnvironment, Table> selectTableApi,
                String errorMessage) {
            this.description = description;
            this.functionClass = functionClass;
            this.selectSql = selectSql;
            this.selectTableApi = selectTableApi;
            this.insertIntoSql = insertIntoSql;
            this.errorMessage = errorMessage;
        }

        static ErrorSpec ofSelect(
                String description,
                Class<? extends UserDefinedFunction> functionClass,
                String selectSql,
                String errorMessage) {
            return new ErrorSpec(description, functionClass, selectSql, null, null, errorMessage);
        }

        static ErrorSpec ofInsertInto(
                String description,
                Class<? extends UserDefinedFunction> functionClass,
                String insertIntoSql,
                String errorMessage) {
            return new ErrorSpec(
                    description, functionClass, null, insertIntoSql, null, errorMessage);
        }

        static ErrorSpec ofTableApi(
                String description,
                Class<? extends UserDefinedFunction> functionClass,
                Function<TableEnvironment, Table> selectTableApi,
                String errorMessage) {
            return new ErrorSpec(
                    description, functionClass, null, null, selectTableApi, errorMessage);
        }

        @Override
        public String toString() {
            return description;
        }
    }
}
