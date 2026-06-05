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

import org.apache.flink.table.api.ExplainDetail;
import org.apache.flink.table.api.TableConfig;
import org.apache.flink.table.api.TableException;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.planner.plan.common.MLPredictTableFunctionTestBase;
import org.apache.flink.table.planner.utils.JavaScalaConversionUtil;
import org.apache.flink.table.planner.utils.TableTestUtil;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Collections;

import static org.apache.flink.core.testutils.FlinkAssertions.anyCauseMatches;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for model table value function in stream mode. */
public class MLPredictTableFunctionTest extends MLPredictTableFunctionTestBase {

    @Override
    protected TableTestUtil getUtil() {
        return streamTestUtil(TableConfig.getDefault());
    }

    @Override
    @BeforeEach
    public void setup() {
        util = getUtil();

        // Create test table with stream-specific columns
        util.tableEnv()
                .executeSql(
                        "CREATE TABLE MyTable (\n"
                                + "  a INT,\n"
                                + "  b BIGINT,\n"
                                + "  c STRING,\n"
                                + "  d DECIMAL(10, 3),\n"
                                + "  rowtime TIMESTAMP(3),\n"
                                + "  proctime as PROCTIME(),\n"
                                + "  WATERMARK FOR rowtime AS rowtime - INTERVAL '1' SECOND\n"
                                + ") with (\n"
                                + "  'connector' = 'values'\n"
                                + ")");

        // Create test model
        util.tableEnv()
                .executeSql(
                        "CREATE MODEL MyModel\n"
                                + "INPUT (a INT, b BIGINT)\n"
                                + "OUTPUT(e STRING, f ARRAY<INT>)\n"
                                + "with (\n"
                                + "  'provider' = 'test-model',\n"
                                + "  'endpoint' = 'someendpoint',\n"
                                + "  'task' = 'text_generation'\n"
                                + ")");
    }

    @Test
    public void testInputTableIsInsertOnlyStream() {
        String sql =
                "SELECT *\n" + "FROM ML_PREDICT(TABLE MyTable, MODEL MyModel, DESCRIPTOR(a, b))";
        util.verifyRelPlan(
                sql,
                JavaScalaConversionUtil.toScala(
                        Collections.singletonList(ExplainDetail.CHANGELOG_MODE)));
    }

    @Test
    public void testInputTableIsCdcStream() {
        util.tableEnv()
                .executeSql(
                        "CREATE TABLE CdcTable(\n"
                                + "  a INT,\n"
                                + "  b BIGINT,\n"
                                + "  PRIMARY KEY (a) NOT ENFORCED\n"
                                + ") WITH (\n"
                                + "  'connector' = 'values',\n"
                                + "  'changelog-mode' = 'I,UA,UB,D'"
                                + ")");
        String sql =
                "SELECT *\n" + "FROM ML_PREDICT(TABLE CdcTable, MODEL MyModel, DESCRIPTOR(a, b))";
        assertThatThrownBy(() -> util.verifyRelPlan(sql))
                .isInstanceOf(TableException.class)
                .hasMessageContaining(
                        "StreamPhysicalMLPredictTableFunction doesn't support consuming update and delete changes which is produced by node TableSourceScan(table=[[default_catalog, default_database, CdcTable]], fields=[a, b])");
    }

    @Test
    void testOnTimeArgumentNotAllowed() {
        // ML_PREDICT disables the implicit system arguments. Supplying `on_time` must be rejected
        // at the SQL level even though ML_PREDICT is handled by a dedicated optimizer rule.
        String sql =
                "SELECT * FROM ML_PREDICT(INPUT => TABLE MyTable, MODEL => MODEL MyModel, "
                        + "ARGS => DESCRIPTOR(a, b), on_time => DESCRIPTOR(rowtime))";
        assertThatThrownBy(() -> util.verifyRelPlan(sql))
                .satisfies(
                        anyCauseMatches(
                                "The 'on_time' argument is not supported because function "
                                        + "'ML_PREDICT' does not use system arguments."));
    }

    @Test
    void testUidArgumentNotAllowed() {
        String sql =
                "SELECT * FROM ML_PREDICT(INPUT => TABLE MyTable, MODEL => MODEL MyModel, "
                        + "ARGS => DESCRIPTOR(a, b), uid => 'my-uid')";
        assertThatThrownBy(() -> util.verifyRelPlan(sql))
                .satisfies(
                        anyCauseMatches(
                                "The 'uid' argument is not supported because function "
                                        + "'ML_PREDICT' does not use system arguments."));
    }

    @Test
    public void testIllegalConfig() {
        assertThatThrownBy(
                        () ->
                                util.verifyRelPlan(
                                        "SELECT *\n"
                                                + "FROM TABLE(ML_PREDICT(TABLE MyTable, MODEL MyModel, DESCRIPTOR(a, b), MAP['async', true]))"))
                .isInstanceOf(ValidationException.class)
                .hasRootCauseMessage(
                        "No match found for function signature ML_PREDICT(<RecordType(INTEGER a, BIGINT b, VARCHAR(2147483647) c, DECIMAL(10, 3) d, TIMESTAMP(3) *ROWTIME* rowtime, TIMESTAMP_LTZ(3) *PROCTIME* proctime)>, <RecordType(VARCHAR(2147483647) e, INTEGER ARRAY f)>, <COLUMN_LIST>, <(CHAR(5), BOOLEAN) MAP>).\n"
                                + "Supported signatures are:\n"
                                + "ML_PREDICT(INPUT => {TABLE, ROW SEMANTIC TABLE, PRESERVE TIME ATTRIBUTES}, MODEL => {MODEL}, ARGS => DESCRIPTOR, CONFIG => MAP<STRING, STRING>)");

        assertThatThrownBy(
                        () ->
                                util.verifyRelPlan(
                                        "SELECT *\n"
                                                + "FROM TABLE(ML_PREDICT(TABLE MyTable, MODEL MyModel, DESCRIPTOR(a, b), MAP['async', 'yes']))"))
                .hasCauseInstanceOf(ValidationException.class)
                .hasStackTraceContaining("Failed to parse the config.");

        assertThatThrownBy(
                        () ->
                                util.verifyRelPlan(
                                        "SELECT *\n"
                                                + "FROM TABLE(ML_PREDICT(TABLE MyTable, MODEL MyModel, DESCRIPTOR(a, b), MAP['async', 'true', 'max-concurrent-operations', '-1']))"))
                .hasCauseInstanceOf(ValidationException.class)
                .hasStackTraceContaining(
                        "Invalid runtime config option 'max-concurrent-operations'. Its value should be positive integer but was -1.");

        assertThatThrownBy(
                        () ->
                                util.verifyRelPlan(
                                        "SELECT *\n"
                                                + "FROM TABLE(ML_PREDICT(TABLE MyTable, MODEL MyModel, DESCRIPTOR(a, b), MAP['async', 'true', 'capacity', CAST(-1 AS STRING)]))"))
                .hasCauseInstanceOf(ValidationException.class)
                .hasStackTraceContaining(
                        "Config parameter should be a MAP data type consisting of String literals.");

        assertThatThrownBy(
                        () ->
                                util.verifyExecPlan(
                                        "SELECT *\n"
                                                + "FROM TABLE(ML_PREDICT(TABLE MyTable, MODEL MyModel, DESCRIPTOR(a, b), MAP['async', 'true']))"))
                .isInstanceOf(TableException.class)
                .hasMessageContaining(
                        "Require async mode, but model provider org.apache.flink.table.factories.TestModelProviderFactory$TestModelProviderMock doesn't support async mode.");
    }
}
