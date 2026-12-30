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
import org.apache.flink.table.api.config.ExecutionConfigOptions;
import org.apache.flink.table.planner.utils.TableTestBase;
import org.apache.flink.table.planner.utils.TableTestUtil;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Collections;

/**
 * Plan tests for the TO_CHANGELOG built-in process table function. Uses {@link
 * ExplainDetail#CHANGELOG_MODE} to verify changelog mode propagation through the plan.
 */
public class ToChangelogTest extends TableTestBase {

    private static final java.util.List<ExplainDetail> CHANGELOG_MODE =
            Collections.singletonList(ExplainDetail.CHANGELOG_MODE);

    private TableTestUtil util;

    @BeforeEach
    void setup() {
        util = streamTestUtil(TableConfig.getDefault());
    }

    @Test
    void testRetractSource() {
        util.tableEnv()
                .executeSql(
                        "CREATE TABLE retract_source ("
                                + "  id INT,"
                                + "  name STRING,"
                                + "  PRIMARY KEY (id) NOT ENFORCED"
                                + ") WITH ("
                                + "  'connector' = 'values',"
                                + "  'changelog-mode' = 'I,UB,UA,D'"
                                + ")");
        util.verifyRelPlan(
                "SELECT * FROM TO_CHANGELOG(input => TABLE retract_source)", CHANGELOG_MODE);
    }

    @Test
    void testUpsertSource() {
        util.tableEnv()
                .executeSql(
                        "CREATE TABLE upsert_source ("
                                + "  id INT,"
                                + "  name STRING,"
                                + "  PRIMARY KEY (id) NOT ENFORCED"
                                + ") WITH ("
                                + "  'connector' = 'values',"
                                + "  'changelog-mode' = 'I,UA,D'"
                                + ")");
        util.verifyRelPlan(
                "SELECT * FROM TO_CHANGELOG(input => TABLE upsert_source)", CHANGELOG_MODE);
    }

    @Test
    void testInsertSource() {
        util.tableEnv()
                .executeSql(
                        "CREATE TABLE insert_only_source ("
                                + "  id INT,"
                                + "  name STRING"
                                + ") WITH ('connector' = 'values')");
        util.verifyRelPlan(
                "SELECT * FROM TO_CHANGELOG(input => TABLE insert_only_source)", CHANGELOG_MODE);
    }

    @Test
    void testRetractPartitionBy() {
        util.tableEnv()
                .executeSql(
                        "CREATE TABLE retract_source ("
                                + "  id INT,"
                                + "  name STRING,"
                                + "  PRIMARY KEY (id) NOT ENFORCED"
                                + ") WITH ("
                                + "  'connector' = 'values',"
                                + "  'changelog-mode' = 'I,UB,UA,D'"
                                + ")");
        util.verifyRelPlan(
                "SELECT * FROM TO_CHANGELOG(input => TABLE retract_source PARTITION BY id)",
                CHANGELOG_MODE);
    }

    @Test
    void testUpsertPartitionBy() {
        util.tableEnv()
                .executeSql(
                        "CREATE TABLE upsert_source ("
                                + "  id INT,"
                                + "  name STRING,"
                                + "  PRIMARY KEY (id) NOT ENFORCED"
                                + ") WITH ("
                                + "  'connector' = 'values',"
                                + "  'changelog-mode' = 'I,UA,D'"
                                + ")");
        util.verifyRelPlan(
                "SELECT * FROM TO_CHANGELOG("
                        + "input => TABLE upsert_source PARTITION BY id, "
                        + "op => DESCRIPTOR(op), "
                        + "op_mapping => MAP['INSERT,UPDATE_AFTER', 'C', 'DELETE', 'D'])",
                CHANGELOG_MODE);
    }

    @Test
    void testUpsertPartitionByNoUpdateBeforeAndDelete() {
        util.tableEnv()
                .executeSql(
                        "CREATE TABLE upsert_source ("
                                + "  id INT,"
                                + "  name STRING,"
                                + "  PRIMARY KEY (id) NOT ENFORCED"
                                + ") WITH ("
                                + "  'connector' = 'values',"
                                + "  'changelog-mode' = 'I,UA,D'"
                                + ")");
        util.verifyRelPlan(
                "SELECT * FROM TO_CHANGELOG("
                        + "input => TABLE upsert_source PARTITION BY id, "
                        + "op => DESCRIPTOR(op), "
                        + "op_mapping => MAP['INSERT,UPDATE_AFTER', 'C'])",
                CHANGELOG_MODE);
    }

    @Test
    void testUpsertSourceProducesFullDeletes() {
        util.tableEnv()
                .executeSql(
                        "CREATE TABLE upsert_source ("
                                + "  id INT,"
                                + "  name STRING,"
                                + "  PRIMARY KEY (id) NOT ENFORCED"
                                + ") WITH ("
                                + "  'connector' = 'values',"
                                + "  'changelog-mode' = 'I,UA,D'"
                                + ")");
        util.verifyRelPlan(
                "SELECT * FROM TO_CHANGELOG("
                        + "input => TABLE upsert_source, "
                        + "produces_full_deletes => true)",
                CHANGELOG_MODE);
    }

    @Test
    void testUpsertSourceKeyOnlyDeletes() {
        util.tableEnv()
                .executeSql(
                        "CREATE TABLE upsert_source ("
                                + "  id INT,"
                                + "  name STRING,"
                                + "  PRIMARY KEY (id) NOT ENFORCED"
                                + ") WITH ("
                                + "  'connector' = 'values',"
                                + "  'changelog-mode' = 'I,UA,D'"
                                + ")");
        util.verifyRelPlan(
                "SELECT * FROM TO_CHANGELOG("
                        + "input => TABLE upsert_source, "
                        + "produces_full_deletes => false)",
                CHANGELOG_MODE);
    }

    @Test
    void testInsertsAndUpdatesWithoutUpsertKey() {
        util.tableEnv()
                .executeSql(
                        "CREATE TABLE upsert_source ("
                                + "  id INT,"
                                + "  name STRING,"
                                + "  PRIMARY KEY (id) NOT ENFORCED"
                                + ") WITH ("
                                + "  'connector' = 'values',"
                                + "  'changelog-mode' = 'I,UA,D'"
                                + ")");
        util.tableEnv().executeSql("CREATE VIEW names AS SELECT name FROM upsert_source");
        util.verifyRelPlan(
                "SELECT * FROM TO_CHANGELOG("
                        + "input => TABLE names, "
                        + "op_mapping => MAP['INSERT', 'INSERT', 'UPDATE_AFTER', 'UPDATE_AFTER'])",
                CHANGELOG_MODE);
    }

    @Test
    void testNonKeyFilterWithDeletes() {
        util.tableEnv()
                .executeSql(
                        "CREATE TABLE upsert_source ("
                                + "  id INT,"
                                + "  name STRING,"
                                + "  PRIMARY KEY (id) NOT ENFORCED"
                                + ") WITH ("
                                + "  'connector' = 'values',"
                                + "  'changelog-mode' = 'I,UA,D'"
                                + ")");
        util.tableEnv()
                .executeSql("CREATE VIEW a_names AS SELECT * FROM upsert_source WHERE name = 'a'");
        util.verifyRelPlan(
                "SELECT * FROM TO_CHANGELOG("
                        + "input => TABLE a_names, "
                        + "op => DESCRIPTOR(op), "
                        + "op_mapping => MAP['INSERT,UPDATE_AFTER', 'C', 'DELETE', 'D'], "
                        + "produces_full_deletes => false)",
                CHANGELOG_MODE);
    }

    @Test
    void testMetadataWithKeyOnlyDeletes() {
        createOrdersWithHeaders(true);
        util.verifyRelPlan(
                "SELECT * FROM TO_CHANGELOG("
                        + "input => TABLE orders PARTITION BY id, "
                        + "op => DESCRIPTOR(op), "
                        + "op_mapping => MAP['INSERT, UPDATE_AFTER', 'u', 'DELETE', 'd'], "
                        + "produces_full_deletes => false)",
                CHANGELOG_MODE);
    }

    @Test
    void testMetadataWithFullDeletes() {
        createOrdersWithHeaders(false);
        util.verifyRelPlan(
                "SELECT * FROM TO_CHANGELOG("
                        + "input => TABLE orders PARTITION BY id, "
                        + "op => DESCRIPTOR(op), "
                        + "op_mapping => MAP['INSERT, UPDATE_AFTER', 'u', 'DELETE', 'd'], "
                        + "produces_full_deletes => false)",
                CHANGELOG_MODE);
    }

    private void createOrdersWithHeaders(final boolean keyOnlyDeletes) {
        util.tableEnv()
                .executeSql(
                        "CREATE TABLE orders ("
                                + "  id STRING,"
                                + "  name STRING,"
                                + "  headers MAP<BYTES, BYTES> METADATA,"
                                + "  PRIMARY KEY (id) NOT ENFORCED"
                                + ") WITH ("
                                + "  'connector' = 'values',"
                                + "  'changelog-mode' = 'I,UA,D',"
                                + "  'source.produces-delete-by-key' = '"
                                + keyOnlyDeletes
                                + "',"
                                + "  'readable-metadata' = '\"headers:MAP<BYTES, BYTES>\"'"
                                + ")");
    }

    @Test
    void testTimeAttributesNotForwarded() {
        util.tableEnv()
                .executeSql(
                        "CREATE TABLE timed_source ("
                                + "  id INT,"
                                + "  ts TIMESTAMP(3),"
                                + "  pt AS PROCTIME(),"
                                + "  WATERMARK FOR ts AS ts"
                                + ") WITH ('connector' = 'values')");
        util.verifyRelPlan("SELECT * FROM TO_CHANGELOG(input => TABLE timed_source)");
    }

    @Test
    void testTimeAttributesForwardedForInsertsAndUpdates() {
        util.tableEnv()
                .executeSql(
                        "CREATE TABLE timed_source ("
                                + "  id INT,"
                                + "  ts TIMESTAMP(3),"
                                + "  pt AS PROCTIME(),"
                                + "  WATERMARK FOR ts AS ts"
                                + ") WITH ('connector' = 'values')");
        util.verifyRelPlan(
                "SELECT * FROM TO_CHANGELOG("
                        + "input => TABLE timed_source, "
                        + "op_mapping => MAP['INSERT', 'INSERT', 'UPDATE_AFTER', 'UPDATE_AFTER'])");
    }

    /** The function reads directly from the join, without a projection in between. */
    @Test
    void testJoinInputWithMiniBatch() {
        util.tableEnv()
                .getConfig()
                .set(ExecutionConfigOptions.TABLE_EXEC_MINIBATCH_ENABLED, true)
                .set(
                        ExecutionConfigOptions.TABLE_EXEC_MINIBATCH_ALLOW_LATENCY,
                        Duration.ofSeconds(1))
                .set(ExecutionConfigOptions.TABLE_EXEC_MINIBATCH_SIZE, 1000L);
        for (String table : new String[] {"left_source", "right_source"}) {
            util.tableEnv()
                    .executeSql(
                            "CREATE TABLE "
                                    + table
                                    + " (id INT, name STRING) WITH ('connector' = 'values')");
        }
        util.tableEnv()
                .executeSql(
                        "CREATE VIEW joined AS SELECT * FROM left_source "
                                + "WHERE id IN (SELECT id FROM right_source)");
        util.verifyRelPlan("SELECT * FROM TO_CHANGELOG(input => TABLE joined)", CHANGELOG_MODE);
    }
}
