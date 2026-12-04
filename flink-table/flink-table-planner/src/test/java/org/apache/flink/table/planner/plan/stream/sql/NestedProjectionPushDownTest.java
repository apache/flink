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

import org.apache.flink.table.api.TableConfig;
import org.apache.flink.table.planner.utils.StreamTableTestUtil;
import org.apache.flink.table.planner.utils.TableTestBase;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Plan tests for pushing nested field accesses through operators, planned with the production
 * optimizer. A Calc merges the project and the filter in the final plan, so the tests show the
 * pushed fields at the operator below the filter: a source that supports nested projection, a
 * watermark assigner, or a join.
 */
class NestedProjectionPushDownTest extends TableTestBase {

    private static final String NESTED = "s ROW<a ROW<b STRING, c INT>, d INT>";

    private final StreamTableTestUtil util = streamTestUtil(TableConfig.getDefault());

    @BeforeEach
    void setup() {
        // the watermark reads a nested field
        createTable(
                "W",
                "id INT, "
                        + NESTED
                        + ", m ROW<t STRING, u INT>, ts AS TO_TIMESTAMP(m.t), "
                        + "WATERMARK FOR ts AS ts - INTERVAL '1' SECOND",
                true);
        // NOT NULL fields in a NOT NULL struct
        createTable(
                "RNotNull",
                "id INT, info ROW<city STRING NOT NULL, zip INT NOT NULL, st STRING NOT NULL> NOT NULL",
                true);
        createTable("N", "id INT, ns ROW<v INT NOT NULL, w STRING, u INT>", true);
    }

    private void createTablesTAndR(boolean nestedProjectionPushDown) {
        createTable("T", "id INT, " + NESTED + ", z STRING", nestedProjectionPushDown);
        createTable("R", "id INT, info ROW<city STRING, zip INT>", nestedProjectionPushDown);
    }

    private void createTable(String name, String columns, boolean nestedProjectionPushDown) {
        util.tableEnv()
                .executeSql(
                        String.format(
                                "CREATE TABLE %s (%s) WITH ('connector' = 'values', "
                                        + "'bounded' = 'false', "
                                        + "'nested-projection-supported' = '%s')",
                                name, columns, nestedProjectionPushDown));
    }

    @ParameterizedTest(name = "pushDown={0}")
    @ValueSource(booleans = {true, false})
    void testFilter(boolean nestedProjectionPushDown) {
        createTablesTAndR(nestedProjectionPushDown);
        util.verifyExecPlan("SELECT id, s.a.b FROM T WHERE s.d > 0 AND z <> 'x'");
    }

    @Test
    void testFilterWithWatermarkAssigner() {
        util.verifyExecPlan("SELECT id, s.a.b FROM W WHERE s.d > 0");
    }

    @ParameterizedTest(name = "pushDown={0}")
    @ValueSource(booleans = {true, false})
    void testFilterBelowJoin(boolean nestedProjectionPushDown) {
        // either way, the structs are not carried into the join
        createTablesTAndR(nestedProjectionPushDown);
        util.verifyExecPlan(
                "SELECT T.s.a.b, R.info.city FROM T JOIN R ON T.id = R.id WHERE T.s.d > 0");
    }

    @Test
    void testFilterOnNotNullFieldOfNullableStruct() {
        // the field is nullable through its nullable struct, so IS NULL must not be folded to false
        util.verifyExecPlan("SELECT id, ns.w FROM N WHERE ns.v IS NULL");
    }

    @Test
    void testFilterOnNotNullFieldAboveOuterJoin() {
        // The outer join makes the NOT NULL fields of the right side nullable, so IS NULL must not
        // be folded to false.
        createTablesTAndR(true);
        util.verifyExecPlan(
                "SELECT T.id, RNotNull.info.city FROM T LEFT JOIN RNotNull ON T.id = RNotNull.id "
                        + "WHERE RNotNull.info.zip IS NULL");
    }
}
