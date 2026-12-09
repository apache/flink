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

package org.apache.flink.table.planner.plan.batch.sql;

import org.apache.flink.table.api.TableConfig;
import org.apache.flink.table.planner.utils.BatchTableTestUtil;
import org.apache.flink.table.planner.utils.TableTestBase;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Plan tests for pushing nested field accesses below batch joins, planned with the production
 * optimizer. They check that the ROW columns do not cross the join and that the columns that the
 * query does not read are pruned, for each join kind.
 */
class NestedProjectionJoinPushDownTest extends TableTestBase {

    private final BatchTableTestUtil util = batchTestUtil(TableConfig.getDefault());

    @BeforeEach
    void setup() {
        createTable("L", "id INT, a STRING, nested ROW<name STRING, `value` INT, other INT>");
        createTable("R", "id INT, b STRING, info ROW<city STRING, zip INT, other INT>");
        createTable(
                "RNN",
                "id INT, info ROW<city STRING NOT NULL, zip INT NOT NULL, other INT> NOT NULL");
    }

    private void createTable(String name, String columns) {
        util.tableEnv()
                .executeSql(
                        String.format(
                                "CREATE TABLE %s (%s) WITH ('connector' = 'values', "
                                        + "'bounded' = 'true')",
                                name, columns));
    }

    @Test
    void testInnerJoin() {
        util.verifyExecPlan("SELECT L.nested.name, R.info.city FROM L JOIN R ON L.id = R.id");
    }

    @Test
    void testInnerJoinNonEquiNestedCondition() {
        util.verifyExecPlan(
                "SELECT L.nested.name FROM L JOIN R "
                        + "ON L.id = R.id AND L.nested.`value` > R.info.zip");
    }

    @Test
    void testLeftOuterJoinNotNullLeaf() {
        util.verifyExecPlan(
                "SELECT L.nested.name, RNN.info.city FROM L "
                        + "LEFT JOIN RNN ON L.nested.`value` > RNN.info.zip");
    }

    @Test
    void testFullOuterJoinNestedCondition() {
        util.verifyExecPlan(
                "SELECT L.nested.name, RNN.info.city FROM L "
                        + "FULL JOIN RNN ON L.nested.name = RNN.info.city");
    }

    @Test
    void testSemiJoin() {
        util.verifyExecPlan("SELECT L.nested.name FROM L WHERE L.id IN (SELECT R.id FROM R)");
    }

    @Test
    void testSemiJoinNestedCondition() {
        util.verifyExecPlan(
                "SELECT L.nested.name FROM L WHERE EXISTS "
                        + "(SELECT 1 FROM R WHERE R.id = L.id AND R.info.zip > L.nested.`value`)");
    }

    @Test
    void testAntiJoinNestedCondition() {
        util.verifyExecPlan(
                "SELECT L.nested.name FROM L WHERE NOT EXISTS "
                        + "(SELECT 1 FROM R WHERE R.id = L.id AND R.info.city = L.nested.name)");
    }
}
