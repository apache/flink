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

import org.junit.jupiter.api.Test;

/**
 * Plan tests for pushing nested field accesses through operators, planned with the production
 * optimizer. A Calc merges the project and the filter in the final plan, so the test shows the
 * pushed fields at the source below the filter.
 */
class NestedProjectionPushDownTest extends TableTestBase {

    private static final String NESTED = "s ROW<a ROW<b STRING, c INT>, d INT>";

    private final BatchTableTestUtil util = batchTestUtil(TableConfig.getDefault());

    @Test
    void testFilter() {
        util.tableEnv()
                .executeSql(
                        "CREATE TABLE T (id INT, "
                                + NESTED
                                + ", z STRING) WITH ('connector' = 'values', "
                                + "'bounded' = 'true', 'nested-projection-supported' = 'true')");
        util.verifyExecPlan("SELECT id, s.a.b FROM T WHERE s.d > 0 AND z <> 'x'");
    }
}
