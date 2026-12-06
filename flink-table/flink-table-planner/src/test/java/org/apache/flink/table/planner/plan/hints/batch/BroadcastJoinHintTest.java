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

import org.apache.flink.table.api.config.OptimizerConfigOptions;
import org.apache.flink.table.planner.hint.JoinStrategy;

import org.junit.jupiter.api.Test;

/** Test for Broadcast join hint. */
class BroadcastJoinHintTest extends JoinHintTestBase {

    @Override
    protected String getTestSingleJoinHint() {
        return JoinStrategy.BROADCAST.getJoinHintName();
    }

    @Override
    protected String getDisabledOperatorName() {
        return "HashJoin";
    }

    @Test
    void testJoinHintWithJoinReorder() {
        util.tableEnv()
                .getConfig()
                .set(OptimizerConfigOptions.TABLE_OPTIMIZER_JOIN_REORDER_ENABLED, true);
        // T1 and T3 have no join condition, so reordering below the hinted join must remove it.
        String sql =
                "select /*+ BROADCAST(T4) */* from T1, T3, T2, T4"
                        + " where T1.a1 = T2.a2 and T2.b2 = T3.b3 and T3.a3 = T4.a4";
        verifyRelPlanByCustom(sql);
    }
}
