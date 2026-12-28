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

package org.apache.flink.table.planner.plan.utils;

import org.apache.flink.table.api.TableConfig;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.planner.utils.StreamTableTestUtil;
import org.apache.flink.table.planner.utils.TableTestBase;
import org.apache.flink.table.planner.utils.TableTestUtil;

import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.rel.RelNode;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import static org.apache.commons.lang3.StringUtils.countMatches;
import static org.apache.flink.table.planner.plan.utils.SubQueryAwareRelShuttleTest.createTables;
import static org.apache.flink.table.planner.plan.utils.SubQueryAwareRelShuttleTest.replaceScans;
import static org.apache.flink.table.planner.plan.utils.SubQueryAwareRelShuttleTest.scanOf;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link ExpandTableScanShuttle}. */
class ExpandTableScanShuttleTest extends TableTestBase {

    private StreamTableTestUtil util;

    @BeforeEach
    void setup() {
        util = streamTestUtil(TableConfig.getDefault());
        final TableEnvironment tEnv = util.tableEnv();
        createTables(tEnv);
        tEnv.createTemporaryView("v", tEnv.sqlQuery("SELECT a, b FROM src WHERE a > 0"));
    }

    /**
     * SQL-to-rel conversion inlines views, so the unexpanded view scan is placed into the sub-query
     * of the converted tree. This relies on {@code v} and {@code t2} having the same row type.
     */
    @ParameterizedTest(name = "{0}")
    @MethodSource("org.apache.flink.table.planner.plan.utils.SubQueryAwareRelShuttleTest#queries")
    void testExpandsViewsInSubQueries(String sql) {
        final RelNode rel =
                replaceScans(TableTestUtil.toRelNode(util.tableEnv().sqlQuery(sql)), "t2", "v");
        final String plan = RelOptUtil.toString(rel);
        assertThat(plan).contains(scanOf("v"));

        final String expanded = RelOptUtil.toString(rel.accept(new ExpandTableScanShuttle()));

        assertThat(expanded).doesNotContain(scanOf("v"));
        assertThat(countMatches(expanded, scanOf("src")))
                .isEqualTo(countMatches(plan, scanOf("src")) + 1);
    }
}
