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
import org.apache.flink.table.planner.utils.TableFunc1;
import org.apache.flink.table.planner.utils.TableTestBase;
import org.apache.flink.table.planner.utils.TableTestUtil;

import org.apache.calcite.plan.RelOptTable;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.logical.LogicalTableScan;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link SubQueryAwareRelShuttle}. */
class SubQueryAwareRelShuttleTest extends TableTestBase {

    private StreamTableTestUtil util;

    @BeforeEach
    void setup() {
        util = streamTestUtil(TableConfig.getDefault());
        createTables(util.tableEnv());
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("queries")
    void testVisitsTablesInSubQueries(String sql) {
        final RelNode rel = TableTestUtil.toRelNode(util.tableEnv().sqlQuery(sql));

        final RelNode rewritten = replaceScans(rel, "t2", "target");

        assertThat(RelOptUtil.toString(rewritten))
                .doesNotContain(scanOf("t2"))
                .contains(scanOf("target"));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("queries")
    void testReturnsSameInstanceWithoutChanges(String sql) {
        final RelNode rel = TableTestUtil.toRelNode(util.tableEnv().sqlQuery(sql));

        assertThat(rel.accept(new SubQueryAwareRelShuttle())).isSameAs(rel);
    }

    /** Queries that read {@code t2} only inside a sub-query. */
    static List<String> queries() {
        return List.of(
                "SELECT * FROM src WHERE a IN (SELECT a FROM t2)",
                "SELECT a, (SELECT MAX(a) FROM t2) FROM src",
                "SELECT * FROM src s1 JOIN src s2 ON s1.a = s2.a AND s1.a IN (SELECT a FROM t2)",
                "SELECT * FROM src, LATERAL TABLE(func((SELECT MAX(b) FROM t2))) AS T(s)",
                "SELECT * FROM src, LATERAL (SELECT * FROM t3 WHERE t3.a = src.a"
                        + " AND t3.b IN (SELECT b FROM t2))",
                "SELECT * FROM src WHERE a IN (SELECT a FROM t3 WHERE b IN (SELECT b FROM t2))",
                "SELECT * FROM (SELECT * FROM ev WHERE a IN (SELECT a FROM t2)) MATCH_RECOGNIZE ("
                        + " ORDER BY pt MEASURES A.a AS aa ONE ROW PER MATCH"
                        + " PATTERN (A) DEFINE A AS A.a > 0)");
    }

    static void createTables(TableEnvironment tEnv) {
        for (String table : List.of("src", "t2", "t3", "target")) {
            tEnv.executeSql(
                    "CREATE TABLE " + table + " (a INT, b STRING) WITH ('connector' = 'values')");
        }
        tEnv.executeSql(
                "CREATE TABLE ev (a INT, b STRING, pt AS PROCTIME()) WITH ('connector' = 'values')");
        tEnv.createTemporarySystemFunction("func", new TableFunc1());
    }

    static String scanOf(String table) {
        return "default_database, " + table + "]]";
    }

    /** Replaces every scan of table {@code from} with a scan of table {@code to}. */
    static RelNode replaceScans(RelNode rel, String from, String to) {
        return rel.accept(
                new SubQueryAwareRelShuttle() {
                    @Override
                    public RelNode visit(TableScan scan) {
                        final List<String> name = scan.getTable().getQualifiedName();
                        if (!name.get(name.size() - 1).equals(from)) {
                            return scan;
                        }
                        final RelOptTable target =
                                scan.getTable()
                                        .getRelOptSchema()
                                        .getTableForMember(
                                                List.of("default_catalog", "default_database", to));
                        return LogicalTableScan.create(scan.getCluster(), target, scan.getHints());
                    }
                });
    }
}
