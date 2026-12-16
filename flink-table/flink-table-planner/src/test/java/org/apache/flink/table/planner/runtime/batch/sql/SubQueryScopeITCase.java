/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements. See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership. The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License. You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.table.planner.runtime.batch.sql;

import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.planner.runtime.utils.JavaUserDefinedTableFunctions.StringSplit;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;

import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/** Execution coverage for nested sub-query scopes and SQL NULL semantics. */
@ExtendWith(MiniClusterExtension.class)
@Execution(ExecutionMode.SAME_THREAD)
class SubQueryScopeITCase {

    @ParameterizedTest
    @MethodSource("queries")
    void testSubQueryScope(String sql, List<Row> expected) throws Exception {
        final TableEnvironment env = TableEnvironment.create(EnvironmentSettings.inBatchMode());
        env.getConfig()
                .getConfiguration()
                .setString("table.exec.resource.default-parallelism", "1");
        env.executeSql(
                "CREATE TEMPORARY VIEW l AS SELECT * FROM (VALUES"
                        + " (1, CAST(10 AS BIGINT), 'a'), (2, 20, 'b'), (3, 30, 'c'),"
                        + " (CAST(NULL AS INT), 40, 'd'), (4, CAST(NULL AS BIGINT), 'e')) v(a,b,c)");
        env.executeSql(
                "CREATE TEMPORARY VIEW r AS SELECT * FROM (VALUES"
                        + " (1, CAST(3 AS BIGINT), 'a'), (2, 4, 'b'),"
                        + " (CAST(NULL AS INT), 3, 'n'), (1, CAST(NULL AS BIGINT), 'e')) v(d,e,f)");
        env.executeSql(
                "CREATE TEMPORARY VIEW t AS SELECT * FROM (VALUES"
                        + " (1, CAST(10 AS BIGINT), 'a'), (3, 30, 'c'),"
                        + " (CAST(NULL AS INT), 50, 'n'), (10, 100, 'd'), (20, 200, 'b')) v(i,j,k)");
        env.executeSql("CREATE TEMPORARY VIEW t1 AS SELECT i FROM t");
        env.executeSql(
                "CREATE TEMPORARY VIEW t2 AS SELECT * FROM (VALUES"
                        + " (1, CAST(3 AS BIGINT), 'x'), (2, 4, 'y'),"
                        + " (3, CAST(NULL AS BIGINT), 'z')) v(l,m,n)");
        env.executeSql("CREATE TEMPORARY VIEW x AS SELECT a,b FROM l");
        env.executeSql("CREATE TEMPORARY VIEW y AS SELECT d AS c,e AS d FROM r");
        env.executeSql("CREATE TEMPORARY VIEW z AS SELECT i AS e,j AS f FROM t");
        env.createTemporarySystemFunction("STRING_SPLIT", new StringSplit());

        final List<Row> actual = new ArrayList<>();
        try (CloseableIterator<Row> rows = env.sqlQuery(sql).execute().collect()) {
            rows.forEachRemaining(actual::add);
        }
        assertThat(actual).containsExactlyInAnyOrderElementsOf(expected);
    }

    static Stream<Arguments> queries() {
        final String inOperand =
                "SELECT b FROM l WHERE (CASE WHEN a IN"
                        + " (SELECT i FROM t1 WHERE l.a = t1.i) THEN 1 ELSE 2 END)";
        final String notInOperand =
                "SELECT b FROM l WHERE (CASE WHEN a NOT IN"
                        + " (SELECT i FROM t1 WHERE l.a = t1.i) THEN 1 ELSE 2 END)";
        final String notInNotExists =
                "SELECT c FROM l WHERE ((CASE WHEN NOT EXISTS"
                        + " (SELECT * FROM t WHERE l.a = t.i) THEN 1 ELSE 2 END),"
                        + " (CASE WHEN b NOT IN (SELECT m FROM t2) THEN 3 ELSE 4 END))";
        final String inNotInExists =
                "SELECT c FROM l WHERE ((CASE WHEN b IN"
                        + " (SELECT j FROM t WHERE l.a = t.i) THEN 1 ELSE 2 END),"
                        + " (CASE WHEN NOT EXISTS (SELECT m FROM t2) THEN 3"
                        + " WHEN EXISTS (SELECT i FROM t) THEN 4 ELSE 5 END))";
        final String nonNullRight = "(SELECT d,e FROM r WHERE d IS NOT NULL AND e IS NOT NULL)";
        return Stream.of(
                query(
                        "SELECT a FROM l WHERE a IN (SELECT d FROM r"
                                + " WHERE l.b IN (SELECT j FROM t) AND l.c = r.f)",
                        1),
                query(
                        "SELECT (SELECT MIN(l.b) FROM r WHERE r.d = 1) FROM l"
                                + " WHERE a IS NOT NULL",
                        10L,
                        20L,
                        30L,
                        null),
                query(
                        "SELECT (SELECT MIN(l.b) FROM r WHERE r.d = 9) FROM l"
                                + " WHERE a IS NOT NULL",
                        null,
                        null,
                        null,
                        null),
                query(
                        "SELECT a FROM l WHERE NOT EXISTS (SELECT * FROM"
                                + " (SELECT * FROM r WHERE r.d = l.a AND r.e > 0) s"
                                + " LEFT JOIN t ON s.f = t.k AND l.b = t.j)",
                        3,
                        null,
                        4),
                query("SELECT a FROM (SELECT MAX(a) OVER () AS a FROM l)", 4, 4, 4, 4, 4),
                query(
                        "SELECT (SELECT MAX(r.e) FROM r LEFT JOIN l ttt ON r.d = l.a)"
                                + " FROM l WHERE a = 1",
                        4L),
                query(
                        "SELECT a FROM l WHERE a IN"
                                + " (SELECT d FROM r WHERE l.b IN (SELECT j FROM t))",
                        1),
                query(inOperand + " IN (SELECT d FROM r)", 10L, 20L, 30L, 40L, null),
                query(notInOperand + " NOT IN (SELECT d FROM r)"),
                query(notInOperand + " NOT IN (SELECT d FROM r WHERE d = 1)", 10L, 30L),
                query(
                        "SELECT c FROM l WHERE ((CASE WHEN EXISTS"
                                + " (SELECT * FROM t WHERE l.a = t.i) THEN 1 ELSE 2 END),"
                                + " (CASE WHEN b IN (SELECT m FROM t2) THEN 3 ELSE 4 END))"
                                + " IN (SELECT d,e FROM r)",
                        "b",
                        "d",
                        "e"),
                query(notInNotExists + " NOT IN (SELECT d,e FROM r)"),
                query(notInNotExists + " NOT IN " + nonNullRight, "b", "d", "e"),
                query(inNotInExists + " NOT IN (SELECT d,e FROM r)"),
                query(inNotInExists + " NOT IN " + nonNullRight, "a", "c"),
                query(
                        "SELECT a FROM x WHERE a IN"
                                + " (SELECT c FROM y WHERE x.b IN (SELECT e FROM z))",
                        1,
                        2),
                query(
                        "SELECT a FROM l WHERE b IN (SELECT e FROM r WHERE l.a = r.d AND d > 10"
                                + " UNION SELECT i FROM t WHERE i < 100)",
                        1,
                        2),
                query(
                        "SELECT a FROM l WHERE b IN (SELECT e FROM r WHERE l.a = r.d AND d > 10"
                                + " UNION SELECT i FROM t WHERE l.c = t.k AND i < 100)",
                        2),
                query(
                        "SELECT a FROM l WHERE EXISTS (SELECT e FROM r WHERE l.a = r.d AND d > 10"
                                + " UNION SELECT i FROM t WHERE i < 100)",
                        1,
                        2,
                        3,
                        null,
                        4),
                query(
                        "SELECT a FROM l WHERE EXISTS (SELECT e FROM r WHERE l.a = r.d AND d > 10"
                                + " UNION SELECT i FROM t WHERE l.c = t.k AND i < 100)",
                        1,
                        2,
                        3,
                        null),
                query(
                        "SELECT a FROM l WHERE EXISTS (SELECT * FROM"
                                + " (SELECT * FROM r WHERE r.d = l.a AND r.e > 0) s"
                                + " LEFT JOIN t ON s.f = t.k AND l.b = t.j)",
                        1,
                        2),
                query(
                        "SELECT CONCAT(w, s) FROM l, LATERAL TABLE(STRING_SPLIT(l.c, '|')) AS u(w)"
                                + " CROSS JOIN (VALUES ('A'), ('B')) AS v(s) WHERE a = 1",
                        "aA",
                        "aB"));
    }

    private static Arguments query(String sql, Object... values) {
        return Arguments.of(sql, Arrays.stream(values).map(Row::of).collect(Collectors.toList()));
    }
}
