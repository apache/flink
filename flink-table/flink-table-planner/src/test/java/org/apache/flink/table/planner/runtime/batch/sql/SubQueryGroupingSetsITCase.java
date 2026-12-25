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
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.flink.table.planner.runtime.batch.sql;

import org.apache.flink.table.planner.factories.TestValuesTableFactory;
import org.apache.flink.table.planner.runtime.utils.BatchTestBase;
import org.apache.flink.types.Row;
import org.apache.flink.util.CollectionUtil;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Executes EXISTS subqueries over grouping-set aggregates with equality correlation (FLINK-42078).
 * The subtotal row must keep its NULL group key while the correlation still matches, and a
 * correlated predicate on the aggregate result must compare the aggregate output, not a shifted
 * column. Plan tests for the decorrelation live in {@code SubQuerySemiJoinTest}; these queries also
 * run through the full optimizer and execution.
 */
class SubQueryGroupingSetsITCase extends BatchTestBase {

    @BeforeEach
    @Override
    public void before() throws Exception {
        super.before();
        createTable(
                "x", "a int, b bigint", Row.of(1, 2L), Row.of(2, 1L), Row.of(2, 2L), Row.of(3, 5L));
        createTable(
                "y",
                "c int, d bigint",
                Row.of(1, 1L),
                Row.of(1, 1L),
                Row.of(2, 2L),
                Row.of(10, 1L),
                Row.of(20, 1L),
                Row.of(10, 2L));
    }

    @Test
    void testExistsOverRollupWithCorrelatedGroupKey() {
        // The correlated column is the ROLLUP key itself. Only a=1 has two matching rows,
        // so only its subtotal row (c NULL) has cnt > 1.
        assertThat(
                        collect(
                                "SELECT * FROM x WHERE EXISTS ("
                                        + "SELECT 1 FROM (SELECT c, COUNT(*) AS cnt FROM y "
                                        + "WHERE y.c = x.a GROUP BY ROLLUP (c)) t "
                                        + "WHERE t.c IS NULL AND t.cnt > 1)"))
                .containsExactlyInAnyOrder("+I[1, 2]");
    }

    @Test
    void testExistsOverRollupWithCorrelatedPredicateOnAggregateResult() {
        // cnt is 2 for a=1 and 1 for a=2 (detail and subtotal rows alike), 0 for a=3.
        // The (2, 2) row must not match through the copied group key.
        assertThat(
                        collect(
                                "SELECT * FROM x WHERE EXISTS ("
                                        + "SELECT 1 FROM (SELECT c, COUNT(*) AS cnt FROM y "
                                        + "WHERE y.c = x.a GROUP BY ROLLUP (c)) t "
                                        + "WHERE t.cnt = x.b)"))
                .containsExactlyInAnyOrder("+I[1, 2]", "+I[2, 1]");
    }

    @Test
    void testExistsOverRollupWithCorrelatedNonGroupKey() {
        // Equality correlation on d, which is not a group key. a=1 matches four rows
        // (subtotal cnt 4), a=2 matches two rows (subtotal cnt 2), a=3 matches none.
        assertThat(
                        collect(
                                "SELECT * FROM x WHERE EXISTS ("
                                        + "SELECT 1 FROM (SELECT c, COUNT(*) AS cnt FROM y "
                                        + "WHERE y.d = x.a GROUP BY ROLLUP (c)) t "
                                        + "WHERE t.c IS NULL AND t.cnt > 2)"))
                .containsExactlyInAnyOrder("+I[1, 2]");
    }

    @Test
    void testExistsOverGroupingSetsWithConstantKey() {
        // The constant key k is NULL in the (c) grouping set. Only a=1 has cnt > 1 there.
        assertThat(
                        collect(
                                "SELECT * FROM x WHERE EXISTS ("
                                        + "SELECT 1 FROM (SELECT c, k, COUNT(*) AS cnt FROM "
                                        + "(SELECT c, 'k' AS k FROM y) s WHERE s.c = x.a "
                                        + "GROUP BY GROUPING SETS ((c, k), (c))) t "
                                        + "WHERE t.k IS NULL AND t.cnt > 1)"))
                .containsExactlyInAnyOrder("+I[1, 2]");
    }

    private void createTable(String name, String columns, Row... rows) {
        final String dataId = TestValuesTableFactory.registerData(List.of(rows));
        tEnv().executeSql(
                        String.format(
                                "CREATE TABLE %s (%s) WITH ("
                                        + "'connector' = 'values', 'data-id' = '%s', 'bounded' = 'true')",
                                name, columns, dataId));
    }

    private List<String> collect(String query) {
        return CollectionUtil.iteratorToList(tEnv().executeSql(query).collect()).stream()
                .map(Row::toString)
                .collect(Collectors.toList());
    }
}
