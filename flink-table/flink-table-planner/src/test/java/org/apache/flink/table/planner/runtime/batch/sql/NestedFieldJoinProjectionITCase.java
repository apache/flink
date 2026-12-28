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
 * Checks the results of batch joins whose nested field accesses are pushed below the join with
 * {@code ProjectNestedFieldJoinTransposeRule}, in the cases where a wrong rewrite changes the
 * result: NULL structs, NOT NULL leaves of nullable structs, outer joins, and SEMI and ANTI joins.
 * The plans are covered by plan tests.
 */
class NestedFieldJoinProjectionITCase extends BatchTestBase {

    @BeforeEach
    @Override
    public void before() throws Exception {
        super.before();
        // Both tables have NOT NULL leaves in a nullable struct, and L has a NULL struct.
        createTable(
                "L",
                "id int, nested row<name string, `value` int not null>",
                Row.of(1, Row.of("alice", 10)),
                Row.of(2, Row.of("bob", 20)),
                Row.of(3, null),
                Row.of(5, Row.of("eve", 50)));
        createTable(
                "R",
                "id int, info row<city string not null, zip int not null>",
                Row.of(1, Row.of("paris", 75000)),
                Row.of(2, Row.of("rome", 100)),
                Row.of(3, Row.of("oslo", 5)),
                Row.of(4, Row.of("tokyo", 10)));
    }

    @Test
    void testFullOuterJoin() {
        // The NOT NULL leaves of the null-producing side are widened to nullable by the join.
        assertThat(
                        collect(
                                "SELECT L.nested.`value` AS v, R.info.city AS city "
                                        + "FROM L FULL JOIN R ON L.id = R.id"))
                .containsExactlyInAnyOrder(
                        "+I[10, paris]",
                        "+I[20, rome]",
                        "+I[null, oslo]",
                        "+I[null, tokyo]",
                        "+I[50, null]");
    }

    @Test
    void testNotNullLeafOfNullableStructInCondition() {
        // A NULL struct makes its NOT NULL leaf NULL, so `IS NULL` has to match for row 3.
        assertThat(
                        collect(
                                "SELECT L.id, R.info.city AS city FROM L LEFT JOIN R "
                                        + "ON L.id = R.id AND L.nested.`value` IS NULL"))
                .containsExactlyInAnyOrder(
                        "+I[1, null]", "+I[2, null]", "+I[3, oslo]", "+I[5, null]");
    }

    @Test
    void testSemiJoinWithNestedCondition() {
        assertThat(
                        collect(
                                "SELECT L.id, L.nested.name AS name FROM L WHERE EXISTS "
                                        + "(SELECT 1 FROM R WHERE R.id = L.id "
                                        + "AND R.info.zip > L.nested.`value`)"))
                .containsExactlyInAnyOrder("+I[1, alice]", "+I[2, bob]");
    }

    @Test
    void testAntiJoinWithNestedCondition() {
        // The NULL struct of row 3 never satisfies the condition, so the row is kept.
        assertThat(
                        collect(
                                "SELECT L.id, L.nested.name AS name FROM L WHERE NOT EXISTS "
                                        + "(SELECT 1 FROM R WHERE R.id = L.id "
                                        + "AND R.info.zip > L.nested.`value`)"))
                .containsExactlyInAnyOrder("+I[3, null]", "+I[5, eve]");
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
