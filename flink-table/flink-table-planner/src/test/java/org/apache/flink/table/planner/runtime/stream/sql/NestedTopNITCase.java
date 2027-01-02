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

package org.apache.flink.table.planner.runtime.stream.sql;

import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.config.ExecutionConfigOptions;
import org.apache.flink.table.planner.factories.TestValuesTableFactory;
import org.apache.flink.table.planner.runtime.utils.StreamingTestBase;
import org.apache.flink.types.Row;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static org.apache.flink.table.api.Expressions.$;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests that rows which fall out of a Top-N leave the results of the operators above it. */
class NestedTopNITCase extends StreamingTestBase {

    @BeforeEach
    @Override
    public void before() throws Exception {
        super.before();
        env().setParallelism(1);
        // Page p is clicked p times
        final String clicks =
                TestValuesTableFactory.registerData(
                        List.of(
                                Row.of(1), Row.of(2), Row.of(2), Row.of(3), Row.of(3), Row.of(3),
                                Row.of(4), Row.of(4), Row.of(4), Row.of(4)));
        tEnv().executeSql(
                        String.format(
                                "CREATE TABLE clicks (page INT) WITH ("
                                        + "'connector' = 'values', 'data-id' = '%s', "
                                        + "'bounded' = 'true')",
                                clicks));
        tEnv().executeSql(
                        "CREATE TEMPORARY VIEW counts AS "
                                + "SELECT page, COUNT(*) AS cnt FROM clicks GROUP BY page");
        createTopN("top_pages", "counts", "cnt DESC", 2);
    }

    @Test
    void testLimit() throws Exception {
        assertResult(
                "a INT, b BIGINT",
                "SELECT page, cnt FROM top_pages ORDER BY cnt DESC LIMIT 3",
                Row.of(4, 4L),
                Row.of(3, 3L));
    }

    @Test
    void testLimitOrderedByGroupKey() throws Exception {
        tEnv().executeSql(
                        "CREATE TEMPORARY VIEW reversed AS "
                                + "SELECT 5 - page AS page, COUNT(*) AS cnt FROM clicks "
                                + "GROUP BY 5 - page");
        createTopN("lowest_pages", "reversed", "page", 2);
        assertResult(
                "a INT, b BIGINT",
                "SELECT page, cnt FROM lowest_pages ORDER BY page LIMIT 4",
                Row.of(1, 4L),
                Row.of(2, 3L));
    }

    @Test
    void testCount() throws Exception {
        assertResult(
                "a BIGINT",
                "SELECT COUNT(*) FROM (SELECT * FROM top_pages ORDER BY cnt DESC LIMIT 5)",
                Row.of(2L));
    }

    @Test
    void testJoin() throws Exception {
        assertResult(
                "a INT, b BIGINT",
                "SELECT t.page, c.cnt FROM (SELECT * FROM top_pages ORDER BY cnt DESC LIMIT 5) t "
                        + "JOIN counts c ON t.page = c.page",
                Row.of(4, 4L),
                Row.of(3, 3L));
    }

    @Test
    void testInnerTopOne() throws Exception {
        createTopN("top_page", "counts", "cnt DESC", 1);
        assertResult(
                "a INT, b BIGINT",
                "SELECT page, cnt FROM top_page ORDER BY cnt DESC LIMIT 3",
                Row.of(4, 4L));
    }

    @Test
    void testMinOnSharedPlan() throws Exception {
        // Two sinks share the plan of the table. The shared part has to report its deletes as well
        tEnv().getConfig()
                .set(ExecutionConfigOptions.TABLE_EXEC_MINIBATCH_ENABLED, true)
                .set(
                        ExecutionConfigOptions.TABLE_EXEC_MINIBATCH_ALLOW_LATENCY,
                        Duration.ofSeconds(1))
                .set(ExecutionConfigOptions.TABLE_EXEC_MINIBATCH_SIZE, 1L);
        tEnv().executeSql(
                        "CREATE TABLE shared_sink (page INT, cnt BIGINT) WITH ("
                                + "'connector' = 'values', 'sink-insert-only' = 'false')");
        tEnv().executeSql(
                        "CREATE TABLE min_sink (m INT) WITH ("
                                + "'connector' = 'values', 'sink-insert-only' = 'false')");
        Table shared = tEnv().sqlQuery("SELECT page, cnt FROM top_pages");
        tEnv().createStatementSet()
                .add(shared.insertInto("shared_sink"))
                .add(shared.select($("page").min()).insertInto("min_sink"))
                .execute()
                .await();
        assertThat(TestValuesTableFactory.getResults("min_sink")).containsExactly(Row.of(3));
    }

    private void createTopN(String name, String input, String order, int n) {
        tEnv().executeSql(
                        String.format(
                                "CREATE TEMPORARY VIEW %s AS SELECT page, cnt FROM ("
                                        + "SELECT *, ROW_NUMBER() OVER (ORDER BY %s) AS rn FROM %s) "
                                        + "WHERE rn <= %d",
                                name, order, input, n));
    }

    private void assertResult(String columns, String query, Row... expected) throws Exception {
        tEnv().executeSql(
                        String.format(
                                "CREATE TABLE result_sink (%s) WITH ("
                                        + "'connector' = 'values', 'sink-insert-only' = 'false')",
                                columns));
        tEnv().executeSql("INSERT INTO result_sink " + query).await();
        assertThat(TestValuesTableFactory.getResults("result_sink"))
                .containsExactlyInAnyOrder(expected);
    }
}
