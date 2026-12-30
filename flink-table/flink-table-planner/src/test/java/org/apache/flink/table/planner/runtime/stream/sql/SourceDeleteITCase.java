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
import static org.apache.flink.table.planner.factories.TestValuesTableFactory.changelogRow;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests that rows deleted by a changelog source leave the results of MIN / MAX and Top-N. */
class SourceDeleteITCase extends StreamingTestBase {

    @BeforeEach
    @Override
    public void before() throws Exception {
        super.before();
        env().setParallelism(1);
        // Only id 2 is left at the end
        final String deletes =
                TestValuesTableFactory.registerData(
                        List.of(
                                changelogRow("+I", 1, "a"),
                                changelogRow("+I", 2, "b"),
                                changelogRow("+I", 3, "c"),
                                changelogRow("-D", 1, "a"),
                                changelogRow("-D", 3, "c")));
        createTable("upsert_source", deletes, "I,UA,D");
        // The source has no deletes, but id 3 doesn't match "name <> 'closed'" anymore
        final String updates =
                TestValuesTableFactory.registerData(
                        List.of(
                                changelogRow("+I", 2, "open"),
                                changelogRow("+I", 3, "open"),
                                changelogRow("+U", 3, "closed")));
        createTable("upsert_source_without_deletes", updates, "I,UA");
    }

    @Test
    void testMinAndMaxOfKey() throws Exception {
        assertResult("a INT, b INT", "SELECT MIN(id), MAX(id) FROM upsert_source", Row.of(2, 2));
    }

    @Test
    void testLimitOrderedByKey() throws Exception {
        assertResult(
                "a INT, b STRING",
                "SELECT id, name FROM upsert_source ORDER BY id LIMIT 2",
                Row.of(2, "b"));
    }

    @Test
    void testTopNOrderedByKey() throws Exception {
        assertResult(
                "a INT, b STRING",
                "SELECT id, name FROM (SELECT id, name, ROW_NUMBER() OVER (ORDER BY id DESC) AS rn "
                        + "FROM upsert_source) WHERE rn <= 2",
                Row.of(2, "b"));
    }

    @Test
    void testMaxOfKeyWithFilterOnUpdatedColumn() throws Exception {
        assertResult(
                "a INT",
                "SELECT MAX(id) FROM upsert_source_without_deletes WHERE name <> 'closed'",
                Row.of(2));
    }

    @Test
    void testMaxOnSharedPlan() throws Exception {
        // Two sinks share the plan of the table. The shared part has to report its deletes as well
        tEnv().getConfig()
                .set(ExecutionConfigOptions.TABLE_EXEC_MINIBATCH_ENABLED, true)
                .set(
                        ExecutionConfigOptions.TABLE_EXEC_MINIBATCH_ALLOW_LATENCY,
                        Duration.ofSeconds(1))
                .set(ExecutionConfigOptions.TABLE_EXEC_MINIBATCH_SIZE, 1L);
        tEnv().executeSql(
                        "CREATE TABLE shared_sink (id INT, name STRING) WITH ("
                                + "'connector' = 'values', 'sink-insert-only' = 'false')");
        tEnv().executeSql(
                        "CREATE TABLE max_sink (m STRING) WITH ("
                                + "'connector' = 'values', 'sink-insert-only' = 'false')");
        Table shared = tEnv().sqlQuery("SELECT id, UPPER(name) AS name FROM upsert_source");
        tEnv().createStatementSet()
                .add(shared.insertInto("shared_sink"))
                .add(shared.select($("name").max()).insertInto("max_sink"))
                .execute()
                .await();
        assertThat(TestValuesTableFactory.getResults("max_sink")).containsExactly(Row.of("B"));
    }

    private void createTable(String name, String dataId, String changelogMode) {
        tEnv().executeSql(
                        String.format(
                                "CREATE TABLE %s ("
                                        + "id INT, name STRING, PRIMARY KEY (id) NOT ENFORCED) "
                                        + "WITH ('connector' = 'values', 'data-id' = '%s', "
                                        + "'changelog-mode' = '%s')",
                                name, dataId, changelogMode));
    }

    private void assertResult(String columns, String query, Row expected) throws Exception {
        tEnv().executeSql(
                        String.format(
                                "CREATE TABLE result_sink (%s) WITH ("
                                        + "'connector' = 'values', 'sink-insert-only' = 'false')",
                                columns));
        tEnv().executeSql("INSERT INTO result_sink " + query).await();
        assertThat(TestValuesTableFactory.getResults("result_sink")).containsExactly(expected);
    }
}
