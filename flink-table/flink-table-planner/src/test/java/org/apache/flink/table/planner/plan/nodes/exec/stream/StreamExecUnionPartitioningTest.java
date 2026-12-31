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

package org.apache.flink.table.planner.plan.nodes.exec.stream;

import org.apache.flink.table.api.ExplainDetail;
import org.apache.flink.table.api.PlanReference;
import org.apache.flink.table.api.TableConfig;
import org.apache.flink.table.api.config.ExecutionConfigOptions;
import org.apache.flink.table.planner.utils.TableTestBase;
import org.apache.flink.table.planner.utils.TableTestUtil;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;

/** Verifies streaming UNION input partitioning and compiled-plan routing. */
class StreamExecUnionPartitioningTest extends TableTestBase {

    private static final String GROUPED_COUNT_SQL =
            "SELECT shop, COUNT(*) AS n FROM orders GROUP BY shop";
    private static final String GLOBAL_COUNT_SQL = "SELECT 100 AS shop, COUNT(*) AS n FROM orders";
    private static final String AGGREGATE_UNION_SQL =
            GROUPED_COUNT_SQL + " UNION ALL " + GLOBAL_COUNT_SQL;

    @Test
    void routesSingletonToParallelCorrelate() throws Exception {
        assertUpdatingUnionPlan(false, 4, "FORWARD", "GLOBAL");
    }

    @Test
    void keepsFirstInputAtParallelismOne() throws Exception {
        assertUpdatingUnionPlan(true, 1, "FORWARD", "REBALANCE");
    }

    private void assertUpdatingUnionPlan(
            boolean globalFirst, int expectedParallelism, String... expectedStrategies)
            throws Exception {
        final TableTestUtil util = createOrdersUtil();
        final String union =
                globalFirst
                        ? GLOBAL_COUNT_SQL + " UNION ALL " + GROUPED_COUNT_SQL
                        : AGGREGATE_UNION_SQL;
        assertCorrelatePlan(
                util,
                "SELECT DISTINCT shop, x FROM ("
                        + union
                        + ") CROSS JOIN UNNEST(ARRAY[n, -n]) AS u(x)",
                expectedParallelism,
                expectedStrategies);
    }

    @Test
    void keepsEqualParallelismInputs() throws Exception {
        final TableTestUtil util = createOrdersUtil();

        assertCorrelatePlan(
                util,
                "SELECT shop, x FROM ("
                        + GROUPED_COUNT_SQL
                        + " UNION ALL "
                        + "SELECT shop, SUM(id) AS n FROM orders GROUP BY shop) "
                        + "CROSS JOIN UNNEST(ARRAY[n]) AS u(x)",
                4,
                "FORWARD",
                "FORWARD");
    }

    @Test
    void rebalancesInsertOnlySingleton() throws Exception {
        final TableTestUtil util = createOrdersUtil();

        assertCorrelatePlan(
                util,
                "SELECT shop, x FROM ("
                        + "SELECT shop, CAST(id AS BIGINT) AS n FROM orders "
                        + "UNION ALL SELECT 100 AS shop, CAST(1 AS BIGINT) AS n) "
                        + "CROSS JOIN UNNEST(ARRAY[n]) AS u(x)",
                4,
                "FORWARD",
                "REBALANCE");
    }

    @Test
    void routesUpdatingInputFromTwoToFour() throws Exception {
        final TableTestUtil util = createOrdersUtil();
        util.tableEnv()
                .executeSql(
                        "CREATE TABLE updates_two (shop INT, n BIGINT) WITH ("
                                + "'connector' = 'values', 'changelog-mode' = 'I,UB,UA,D', "
                                + "'scan.parallelism' = '2')");

        assertCorrelatePlan(
                util,
                "SELECT shop, x FROM ("
                        + GROUPED_COUNT_SQL
                        + " UNION ALL SELECT shop, n FROM updates_two) "
                        + "CROSS JOIN UNNEST(ARRAY[n]) AS u(x)",
                4,
                "FORWARD",
                "GLOBAL");
    }

    @Test
    void routesSingletonToPrimaryKeySink() throws Exception {
        final TableTestUtil util = createOrdersWithPkSink();

        assertNodePlan(
                util,
                "INSERT INTO sink_pk SELECT shop, n FROM (" + AGGREGATE_UNION_SQL + ")",
                node -> node.path("predecessors").size() == 2,
                4,
                "FORWARD",
                "GLOBAL");
    }

    @Test
    void hashesToSinkAtDifferentParallelism() throws Exception {
        final TableTestUtil util = createOrdersUtil();
        util.tableEnv()
                .executeSql(
                        "CREATE TABLE sink_pk_two (shop INT, n BIGINT, "
                                + "PRIMARY KEY (shop) NOT ENFORCED) WITH ("
                                + "'connector' = 'values', 'sink-insert-only' = 'false', "
                                + "'sink.parallelism' = '2')");

        final String explain =
                util.tableEnv()
                        .explainSql(
                                "INSERT INTO sink_pk_two SELECT shop, n FROM ("
                                        + AGGREGATE_UNION_SQL
                                        + ")",
                                ExplainDetail.JSON_EXECUTION_PLAN);
        assertNodePlan(
                explain,
                node -> node.path("type").asText().startsWith("SinkMaterializer"),
                2,
                "HASH");
    }

    @Test
    void restoresInputModesFromCompiledPlan() throws Exception {
        final TableTestUtil util = createOrdersWithPkSink();
        final String sql = "INSERT INTO sink_pk SELECT shop, n FROM (" + AGGREGATE_UNION_SQL + ")";
        final String compiledJson = util.tableEnv().compilePlanSql(sql).asJsonString();
        assertThat(compiledJson).contains("stream-exec-union_2");
        assertThat(compiledJson).contains("\"inputChangelogModes\"");

        assertNodePlan(
                util.tableEnv()
                        .loadPlan(PlanReference.fromJsonString(compiledJson))
                        .explain(ExplainDetail.JSON_EXECUTION_PLAN),
                node -> node.path("predecessors").size() == 2,
                4,
                "FORWARD",
                "GLOBAL");
    }

    private TableTestUtil createOrdersUtil() {
        final TableConfig config = TableConfig.getDefault();
        config.set(ExecutionConfigOptions.TABLE_EXEC_RESOURCE_DEFAULT_PARALLELISM, 4);
        final TableTestUtil util = streamTestUtil(config);
        util.tableEnv()
                .executeSql(
                        "CREATE TABLE orders (id INT, shop AS MOD(id, 3)) WITH ("
                                + "'connector' = 'datagen', 'number-of-rows' = '10', "
                                + "'fields.id.kind' = 'sequence', "
                                + "'fields.id.start' = '1', 'fields.id.end' = '10')");
        return util;
    }

    private TableTestUtil createOrdersWithPkSink() {
        final TableTestUtil util = createOrdersUtil();
        util.tableEnv()
                .executeSql(
                        "CREATE TABLE sink_pk (shop INT, n BIGINT, PRIMARY KEY (shop) NOT ENFORCED) "
                                + "WITH ('connector' = 'print')");
        return util;
    }

    private static void assertCorrelatePlan(
            TableTestUtil util, String sql, int expectedParallelism, String... expectedStrategies)
            throws Exception {
        assertNodePlan(
                util,
                sql,
                node -> node.path("contents").asText().contains("Correlate("),
                expectedParallelism,
                expectedStrategies);
    }

    private static void assertNodePlan(
            TableTestUtil util,
            String sql,
            Predicate<JsonNode> nodeSelector,
            int expectedParallelism,
            String... expectedStrategies)
            throws Exception {
        assertNodePlan(
                util.tableEnv().explainSql(sql, ExplainDetail.JSON_EXECUTION_PLAN),
                nodeSelector,
                expectedParallelism,
                expectedStrategies);
    }

    private static void assertNodePlan(
            String explain,
            Predicate<JsonNode> nodeSelector,
            int expectedParallelism,
            String... expectedStrategies)
            throws Exception {
        final JsonNode nodes = executionNodes(explain);
        JsonNode result = null;
        for (JsonNode node : nodes) {
            if (nodeSelector.test(node)) {
                result = node;
                break;
            }
        }
        assertThat(result).isNotNull();
        assertThat(result.path("parallelism").asInt()).isEqualTo(expectedParallelism);

        assertThat(predecessorStrategies(result)).containsExactlyInAnyOrder(expectedStrategies);
    }

    private static List<String> predecessorStrategies(JsonNode node) {
        final List<String> strategies = new ArrayList<>();
        for (JsonNode predecessor : node.path("predecessors")) {
            strategies.add(predecessor.path("ship_strategy").asText());
        }
        return strategies;
    }

    private static JsonNode executionNodes(String explain) throws Exception {
        final String json =
                explain.substring(
                                explain.indexOf("== Physical Execution Plan ==")
                                        + "== Physical Execution Plan ==".length())
                        .trim();
        return new ObjectMapper().readTree(json).path("nodes");
    }
}
