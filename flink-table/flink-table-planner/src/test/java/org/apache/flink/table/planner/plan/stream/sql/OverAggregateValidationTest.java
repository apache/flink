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

package org.apache.flink.table.planner.plan.stream.sql;

import org.apache.flink.table.api.CompiledPlan;
import org.apache.flink.table.api.Over;
import org.apache.flink.table.api.PlanReference;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.TableException;
import org.apache.flink.table.api.internal.CompiledPlanUtils;
import org.apache.flink.table.planner.runtime.utils.JavaUserDefinedAggFunctions.PandasAggregateFunction;
import org.apache.flink.table.planner.utils.JavaStreamTableTestUtil;
import org.apache.flink.table.planner.utils.TableTestBase;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.apache.flink.table.api.Expressions.$;
import static org.apache.flink.table.api.Expressions.rowInterval;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Plan-time validation tests for streaming OVER aggregates. An OVER window that the streaming
 * runtime cannot execute is rejected by {@code StreamPhysicalOverAggregateRule} and {@code
 * StreamPhysicalPythonOverAggregateRule} during optimization, so it surfaces at {@code COMPILE
 * PLAN} / planning time. {@code StreamExecOverAggregate} and {@code StreamExecPythonOverAggregate}
 * keep the same check as a backstop for compiled plans loaded via {@code loadPlan}, which bypasses
 * optimization. Valid OVER windows are covered by {@code OverAggregateTest}.
 */
class OverAggregateValidationTest extends TableTestBase {

    private static final String SINGLE_KEY = "must be ordered by exactly one column";
    private static final String DESCENDING = "must be ordered in ascending order";
    private static final String FRAME =
            "must start at UNBOUNDED PRECEDING or at an offset PRECEDING, and end at CURRENT ROW";
    private static final String BOUNDED_NON_TIME =
            "with an offset PRECEDING must be ordered by a time attribute";
    private static final String TOP_N = "use a Top-N query";
    private static final String APPROX_COUNT_DISTINCT =
            "APPROX_COUNT_DISTINCT is not supported in streaming OVER windows. Use"
                    + " COUNT(DISTINCT ...) instead.";
    private static final String PYTHON_NON_TIME =
            "with Python UDAFs must be ordered by a time attribute";
    private static final String PYTHON_UNBOUNDED =
            "with Python UDAFs does not support UNBOUNDED PRECEDING";
    private static final String PYTHON_FRAME_END = "with Python UDAFs must end at CURRENT ROW";

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final JavaStreamTableTestUtil util = javaStreamTestUtil();

    @BeforeEach
    void setup() {
        util.addTable(
                "CREATE TABLE MyTable (\n"
                        + "  a INT,\n"
                        + "  b STRING,\n"
                        + "  c BIGINT,\n"
                        + "  proctime AS PROCTIME(),\n"
                        + "  rowtime TIMESTAMP(3),\n"
                        + "  WATERMARK FOR rowtime AS rowtime\n"
                        + ") WITH ('connector' = 'values')");
        util.addTable(
                "CREATE TABLE LtzTable (\n"
                        + "  a INT,\n"
                        + "  c BIGINT,\n"
                        + "  ltz TIMESTAMP_LTZ(3),\n"
                        + "  WATERMARK FOR ltz AS ltz\n"
                        + ") WITH ('connector' = 'values')");
        util.addTable(
                "CREATE TABLE MySink (a INT, x BIGINT) WITH ("
                        + "'connector' = 'values', 'sink-insert-only' = 'false')");
        util.getTableEnv().createTemporarySystemFunction("pyFunc", new PandasAggregateFunction());
    }

    static Stream<Arguments> unsupportedOverWindows() {
        return Stream.of(
                // Order keys
                Arguments.of("SUM(c) OVER (PARTITION BY a ORDER BY rowtime, c)", SINGLE_KEY),
                Arguments.of("SUM(c) OVER (PARTITION BY a ORDER BY c, rowtime)", SINGLE_KEY),
                Arguments.of(
                        "SUM(c) OVER (PARTITION BY a ORDER BY c + 1, rowtime)",
                        "it is ordered by an expression, 'rowtime'"),
                Arguments.of("SUM(c) OVER (PARTITION BY a)", "it has no ORDER BY clause"),
                Arguments.of("SUM(c) OVER (PARTITION BY a ORDER BY rowtime DESC)", DESCENDING),
                Arguments.of("SUM(c) OVER (PARTITION BY a ORDER BY proctime DESC)", DESCENDING),
                Arguments.of("SUM(c) OVER (PARTITION BY a ORDER BY c DESC)", DESCENDING),
                // The window rewrite projects an ORDER BY expression as $n, which the message must
                // not show.
                Arguments.of(
                        "SUM(c) OVER (PARTITION BY a ORDER BY c + 1 DESC)",
                        "but the sort key expression is ordered descending"),
                // Frames
                Arguments.of(
                        "SUM(c) OVER (PARTITION BY a ORDER BY rowtime "
                                + "ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING)",
                        FRAME),
                Arguments.of(
                        "SUM(c) OVER (PARTITION BY a ORDER BY rowtime "
                                + "RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)",
                        FRAME),
                Arguments.of(
                        "SUM(c) OVER (PARTITION BY a ORDER BY rowtime "
                                + "ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING)",
                        FRAME),
                Arguments.of(
                        "SUM(c) OVER (PARTITION BY a ORDER BY rowtime "
                                + "ROWS BETWEEN CURRENT ROW AND CURRENT ROW)",
                        FRAME),
                Arguments.of(
                        "SUM(c) OVER (PARTITION BY a ORDER BY c "
                                + "ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)",
                        BOUNDED_NON_TIME + ", but 'c' is BIGINT"),
                Arguments.of(
                        "SUM(c) OVER (PARTITION BY a ORDER BY c "
                                + "RANGE BETWEEN 2 PRECEDING AND CURRENT ROW)",
                        BOUNDED_NON_TIME),
                // Functions without a streaming implementation
                Arguments.of(
                        "LEAD(c) OVER (PARTITION BY a ORDER BY rowtime)",
                        "LEAD is not supported in streaming OVER windows"),
                Arguments.of(
                        "NTILE(2) OVER (PARTITION BY a ORDER BY rowtime)",
                        "NTILE is not supported in streaming OVER windows"),
                Arguments.of(
                        "CAST(CUME_DIST() OVER (PARTITION BY a ORDER BY rowtime) AS BIGINT)",
                        "CUME_DIST is not supported in streaming OVER windows"),
                Arguments.of(
                        "CAST(PERCENT_RANK() OVER (PARTITION BY a ORDER BY rowtime) AS BIGINT)",
                        "PERCENT_RANK is not supported in streaming OVER windows"),
                Arguments.of(
                        "SUM(c) OVER (PARTITION BY a ORDER BY rowtime) "
                                + "+ APPROX_COUNT_DISTINCT(c) OVER (PARTITION BY a ORDER BY rowtime)",
                        APPROX_COUNT_DISTINCT),
                // Batch mode returns wrong results for it, so the message must not suggest that
                Arguments.of(
                        "APPROX_COUNT_DISTINCT(c) OVER (PARTITION BY a ORDER BY rowtime DESC)",
                        APPROX_COUNT_DISTINCT),
                // ROW_NUMBER without a filter on its result is not a Top-N query
                Arguments.of("ROW_NUMBER() OVER (PARTITION BY a ORDER BY rowtime DESC)", TOP_N),
                Arguments.of("ROW_NUMBER() OVER (PARTITION BY a ORDER BY c, rowtime)", TOP_N),
                // Python UDAFs
                Arguments.of("pyFunc(a, a) OVER (PARTITION BY a ORDER BY c)", PYTHON_NON_TIME),
                Arguments.of(
                        "pyFunc(a, a) OVER (PARTITION BY a ORDER BY rowtime DESC "
                                + "ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)",
                        DESCENDING),
                Arguments.of(
                        "pyFunc(a, a) OVER (PARTITION BY a ORDER BY rowtime "
                                + "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)",
                        PYTHON_UNBOUNDED),
                Arguments.of(
                        "pyFunc(a, a) OVER (PARTITION BY a ORDER BY rowtime "
                                + "ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING)",
                        PYTHON_FRAME_END));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("unsupportedOverWindows")
    void testUnsupportedOverWindowRejectedAtCompilePlan(String select, String expectedMessage) {
        assertThatThrownBy(() -> util.getTableEnv().compilePlanSql(insert(select)))
                .isInstanceOf(TableException.class)
                .rootCause()
                .isInstanceOf(TableException.class)
                .hasMessageContaining(expectedMessage);
    }

    @ParameterizedTest(name = "{0}")
    @ValueSource(
            strings = {
                // Python UDAFs, unlike Java aggregates, accept a frame that starts at CURRENT ROW
                "pyFunc(a, a) OVER (PARTITION BY a ORDER BY rowtime "
                        + "ROWS BETWEEN CURRENT ROW AND CURRENT ROW)",
                "pyFunc(a, a) OVER (PARTITION BY a ORDER BY proctime "
                        + "RANGE BETWEEN INTERVAL '1' SECOND PRECEDING AND CURRENT ROW)",
                "SUM(c) OVER (PARTITION BY a ORDER BY c)",
                "SUM(c) OVER (PARTITION BY a ORDER BY b ROWS UNBOUNDED PRECEDING)",
                "ROW_NUMBER() OVER (PARTITION BY a ORDER BY c)",
                "LAG(c) OVER (PARTITION BY a ORDER BY rowtime)"
            })
    void testSupportedOverWindowCompiles(String select) {
        assertThatCode(() -> util.getTableEnv().compilePlanSql(insert(select)))
                .doesNotThrowAnyException();
    }

    @Test
    void testTopNHintOnlyForSingleRowNumber() {
        // FlinkLogicalRankRule only turns a window with ROW_NUMBER as its single call into a
        // Top-N query, so the hint would not help here.
        assertThatThrownBy(
                        () ->
                                util.getTableEnv()
                                        .compilePlanSql(
                                                "INSERT INTO MySink SELECT a, rn + s FROM ("
                                                        + "SELECT a, ROW_NUMBER() OVER (PARTITION BY a "
                                                        + "ORDER BY rowtime DESC) AS rn, "
                                                        + "SUM(c) OVER (PARTITION BY a "
                                                        + "ORDER BY rowtime DESC ROWS BETWEEN "
                                                        + "UNBOUNDED PRECEDING AND CURRENT ROW) "
                                                        + "AS s FROM MyTable) WHERE rn <= 3"))
                .rootCause()
                .hasMessageContaining(DESCENDING)
                .hasMessageNotContaining("Top-N");
    }

    @Test
    void testTableApiOverWindowRejected() {
        Table table =
                util.getTableEnv()
                        .from("MyTable")
                        .window(
                                Over.partitionBy($("a"))
                                        .orderBy($("rowtime").desc())
                                        .preceding(rowInterval(2L))
                                        .as("w"))
                        .select($("a"), $("c").sum().over($("w")));
        assertThatThrownBy(() -> table.insertInto("MySink").compilePlan())
                .isInstanceOf(TableException.class)
                .rootCause()
                .hasMessageContaining(DESCENDING);
    }

    @Test
    void testLoadedPlanAcceptsTimestampLtzRowtime() {
        // The backstop must still see a TIMESTAMP_LTZ rowtime as a time attribute after the plan
        // round trip.
        TableEnvironment tEnv = util.getTableEnv();
        String json =
                tEnv.compilePlanSql(
                                "INSERT INTO MySink SELECT a, SUM(c) OVER (PARTITION BY a "
                                        + "ORDER BY ltz ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) "
                                        + "FROM LtzTable")
                        .asJsonString();
        CompiledPlan loaded = tEnv.loadPlan(PlanReference.fromJsonString(json));
        assertThatCode(() -> CompiledPlanUtils.toTransformations(tEnv, loaded))
                .doesNotThrowAnyException();
    }

    @Test
    void testLoadedPlanRejectsDescendingOrder() {
        String json =
                editGroup(
                        compile("SUM(c) OVER (PARTITION BY a ORDER BY c)"),
                        group -> orderKey(group).put("isAscending", false));
        assertTranslationRejected(json, DESCENDING);
    }

    @Test
    void testLoadedPlanRejectsUnsupportedFrame() {
        String json =
                editGroup(
                        compile("SUM(c) OVER (PARTITION BY a ORDER BY rowtime)"),
                        group ->
                                ((ObjectNode) group.get("upperBound"))
                                        .put("kind", "UNBOUNDED_FOLLOWING"));
        assertTranslationRejected(json, FRAME);
    }

    @Test
    void testLoadedPlanRejectsSeveralWindows() {
        String json =
                editOverSpec(
                        compile("SUM(c) OVER (PARTITION BY a ORDER BY rowtime)"),
                        overSpec -> {
                            ArrayNode groups = (ArrayNode) overSpec.get("groups");
                            groups.add(groups.get(0).deepCopy());
                        });
        assertTranslationRejected(json, "must use the same window");
    }

    @Test
    void testLoadedPlanRejectsApproxCountDistinct() {
        // Plans compiled before the check existed carry the function with distinct and approximate
        // both false.
        String json =
                editGroup(
                        compile("COUNT(c) OVER (PARTITION BY a ORDER BY rowtime)"),
                        group ->
                                ((ObjectNode) group.get("aggCalls").get(0))
                                        .put("internalName", "$APPROX_COUNT_DISTINCT$1"));
        assertTranslationRejected(json, APPROX_COUNT_DISTINCT);
    }

    @Test
    void testLoadedPythonPlanRejectsDescendingOrder() {
        String json =
                editGroup(
                        compile(
                                "pyFunc(a, a) OVER (PARTITION BY a ORDER BY rowtime "
                                        + "ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)"),
                        group -> orderKey(group).put("isAscending", false));
        assertTranslationRejected(json, DESCENDING);
    }

    private static String insert(String select) {
        return "INSERT INTO MySink SELECT a, " + select + " FROM MyTable";
    }

    private String compile(String select) {
        return util.getTableEnv().compilePlanSql(insert(select)).asJsonString();
    }

    private static ObjectNode orderKey(ObjectNode group) {
        return (ObjectNode) group.get("orderBy").get("fields").get(0);
    }

    private static String editGroup(String json, Consumer<ObjectNode> edit) {
        return editOverSpec(
                json, overSpec -> edit.accept((ObjectNode) overSpec.get("groups").get(0)));
    }

    /** Applies the edit to the overSpec of the single OVER node in a compiled plan. */
    private static String editOverSpec(String json, Consumer<ObjectNode> edit) {
        try {
            ObjectNode plan = (ObjectNode) MAPPER.readTree(json);
            List<ObjectNode> overSpecs = new ArrayList<>();
            plan.get("nodes")
                    .forEach(
                            node -> {
                                if (node.has("overSpec")) {
                                    overSpecs.add((ObjectNode) node.get("overSpec"));
                                }
                            });
            assertThat(overSpecs).hasSize(1);
            edit.accept(overSpecs.get(0));
            return MAPPER.writeValueAsString(plan);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }

    /**
     * Loads the plan and translates it, which reaches the backstop in the exec node without passing
     * through the physical rule.
     */
    private void assertTranslationRejected(String json, String expectedMessage) {
        TableEnvironment tEnv = util.getTableEnv();
        CompiledPlan loaded = tEnv.loadPlan(PlanReference.fromJsonString(json));
        assertThatThrownBy(() -> CompiledPlanUtils.toTransformations(tEnv, loaded))
                .isInstanceOf(TableException.class)
                .hasMessageContaining(expectedMessage);
    }
}
