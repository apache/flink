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

import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.graph.StreamGraphGenerator;
import org.apache.flink.streaming.api.lineage.LineageGraph;
import org.apache.flink.streaming.api.operators.async.AsyncWaitOperatorFactory;
import org.apache.flink.streaming.api.transformations.OneInputTransformation;
import org.apache.flink.table.api.TableConfig;
import org.apache.flink.table.planner.utils.TableTestBase;
import org.apache.flink.table.planner.utils.TableTestUtil;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/** Planner-only reproduction of lookup-side table lineage; never submits a job. */
class LookupJoinLineageReproducerTest extends TableTestBase {

    private static final String PREFIX = "default_catalog.default_database.";
    private TableTestUtil util;

    @BeforeEach
    void setup() {
        util = streamTestUtil(TableConfig.getDefault());
        util.getTableEnv()
                .executeSql(
                        "CREATE TABLE FactTable (id INT, pt AS PROCTIME()) "
                                + "WITH ('connector' = 'values', 'bounded' = 'false')");
        util.getTableEnv()
                .executeSql(
                        "CREATE TABLE ResultTable (id INT, label STRING) "
                                + "WITH ('connector' = 'values', 'sink-insert-only' = 'true')");
    }

    @Test
    void syncLeftLookupIncludesDimension() {
        assertLookupGraph("LEFT", false);
    }

    @Test
    void syncInnerLookupIncludesDimension() {
        assertLookupGraph("INNER", false);
    }

    @Test
    void asyncLeftLookupIncludesDimension() {
        assertLookupGraph("LEFT", true);
    }

    @Test
    void scanWithoutLookupHasNoDimension() {
        createDimension(false);
        final LineageGraph graph =
                graph(
                        util.generateTransformations(
                                "INSERT INTO ResultTable SELECT id, CAST(NULL AS STRING) "
                                        + "FROM FactTable"));
        assertThat(sourceNames(graph)).containsExactly(PREFIX + "FactTable");
        assertThat(sinkNames(graph)).containsExactly(PREFIX + "ResultTable");
        assertThat(edges(graph)).containsExactly(PREFIX + "FactTable -> " + PREFIX + "ResultTable");
    }

    private void createDimension(boolean async) {
        util.getTableEnv()
                .executeSql(
                        "CREATE TABLE LookupDimension (id INT, label STRING) "
                                + "WITH ('connector' = 'values', 'bounded' = 'true', "
                                + "'disable-lookup' = 'false', 'async' = '"
                                + async
                                + "')");
    }

    private void assertLookupGraph(String joinType, boolean async) {
        createDimension(async);
        final List<Transformation<?>> transformations =
                util.generateTransformations(
                        "INSERT INTO ResultTable SELECT f.id, d.label FROM FactTable AS f "
                                + joinType
                                + " JOIN LookupDimension FOR SYSTEM_TIME AS OF f.pt AS d "
                                + "ON f.id = d.id");
        final List<Transformation<?>> lookups =
                transformations.stream()
                        .flatMap(root -> root.getTransitivePredecessors().stream())
                        .distinct()
                        .filter(t -> t.getName().contains("LookupJoin"))
                        .filter(OneInputTransformation.class::isInstance)
                        .collect(Collectors.toList());
        assertThat(lookups).as("The fixture must plan a real lookup operator").hasSize(1);
        assertThat(
                        ((OneInputTransformation<?, ?>) lookups.get(0)).getOperatorFactory()
                                instanceof AsyncWaitOperatorFactory)
                .as("The requested synchronous/asynchronous branch must be exercised")
                .isEqualTo(async);

        final LineageGraph graph = graph(transformations);
        assertThat(sourceNames(graph))
                .containsExactlyInAnyOrder(PREFIX + "FactTable", PREFIX + "LookupDimension");
        assertThat(sinkNames(graph)).containsExactly(PREFIX + "ResultTable");
        assertThat(edges(graph))
                .containsExactlyInAnyOrder(
                        PREFIX + "FactTable -> " + PREFIX + "ResultTable",
                        PREFIX + "LookupDimension -> " + PREFIX + "ResultTable");
    }

    private static LineageGraph graph(List<Transformation<?>> transformations) {
        final LineageGraph graph =
                new StreamGraphGenerator(
                                transformations, new ExecutionConfig(), new CheckpointConfig())
                        .generate()
                        .getLineageGraph();
        System.out.println("lookup-repro sources=" + sourceNames(graph));
        System.out.println("lookup-repro sinks=" + sinkNames(graph));
        System.out.println("lookup-repro edges=" + edges(graph));
        return graph;
    }

    private static List<String> sourceNames(LineageGraph graph) {
        return graph.sources().stream()
                .flatMap(vertex -> vertex.datasets().stream())
                .map(dataset -> dataset.name())
                .collect(Collectors.toList());
    }

    private static List<String> sinkNames(LineageGraph graph) {
        return graph.sinks().stream()
                .flatMap(vertex -> vertex.datasets().stream())
                .map(dataset -> dataset.name())
                .collect(Collectors.toList());
    }

    private static List<String> edges(LineageGraph graph) {
        return graph.relations().stream()
                .flatMap(
                        edge ->
                                edge.source().datasets().stream()
                                        .flatMap(
                                                source ->
                                                        edge.sink().datasets().stream()
                                                                .map(
                                                                        sink ->
                                                                                source.name()
                                                                                        + " -> "
                                                                                        + sink
                                                                                                .name())))
                .collect(Collectors.toList());
    }
}
