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

package org.apache.flink.table.planner.plan.batch.sql;

import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.co.CoMapFunction;
import org.apache.flink.streaming.api.lineage.DefaultLineageDataset;
import org.apache.flink.streaming.api.lineage.LineageDataset;
import org.apache.flink.streaming.api.lineage.LineageGraph;
import org.apache.flink.streaming.api.lineage.LineageGraphUtils;
import org.apache.flink.streaming.api.lineage.SourceLineageVertex;
import org.apache.flink.streaming.api.operators.SimpleOperatorFactory;
import org.apache.flink.streaming.api.operators.StreamMap;
import org.apache.flink.streaming.api.operators.StreamOperatorFactory;
import org.apache.flink.streaming.api.operators.co.CoStreamMap;
import org.apache.flink.streaming.api.transformations.MultipleInputTransformation;
import org.apache.flink.streaming.api.transformations.OneInputTransformation;
import org.apache.flink.streaming.api.transformations.PartitionTransformation;
import org.apache.flink.streaming.api.transformations.TwoInputTransformation;
import org.apache.flink.streaming.runtime.partitioner.BroadcastPartitioner;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.StatementSet;
import org.apache.flink.table.api.TableConfig;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.config.ExecutionConfigOptions;
import org.apache.flink.table.api.config.OptimizerConfigOptions;
import org.apache.flink.table.api.internal.StatementSetImpl;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.operations.ModifyOperation;
import org.apache.flink.table.planner.delegation.BatchPlanner;
import org.apache.flink.table.planner.delegation.PlannerBase;
import org.apache.flink.table.planner.factories.TestValuesTableFactory;
import org.apache.flink.table.planner.plan.nodes.exec.ExecEdge;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNode;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeBase;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeConfig;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeContext;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeGraph;
import org.apache.flink.table.planner.plan.nodes.exec.InputProperty;
import org.apache.flink.table.planner.plan.nodes.exec.batch.BatchExecHashJoin;
import org.apache.flink.table.planner.plan.nodes.exec.batch.BatchExecLookupJoin;
import org.apache.flink.table.planner.plan.nodes.exec.batch.BatchExecMultipleInput;
import org.apache.flink.table.planner.plan.nodes.exec.batch.BatchExecNode;
import org.apache.flink.table.planner.utils.JavaScalaConversionUtil;
import org.apache.flink.table.planner.utils.TableTestBase;
import org.apache.flink.table.planner.utils.TableTestUtil;
import org.apache.flink.table.runtime.operators.fusion.OperatorFusionCodegenFactory;
import org.apache.flink.table.runtime.operators.multipleinput.BatchMultipleInputStreamOperatorFactory;
import org.apache.flink.table.runtime.operators.multipleinput.TableOperatorWrapper;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;

import org.apache.calcite.rel.RelNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Exercises real batch fusion, and deliberately compiles against the original lookup-lineage API.
 *
 * <p>For the four-sample physical comparison, run the original PR with {@code
 * -Dlookup.fusion.snapshot.output=/path/original}, then the fix with {@code
 * -Dlookup.fusion.snapshot.baseline=/path/original} and a different output directory. Snapshots are
 * written before the lineage assertion, including for the expected failing original fused plan.
 * Only equal fusion/codegen settings are compared. No transformation ID is part of the oracle.
 */
class BatchLookupJoinFusionLineageTest extends TableTestBase {
    private static final String PREFIX = "default_catalog.default_database.";
    private static final RowType FIXTURE_ROW = RowType.of(new IntType());
    private static final InternalTypeInfo<RowData> FIXTURE_TYPE = InternalTypeInfo.of(FIXTURE_ROW);

    @ParameterizedTest
    @CsvSource({"true,false", "false,false", "true,true", "false,true"})
    void lookupOnBroadcastProbeRetainsDimension(boolean fusion, boolean codegen) throws Exception {
        TableTestUtil util = fixture(fusion, codegen);
        Plan plan = plan(util, Collections.singletonList(insert("ResultTable", "Dim", "Small")));
        List<BatchExecMultipleInput> groups = plan.lookupGroups();
        List<OneInputTransformation<?, ?>> originalLookups = plan.originalLookups();
        assertThat(originalLookups).hasSize(1);
        OneInputTransformation<?, ?> originalLookup = originalLookups.get(0);
        assertThat(originalLookup.getAdditionalLineageSources()).hasSize(1);
        assertThat(originalLookup.getUid()).isNull();
        assertBroadcastProbe(plan, originalLookup);
        SourceLineageVertex dim = originalLookup.getAdditionalLineageSources().get(0);
        assertThat(dim.datasets().get(0).name()).isEqualTo(PREFIX + "Dim");

        List<Transformation<?>> roots = plan.translate();
        List<Transformation<?>> predecessors = predecessors(roots);
        if (fusion) {
            assertThat(groups)
                    .as("LookupJoin must be a member of an actual fusion group")
                    .hasSize(1);
            Transformation<?> fused = groups.get(0).translateToPlan(util.getPlanner());
            assertThat(fused).isInstanceOf(MultipleInputTransformation.class);
            assertThat(fused.getUid()).isNull();
            assertThat(((MultipleInputTransformation<?>) fused).getOperatorFactory())
                    .as("lookup does not support operator codegen; enabled codegen must fall back")
                    .isInstanceOf(BatchMultipleInputStreamOperatorFactory.class);
            assertThat(predecessors).anySatisfy(t -> assertThat(t).isSameAs(fused));
            assertThat(predecessors).noneMatch(t -> t == originalLookup);
            assertThat(predecessors).noneMatch(BatchLookupJoinFusionLineageTest::isLookup);
        } else {
            assertThat(groups).isEmpty();
            assertThat(predecessors).noneMatch(MultipleInputTransformation.class::isInstance);
            assertThat(predecessors).anySatisfy(t -> assertThat(t).isSameAs(originalLookup));
        }

        // O_on must reach this point and export its physical oracle before failing on missing Dim.
        comparePhysicalSnapshot(plan, roots, "lookup-" + fusion + "-" + codegen);
        LineageGraph graph = graph(roots);
        assertThat(edges(graph))
                .containsExactlyInAnyOrder(
                        edge("Fact", "ResultTable"),
                        edge("Dim", "ResultTable"),
                        edge("Small", "ResultTable"));
        assertThat(graph.sources()).hasSize(3);
        assertThat(graph.sinks()).hasSize(1);
        assertThat(graph.relations().stream().filter(e -> e.source() == dim).count()).isEqualTo(1);
        assertGraphIdentities(graph);
    }

    @Test
    void twoSinksSharingFactDoNotShareDimensionMetadata() {
        TableTestUtil util = fixture(true, false);
        createDimension(util.getTableEnv(), "DimB");
        createSmall(util.getTableEnv(), "SmallB");
        createSink(util.getTableEnv(), "OtherSink");
        Plan plan =
                plan(
                        util,
                        Arrays.asList(
                                insert("ResultTable", "Dim", "Small"),
                                insert("OtherSink", "DimB", "SmallB")));
        assertThat(plan.lookupGroups()).hasSize(2);
        List<Transformation<?>> roots = plan.translate();
        assertThat(predecessors(roots)).noneMatch(BatchLookupJoinFusionLineageTest::isLookup);
        LineageGraph graph = graph(roots);
        assertThat(edges(graph))
                .containsExactlyInAnyOrder(
                        edge("Fact", "ResultTable"),
                        edge("Dim", "ResultTable"),
                        edge("Small", "ResultTable"),
                        edge("Fact", "OtherSink"),
                        edge("DimB", "OtherSink"),
                        edge("SmallB", "OtherSink"));
        assertGraphIdentities(graph);
    }

    @Test
    void supportedGroupActuallyUsesCodegenAndPropagatesMemberMetadata() {
        TableTestUtil util = fixture(true, true);
        Plan plan =
                plan(
                        util,
                        Collections.singletonList(
                                "INSERT INTO ResultTable SELECT /*+ BROADCAST(s) */ "
                                        + "f.id + 1, CAST(s.id AS STRING) "
                                        + "FROM Fact f JOIN Small s ON f.id=s.id"));
        List<BatchExecMultipleInput> groups = plan.groups();
        assertThat(groups).hasSize(1);
        BatchExecMultipleInput group = groups.get(0);
        assertThat(group.getMemberExecNodes()).allMatch(ExecNode::supportFusionCodegen);
        List<OneInputTransformation<?, ?>> members =
                predecessors(
                                Collections.singletonList(
                                        group.getRootNode().translateToPlan(util.getPlanner())))
                        .stream()
                        .filter(OneInputTransformation.class::isInstance)
                        .map(t -> (OneInputTransformation<?, ?>) t)
                        .collect(Collectors.toList());
        assertThat(members)
                .as("a supported Calc is required for the metadata injection")
                .isNotEmpty();
        SourceLineageVertex injected = vertex("Injected");
        members.get(0).setAdditionalLineageSources(Collections.singletonList(injected));
        List<Transformation<?>> roots = plan.translate();
        MultipleInputTransformation<?> fused =
                (MultipleInputTransformation<?>) group.translateToPlan(util.getPlanner());
        assertThat(fused.getOperatorFactory()).isInstanceOf(OperatorFusionCodegenFactory.class);
        LineageGraph graph = graph(roots);
        assertThat(edges(graph))
                .containsExactlyInAnyOrder(
                        edge("Fact", "ResultTable"),
                        edge("Small", "ResultTable"),
                        edge("Injected", "ResultTable"));
        assertThat(graph.relations().stream().filter(e -> e.source() == injected).count())
                .isEqualTo(1);
    }

    @Test
    void sharedMemberDagKeepsDistinctSameNameVerticesAndStopsAtBoundary() {
        TableTestUtil util = fixture(true, false);
        Transformation<RowData> leaf = new FixtureLeaf();
        CountingOneInputTransformation boundary =
                new CountingOneInputTransformation(leaf, "external");
        SourceLineageVertex external = vertex("External");
        boundary.setAdditionalLineageSources(Collections.singletonList(external));
        SourceLineageVertex first = vertex("SameName");
        SourceLineageVertex second = vertex("SameName");
        CountingOneInputTransformation shared =
                new CountingOneInputTransformation(boundary, "shared");
        shared.setAdditionalLineageSources(Arrays.asList(first, second));
        OneInputTransformation<RowData, RowData> left = oneInput(shared, "left");
        left.setAdditionalLineageSources(Collections.singletonList(first));
        OneInputTransformation<RowData, RowData> right = oneInput(shared, "right");
        right.setAdditionalLineageSources(Collections.singletonList(first));
        Transformation<RowData> output =
                new TwoInputTransformation<>(left, right, "merge", coMapFactory(), FIXTURE_TYPE, 1);
        Transformation<RowData> fused = fuseFixture(util.getPlanner(), boundary, output);
        assertThat(shared.metadataReadCount).as("shared member is visited once").isEqualTo(1);
        assertThat(boundary.metadataReadCount)
                .as("external boundary metadata is not read")
                .isZero();

        // Remove metadata from the still-reachable external boundary after the fusion snapshot.
        // If fusion copied boundary metadata, External will incorrectly survive in the graph.
        boundary.setAdditionalLineageSources(Collections.emptyList());
        LineageGraph graph = graph(Collections.singletonList(fused));
        assertThat(graph.sources()).hasSize(2);
        assertThat(graph.sources()).anySatisfy(s -> assertThat(s).isSameAs(first));
        assertThat(graph.sources()).anySatisfy(s -> assertThat(s).isSameAs(second));
        assertThat(graph.sources()).noneMatch(s -> s == external);

        // A previously fused group remains an external boundary of the next group.
        SourceLineageVertex outer = vertex("Outer");
        OneInputTransformation<RowData, RowData> outerMember = oneInput(fused, "outer");
        outerMember.setAdditionalLineageSources(Collections.singletonList(outer));
        Transformation<RowData> nested = fuseFixture(util.getPlanner(), fused, outerMember);
        assertThat(graph(Collections.singletonList(nested)).sources())
                .containsExactlyInAnyOrder(first, second, outer);
    }

    @Test
    void boundedResultsAgreeWithAndWithoutFusion() throws Exception {
        List<Row> expected = Arrays.asList(Row.of(1, "A"), Row.of(2, "B"));
        for (boolean fusion : new boolean[] {false, true}) {
            TableEnvironment env =
                    TableEnvironment.create(
                            EnvironmentSettings.newInstance().inBatchMode().build());
            configure(env, fusion, false);
            createTables(env);
            List<Row> actual = new ArrayList<>();
            try (CloseableIterator<Row> rows =
                    env.sqlQuery(query("Dim", "Small")).execute().collect()) {
                rows.forEachRemaining(actual::add);
            }
            assertThat(actual).containsExactlyInAnyOrderElementsOf(expected);
        }
    }

    private TableTestUtil fixture(boolean fusion, boolean codegen) {
        TableTestUtil util = batchTestUtil(TableConfig.getDefault());
        configure(util.getTableEnv(), fusion, codegen);
        createTables(util.getTableEnv());
        return util;
    }

    private static void configure(TableEnvironment env, boolean fusion, boolean codegen) {
        env.getConfig().set(OptimizerConfigOptions.TABLE_OPTIMIZER_MULTIPLE_INPUT_ENABLED, fusion);
        env.getConfig()
                .set(ExecutionConfigOptions.TABLE_EXEC_OPERATOR_FUSION_CODEGEN_ENABLED, codegen);
        env.getConfig().set(ExecutionConfigOptions.TABLE_EXEC_RESOURCE_DEFAULT_PARALLELISM, 1);
    }

    private static void createTables(TableEnvironment env) {
        String fact = TestValuesTableFactory.registerData(Arrays.asList(Row.of(1), Row.of(2)));
        env.executeSql(
                "CREATE TABLE Fact (id INT, pt AS PROCTIME()) WITH "
                        + "('connector'='values','bounded'='true','runtime-source'='NewSource',"
                        + "'data-id'='"
                        + fact
                        + "')");
        createDimension(env, "Dim");
        createSmall(env, "Small");
        createSink(env, "ResultTable");
    }

    private static void createDimension(TableEnvironment env, String name) {
        String data =
                TestValuesTableFactory.registerData(Arrays.asList(Row.of(1, "A"), Row.of(2, "B")));
        env.executeSql(
                "CREATE TABLE "
                        + name
                        + " (id INT,label STRING) WITH "
                        + "('connector'='values','bounded'='true','disable-lookup'='false',"
                        + "'async'='false','data-id'='"
                        + data
                        + "')");
    }

    private static void createSmall(TableEnvironment env, String name) {
        String data = TestValuesTableFactory.registerData(Arrays.asList(Row.of(1), Row.of(2)));
        env.executeSql(
                "CREATE TABLE "
                        + name
                        + " (id INT) WITH "
                        + "('connector'='values','bounded'='true','runtime-source'='NewSource',"
                        + "'data-id'='"
                        + data
                        + "')");
    }

    private static void createSink(TableEnvironment env, String name) {
        env.executeSql(
                "CREATE TABLE "
                        + name
                        + " (id INT,label STRING) WITH "
                        + "('connector'='values','sink-insert-only'='true')");
    }

    private static String query(String dim, String small) {
        return "SELECT /*+ BROADCAST(s) */ f.id,d.label FROM Fact f JOIN "
                + dim
                + " FOR SYSTEM_TIME AS OF f.pt d ON f.id=d.id JOIN "
                + small
                + " s ON f.id=s.id";
    }

    private static String insert(String sink, String dim, String small) {
        return "INSERT INTO " + sink + " " + query(dim, small);
    }

    private static Plan plan(TableTestUtil util, List<String> inserts) {
        StatementSet statements = util.getTableEnv().createStatementSet();
        inserts.forEach(statements::addInsertSql);
        PlannerBase planner = util.getPlanner();
        ((BatchPlanner) planner).beforeTranslation();
        List<RelNode> rels = new ArrayList<>();
        for (ModifyOperation operation : ((StatementSetImpl<?>) statements).getOperations()) {
            rels.add(planner.translateToRel(operation));
        }
        ExecNodeGraph graph =
                planner.translateToExecNodeGraph(
                        planner.optimize(JavaScalaConversionUtil.toScala(rels)), false);
        return new Plan(planner, graph);
    }

    private static void assertBroadcastProbe(Plan plan, OneInputTransformation<?, ?> lookup) {
        List<BatchExecHashJoin> joins =
                plan.nodes.stream()
                        .filter(BatchExecHashJoin.class::isInstance)
                        .map(node -> (BatchExecHashJoin) node)
                        .collect(Collectors.toList());
        assertThat(joins).hasSize(1);
        Transformation<?> translated = joins.get(0).translateToPlan(plan.planner);
        assertThat(translated).isInstanceOf(TwoInputTransformation.class);
        TwoInputTransformation<?, ?, ?> join = (TwoInputTransformation<?, ?, ?>) translated;
        // BatchExecHashJoin always puts the build side at port 1 and the probe side at port 2.
        assertThat(predecessors(Collections.singletonList(join.getInput2())))
                .anySatisfy(t -> assertThat(t).isSameAs(lookup));
        assertThat(predecessors(Collections.singletonList(join.getInput1())))
                .noneMatch(t -> t == lookup)
                .anyMatch(
                        t ->
                                t instanceof PartitionTransformation
                                        && ((PartitionTransformation<?>) t).getPartitioner()
                                                instanceof BroadcastPartitioner);
    }

    private static List<Transformation<?>> predecessors(List<Transformation<?>> roots) {
        List<Transformation<?>> result = new ArrayList<>();
        Set<Transformation<?>> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        for (Transformation<?> root : roots) {
            for (Transformation<?> predecessor : root.getTransitivePredecessors()) {
                if (visited.add(predecessor)) {
                    result.add(predecessor);
                }
            }
        }
        return result;
    }

    private static boolean isLookup(Transformation<?> transformation) {
        return transformation instanceof OneInputTransformation
                && transformation.getName().contains("LookupJoin");
    }

    private static LineageGraph graph(List<Transformation<?>> roots) {
        return LineageGraphUtils.convertToLineageGraph(roots);
    }

    private static List<String> edges(LineageGraph graph) {
        return graph.relations().stream()
                .map(
                        e ->
                                e.source().datasets().get(0).name()
                                        + " -> "
                                        + e.sink().datasets().get(0).name())
                .collect(Collectors.toList());
    }

    private static String edge(String source, String sink) {
        return PREFIX + source + " -> " + PREFIX + sink;
    }

    private static void assertGraphIdentities(LineageGraph graph) {
        graph.relations()
                .forEach(
                        edge -> {
                            assertThat(graph.sources())
                                    .anySatisfy(s -> assertThat(s).isSameAs(edge.source()));
                            assertThat(graph.sinks())
                                    .anySatisfy(s -> assertThat(s).isSameAs(edge.sink()));
                            assertThat(
                                            graph.relations().stream()
                                                    .filter(
                                                            other ->
                                                                    other.source() == edge.source()
                                                                            && other.sink()
                                                                                    == edge.sink())
                                                    .count())
                                    .isEqualTo(1);
                        });
    }

    private static SourceLineageVertex vertex(String name) {
        return new FixtureSourceVertex(
                new DefaultLineageDataset(
                        PREFIX + name, "fixture://fusion", Collections.emptyMap()));
    }

    private static OneInputTransformation<RowData, RowData> oneInput(
            Transformation<RowData> input, String name) {
        return new OneInputTransformation<>(
                input,
                name,
                new StreamMap<>((MapFunction<RowData, RowData>) value -> value),
                FIXTURE_TYPE,
                1);
    }

    private static StreamOperatorFactory<RowData> coMapFactory() {
        return SimpleOperatorFactory.of(
                new CoStreamMap<>(
                        new CoMapFunction<RowData, RowData, RowData>() {
                            @Override
                            public RowData map1(RowData value) {
                                return value;
                            }

                            @Override
                            public RowData map2(RowData value) {
                                return value;
                            }
                        }));
    }

    private static Transformation<RowData> fuseFixture(
            PlannerBase planner, Transformation<RowData> boundary, Transformation<RowData> output) {
        FixtureExecNode inputNode = new FixtureExecNode(boundary, Collections.emptyList());
        FixtureExecNode root =
                new FixtureExecNode(output, Collections.singletonList(InputProperty.DEFAULT));
        InputProperty inputProperty = InputProperty.DEFAULT;
        ExecEdge edge = ExecEdge.builder().source(inputNode).target(root).build();
        BatchExecMultipleInput group =
                new BatchExecMultipleInput(
                        new Configuration(),
                        Collections.singletonList(inputProperty),
                        root,
                        Collections.singletonList(root),
                        Collections.singletonList(edge),
                        "FixtureFusion");
        root.setInputEdges(Collections.singletonList(edge));
        group.setInputEdges(Collections.singletonList(edge));
        Transformation<RowData> fused = group.translateToPlan(planner);
        assertThat(inputNode.translationCount).isEqualTo(1);
        assertThat(root.translationCount).isEqualTo(1);
        return fused;
    }

    private static void comparePhysicalSnapshot(
            Plan plan, List<Transformation<?>> roots, String name)
            throws IOException, ReflectiveOperationException {
        StringBuilder snapshot = new StringBuilder();
        for (int i = 0; i < roots.size(); i++) {
            appendPhysical(
                    snapshot,
                    "sink/" + i,
                    roots.get(i),
                    Collections.newSetFromMap(new IdentityHashMap<>()));
        }
        for (int i = 0; i < plan.groups().size(); i++) {
            BatchExecMultipleInput group = plan.groups().get(i);
            appendPhysical(
                    snapshot,
                    "members/" + i,
                    group.getRootNode().translateToPlan(plan.planner),
                    Collections.newSetFromMap(new IdentityHashMap<>()));
        }
        String actual = normalizeExecNodeNames(snapshot.toString());
        String output = System.getProperty("lookup.fusion.snapshot.output");
        if (output != null) {
            Path directory = Path.of(output);
            Files.createDirectories(directory);
            Files.writeString(directory.resolve(name + ".txt"), actual, StandardCharsets.UTF_8);
        }
        String baseline = System.getProperty("lookup.fusion.snapshot.baseline");
        if (baseline != null) {
            assertThat(actual)
                    .as("same-setting physical topology and attributes: %s", name)
                    .isEqualTo(
                            normalizeExecNodeNames(
                                    Files.readString(
                                            Path.of(baseline, name + ".txt"),
                                            StandardCharsets.UTF_8)));
        }
    }

    private static String normalizeExecNodeNames(String snapshot) {
        // Exec-node IDs are allocated globally, unlike the structural paths compared here.
        return snapshot.replaceAll("\\[\\d+\\](?=;p=|;factory=)", "");
    }

    private static void appendPhysical(
            StringBuilder out, String path, Transformation<?> t, Set<Transformation<?>> visited)
            throws ReflectiveOperationException {
        out.append(path).append(':').append(t.getClass().getName()).append(':').append(t.getName());
        out.append(";p=").append(t.getParallelism()).append(";max=").append(t.getMaxParallelism());
        out.append(";uid=").append(t.getUid()).append(";hash=").append(t.getUserProvidedNodeHash());
        out.append(";min=")
                .append(t.getMinResources())
                .append(";preferred=")
                .append(t.getPreferredResources());
        out.append(";memory=").append(t.getManagedMemoryOperatorScopeUseCaseWeights());
        out.append(";type=")
                .append(t.getOutputType())
                .append(";inputs=")
                .append(t.getInputs().size());
        StreamOperatorFactory<?> factory = null;
        if (t instanceof OneInputTransformation) {
            OneInputTransformation<?, ?> one = (OneInputTransformation<?, ?>) t;
            factory = one.getOperatorFactory();
            out.append(";stateType=").append(one.getStateKeyType());
            out.append(";keyed=").append(one.getStateKeySelector() != null);
        } else if (t instanceof TwoInputTransformation) {
            TwoInputTransformation<?, ?, ?> two = (TwoInputTransformation<?, ?, ?>) t;
            factory = two.getOperatorFactory();
            out.append(";stateType=").append(two.getStateKeyType());
            out.append(";keyed1=").append(two.getStateKeySelector1() != null);
            out.append(";keyed2=").append(two.getStateKeySelector2() != null);
        } else if (t instanceof MultipleInputTransformation) {
            factory = ((MultipleInputTransformation<?>) t).getOperatorFactory();
        }
        if (factory != null) {
            out.append(";factory=").append(factory.getClass().getName());
            out.append(";chain=").append(factory.getChainingStrategy());
        }
        out.append('\n');
        if (factory instanceof BatchMultipleInputStreamOperatorFactory) {
            TableOperatorWrapper<?> tail =
                    (TableOperatorWrapper<?>) readField(factory, "tailWrapper");
            appendWrapper(
                    out,
                    path + "/wrappers",
                    tail,
                    Collections.newSetFromMap(new IdentityHashMap<>()));
        }
        if (visited.add(t)) {
            for (int i = 0; i < t.getInputs().size(); i++) {
                appendPhysical(out, path + "/" + i, t.getInputs().get(i), visited);
            }
        }
    }

    private static Object readField(Object instance, String name)
            throws ReflectiveOperationException {
        Field field = instance.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.get(instance);
    }

    private static void appendWrapper(
            StringBuilder out,
            String path,
            TableOperatorWrapper<?> wrapper,
            Set<TableOperatorWrapper<?>> visited)
            throws ReflectiveOperationException {
        StreamOperatorFactory<?> factory = (StreamOperatorFactory<?>) readField(wrapper, "factory");
        out.append(path)
                .append(':')
                .append(wrapper.getOperatorName())
                .append(";factory=")
                .append(factory.getClass().getName())
                .append(";chain=")
                .append(factory.getChainingStrategy())
                .append(";inputs=")
                .append(wrapper.getAllInputTypes())
                .append(";output=")
                .append(wrapper.getOutputType())
                .append(";memory=")
                .append(wrapper.getManagedMemoryFraction())
                .append('\n');
        if (visited.add(wrapper)) {
            for (TableOperatorWrapper.Edge edge : wrapper.getInputEdges()) {
                appendWrapper(out, path + "/" + edge.getInputId(), edge.getSource(), visited);
            }
        }
    }

    /** Keeps the real exec graph so the original lookup can be inspected after its fusion. */
    private static final class Plan {
        private final PlannerBase planner;
        private final ExecNodeGraph execGraph;
        private final List<ExecNode<?>> nodes = new ArrayList<>();

        private Plan(PlannerBase planner, ExecNodeGraph execGraph) {
            this.planner = planner;
            this.execGraph = execGraph;
            Set<ExecNode<?>> visited = Collections.newSetFromMap(new IdentityHashMap<>());
            execGraph.getRootNodes().forEach(root -> visit(root, visited));
            // This is the same original graph BatchExecMultipleInput translates before wrapping.
            groups().forEach(group -> group.getRootNode().translateToPlan(planner));
        }

        private void visit(ExecNode<?> node, Set<ExecNode<?>> visited) {
            if (!visited.add(node)) {
                return;
            }
            nodes.add(node);
            node.getInputEdges().forEach(edge -> visit(edge.getSource(), visited));
            if (node instanceof BatchExecMultipleInput) {
                ((BatchExecMultipleInput) node)
                        .getMemberExecNodes()
                        .forEach(member -> visit(member, visited));
            }
        }

        private List<BatchExecMultipleInput> groups() {
            return nodes.stream()
                    .filter(BatchExecMultipleInput.class::isInstance)
                    .map(node -> (BatchExecMultipleInput) node)
                    .collect(Collectors.toList());
        }

        private List<BatchExecMultipleInput> lookupGroups() {
            return groups().stream()
                    .filter(
                            group ->
                                    group.getMemberExecNodes().stream()
                                            .anyMatch(BatchExecLookupJoin.class::isInstance))
                    .collect(Collectors.toList());
        }

        private List<OneInputTransformation<?, ?>> originalLookups() {
            return nodes.stream()
                    .filter(BatchExecLookupJoin.class::isInstance)
                    .map(node -> (OneInputTransformation<?, ?>) node.translateToPlan(planner))
                    .collect(Collectors.toList());
        }

        private List<Transformation<?>> translate() {
            return execGraph.getRootNodes().stream()
                    .map(node -> node.translateToPlan(planner))
                    .collect(Collectors.toList());
        }
    }

    /** Reuses the production translation cache while returning the supplied member DAG. */
    private static final class FixtureExecNode extends ExecNodeBase<RowData>
            implements BatchExecNode<RowData> {
        private final Transformation<RowData> output;
        private int translationCount;

        private FixtureExecNode(
                Transformation<RowData> output, List<InputProperty> inputProperties) {
            // These fixture nodes are never serialized or registered as production exec nodes.
            super(
                    ExecNodeContext.newNodeId(),
                    new ExecNodeContext("batch-exec-fusion-fixture_1"),
                    new Configuration(),
                    inputProperties,
                    FIXTURE_ROW,
                    output.getName());
            this.output = output;
            setInputEdges(Collections.emptyList());
        }

        @Override
        protected Transformation<RowData> translateToPlanInternal(
                PlannerBase planner, ExecNodeConfig config) {
            translationCount++;
            return output;
        }
    }

    /**
     * Counts actual metadata reads without changing the stored lineage list or operator factory.
     */
    private static final class CountingOneInputTransformation
            extends OneInputTransformation<RowData, RowData> {
        private int metadataReadCount;

        private CountingOneInputTransformation(Transformation<RowData> input, String name) {
            super(
                    input,
                    name,
                    new StreamMap<>((MapFunction<RowData, RowData>) value -> value),
                    FIXTURE_TYPE,
                    1);
        }

        @Override
        public List<SourceLineageVertex> getAdditionalLineageSources() {
            metadataReadCount++;
            return super.getAdditionalLineageSources();
        }
    }

    /** Each reference is a distinct vertex, including references to the same dataset name. */
    private static final class FixtureSourceVertex implements SourceLineageVertex {
        private final List<LineageDataset> datasets;

        private FixtureSourceVertex(LineageDataset dataset) {
            this.datasets = Collections.singletonList(dataset);
        }

        @Override
        public List<LineageDataset> datasets() {
            return datasets;
        }

        @Override
        public Boundedness boundedness() {
            return Boundedness.BOUNDED;
        }
    }

    /** An external transformation; it must never be visited by the wrapper generator. */
    private static final class FixtureLeaf extends Transformation<RowData> {
        private FixtureLeaf() {
            super("leaf", FIXTURE_TYPE, 1);
        }

        @Override
        protected List<Transformation<?>> getTransitivePredecessorsInternal() {
            return Collections.singletonList(this);
        }

        @Override
        public List<Transformation<?>> getInputs() {
            return Collections.emptyList();
        }
    }
}
