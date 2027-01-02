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

package org.apache.flink.streaming.api.transformations;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.lib.NumberSequenceSource;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.co.CoMapFunction;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.flink.streaming.api.lineage.DefaultLineageDataset;
import org.apache.flink.streaming.api.lineage.LineageGraph;
import org.apache.flink.streaming.api.lineage.LineageGraphUtils;
import org.apache.flink.streaming.api.lineage.LineageUtils;
import org.apache.flink.streaming.api.lineage.LineageVertex;
import org.apache.flink.streaming.api.lineage.LineageVertexProvider;
import org.apache.flink.streaming.api.lineage.SourceLineageVertex;
import org.apache.flink.streaming.api.operators.StreamMap;
import org.apache.flink.streaming.api.operators.co.CoStreamMap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNullPointerException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests metadata-only source dependencies using physical source and sink transformations. */
class LookupLineageMetadataTransformationTest {

    @Test
    void testMetadataIsImmutableAndReplacedAtomically() {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        OneInputTransformation<Long, Long> lookup = lookup(source(env, sourceVertex("fact")));
        SourceLineageVertex first = sourceVertex("cat.db.first");
        SourceLineageVertex second = sourceVertex("cat.db.second");

        assertThat(lookup.getAdditionalLineageSources()).isEmpty();
        assertThatThrownBy(() -> lookup.getAdditionalLineageSources().add(first))
                .isInstanceOf(UnsupportedOperationException.class);

        List<SourceLineageVertex> supplied = new ArrayList<>(Collections.singletonList(first));
        lookup.setAdditionalLineageSources(supplied);
        supplied.clear();
        assertThat(lookup.getAdditionalLineageSources()).containsExactly(first);
        List<SourceLineageVertex> previous = lookup.getAdditionalLineageSources();
        assertThatThrownBy(() -> previous.set(0, second))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatNullPointerException().isThrownBy(() -> lookup.setAdditionalLineageSources(null));
        assertThatNullPointerException()
                .isThrownBy(() -> lookup.setAdditionalLineageSources(Arrays.asList(second, null)));
        assertThat(lookup.getAdditionalLineageSources()).isSameAs(previous).containsExactly(first);

        lookup.setAdditionalLineageSources(Collections.singletonList(second));
        assertThat(lookup.getAdditionalLineageSources()).containsExactly(second);
        assertThat(previous).containsExactly(first);
        lookup.setAdditionalLineageSources(Collections.emptyList());
        assertThat(lookup.getAdditionalLineageSources()).isEmpty();
    }

    @Test
    void testMetadataDoesNotChangePhysicalTopologyOrOperatorProperties() {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        Transformation<Long> input = source(env, sourceVertex("fact"));
        OneInputTransformation<Long, Long> lookup = lookup(input);
        KeySelector<Long, Long> keySelector = value -> value;
        lookup.setStateKeySelector(keySelector);
        lookup.setStateKeyType(Types.LONG);
        lookup.setUid("lookup-uid");
        lookup.setUidHash("0123456789abcdef0123456789abcdef");
        lookup.setParallelism(3);
        lookup.setMaxParallelism(16);
        List<Transformation<?>> predecessors = new ArrayList<>(lookup.getTransitivePredecessors());
        Object factory = lookup.getOperatorFactory();
        Object operator = lookup.getOperator();

        lookup.setAdditionalLineageSources(Collections.singletonList(sourceVertex("cat.db.dim")));
        LineageGraphUtils.convertToLineageGraph(Collections.singletonList(lookup));

        assertThat(lookup.getInputs()).containsExactly(input);
        assertThat(lookup.getTransitivePredecessors()).containsExactlyElementsOf(predecessors);
        assertThat(lookup.getOperatorFactory()).isSameAs(factory);
        assertThat(lookup.getOperator()).isSameAs(operator);
        assertThat(lookup.getStateKeySelector()).isSameAs(keySelector);
        assertThat(lookup.getStateKeyType()).isSameAs(Types.LONG);
        assertThat(lookup.getUid()).isEqualTo("lookup-uid");
        assertThat(lookup.getUserProvidedNodeHash()).isEqualTo("0123456789abcdef0123456789abcdef");
        assertThat(lookup.getParallelism()).isEqualTo(3);
        assertThat(lookup.getMaxParallelism()).isEqualTo(16);
        assertThat(input.getInputs()).isEmpty();
    }

    @Test
    void testAdditionalSourcesOnTwoInputTransformation() {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        SourceLineageVertex left = sourceVertex("left");
        SourceLineageVertex right = sourceVertex("right");
        SourceLineageVertex dimension = sourceVertex("dim");
        Transformation<Long> leftInput = source(env, left);
        Transformation<Long> rightInput = source(env, right);
        TwoInputTransformation<Long, Long, Long> join =
                new TwoInputTransformation<>(
                        leftInput,
                        rightInput,
                        "join",
                        new CoStreamMap<>(
                                new CoMapFunction<Long, Long, Long>() {
                                    @Override
                                    public Long map1(Long value) {
                                        return value;
                                    }

                                    @Override
                                    public Long map2(Long value) {
                                        return value;
                                    }
                                }),
                        Types.LONG,
                        1);
        List<SourceLineageVertex> supplied = new ArrayList<>(List.of(dimension, dimension));
        join.setAdditionalLineageSources(supplied);
        supplied.clear();
        assertThat(join.getAdditionalLineageSources()).containsExactly(dimension, dimension);
        assertThatThrownBy(() -> join.getAdditionalLineageSources().clear())
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatNullPointerException().isThrownBy(() -> join.setAdditionalLineageSources(null));
        assertThatNullPointerException()
                .isThrownBy(() -> join.setAdditionalLineageSources(Arrays.asList(dimension, null)));
        SinkTransformation<Long, Long> result = sink(env, join, "joined");
        SinkTransformation<Long, Long> other = sink(env, leftInput, "other");
        LineageGraph graph = LineageGraphUtils.convertToLineageGraph(List.of(result, other));
        assertInputs(graph, result, left, right, dimension);
        assertInputs(graph, other, left);
        assertThat(graph.relations()).hasSize(4);
        assertThat(join.getInputs()).containsExactly(leftInput, rightInput);
    }

    @Test
    void testSharedLookupAndRepeatedRootsKeepExactlyOneEdgePerIdentityPair() {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        SourceLineageVertex fact = sourceVertex("fact");
        SourceLineageVertex dimension = sourceVertex("cat.db.dim");
        OneInputTransformation<Long, Long> lookup = lookup(source(env, fact));
        lookup.setAdditionalLineageSources(Arrays.asList(dimension, dimension));
        SinkTransformation<Long, Long> a = sink(env, lookup, "a");
        SinkTransformation<Long, Long> b = sink(env, lookup, "b");

        LineageGraph graph =
                LineageGraphUtils.convertToLineageGraph(Arrays.asList(a, b, a, lookup, b));

        assertThat(graph.sources()).containsExactlyInAnyOrder(fact, dimension);
        assertThat(graph.sinks())
                .containsExactlyInAnyOrder(a.getLineageVertex(), b.getLineageVertex());
        assertThat(graph.relations()).hasSize(4);
        assertInputs(graph, a, fact, dimension);
        assertInputs(graph, b, fact, dimension);
    }

    @Test
    void testLookupSourcesStayWithinTheirSinkPredecessors() {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        SourceLineageVertex fact = sourceVertex("fact");
        SourceLineageVertex dimension = sourceVertex("cat.db.dim");
        Transformation<Long> input = source(env, fact);
        OneInputTransformation<Long, Long> lookup = lookup(input);
        lookup.setAdditionalLineageSources(Collections.singletonList(dimension));
        SinkTransformation<Long, Long> a = sink(env, lookup, "a");
        SinkTransformation<Long, Long> b = sink(env, input, "b");

        LineageGraph graph = LineageGraphUtils.convertToLineageGraph(Arrays.asList(a, b));

        assertThat(graph.relations()).hasSize(3);
        assertInputs(graph, a, fact, dimension);
        assertInputs(graph, b, fact);
    }

    @Test
    void testSameShortNameAcrossCatalogsKeepsBothSourceIdentities() {
        assertIndependentLookupSources("catA.db.dim", "catB.db.dim");
    }

    @Test
    void testIndependentVerticesForTheSameTableKeepBothEdges() {
        assertIndependentLookupSources("cat.db.dim", "cat.db.dim");
    }

    private static void assertIndependentLookupSources(String firstName, String secondName) {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        SourceLineageVertex fact = sourceVertex("fact");
        SourceLineageVertex first = sourceVertex(firstName);
        SourceLineageVertex second = sourceVertex(secondName);
        Transformation<Long> input = source(env, fact);
        OneInputTransformation<Long, Long> firstLookup = lookup(input);
        OneInputTransformation<Long, Long> secondLookup = lookup(input);
        firstLookup.setAdditionalLineageSources(Collections.singletonList(first));
        secondLookup.setAdditionalLineageSources(Collections.singletonList(second));
        UnionTransformation<Long> union =
                new UnionTransformation<>(Arrays.asList(firstLookup, secondLookup));
        SinkTransformation<Long, Long> sink = sink(env, union, "sink");

        LineageGraph graph =
                LineageGraphUtils.convertToLineageGraph(Collections.singletonList(sink));

        assertThat(first).isNotSameAs(second);
        assertThat(graph.sources()).containsExactlyInAnyOrder(fact, first, second);
        assertThat(graph.relations()).hasSize(3);
        assertInputs(graph, sink, fact, first, second);
        assertThat(graph.relations())
                .filteredOn(edge -> edge.source() == first || edge.source() == second)
                .extracting(edge -> edge.source().datasets().get(0).name())
                .containsExactlyInAnyOrder(firstName, secondName);
    }

    @Test
    void testSharedVertexAcrossIndependentLookupsIsConnectedOnce() {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        SourceLineageVertex fact = sourceVertex("fact");
        SourceLineageVertex dimension = sourceVertex("cat.db.dim");
        OneInputTransformation<Long, Long> first = lookup(source(env, fact));
        OneInputTransformation<Long, Long> second = lookup(first);
        first.setAdditionalLineageSources(Collections.singletonList(dimension));
        second.setAdditionalLineageSources(Collections.singletonList(dimension));
        SinkTransformation<Long, Long> sink = sink(env, second, "sink");

        LineageGraph graph =
                LineageGraphUtils.convertToLineageGraph(Collections.singletonList(sink));

        assertThat(graph.relations()).hasSize(2);
        assertInputs(graph, sink, fact, dimension);
    }

    @Test
    void testMultipleSourcesInCompletePartialAndStandaloneGraphs() {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        SourceLineageVertex fact = sourceVertex("fact");
        SourceLineageVertex first = sourceVertex("cat.db.first");
        SourceLineageVertex second = sourceVertex("cat.db.second");
        OneInputTransformation<Long, Long> lookup = lookup(source(env, fact));
        lookup.setAdditionalLineageSources(Arrays.asList(first, second));
        SinkTransformation<Long, Long> completeSink = sink(env, lookup, "complete");
        LineageGraph complete =
                LineageGraphUtils.convertToLineageGraph(Collections.singletonList(completeSink));
        assertThat(complete.sources()).containsExactlyInAnyOrder(fact, first, second);
        assertThat(complete.relations()).hasSize(3);
        assertInputs(complete, completeSink, fact, first, second);

        Transformation<Long> sink =
                new DataStream<>(env, lookup).sinkTo(new DiscardingSink<>()).getTransformation();

        for (Transformation<?> root : Arrays.asList(lookup, sink)) {
            LineageGraph graph =
                    LineageGraphUtils.convertToLineageGraph(Collections.singletonList(root));
            assertThat(graph.sources()).containsExactlyInAnyOrder(fact, first, second);
            assertThat(graph.sinks()).isEmpty();
            assertThat(graph.relations()).isEmpty();
        }
    }

    @Test
    void testMetadataWorksWithoutPhysicalSourceLineageAndPreservesSinkOnlyGraph() {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        Transformation<Long> input =
                env.fromSource(
                                new NumberSequenceSource(1, 5),
                                WatermarkStrategy.noWatermarks(),
                                "plain")
                        .getTransformation();
        OneInputTransformation<Long, Long> lookup = lookup(input);
        SinkTransformation<Long, Long> sink = sink(env, lookup, "sink");

        LineageGraph sinkOnly =
                LineageGraphUtils.convertToLineageGraph(Collections.singletonList(sink));
        assertThat(sinkOnly.sources()).isEmpty();
        assertThat(sinkOnly.sinks()).containsExactly(sink.getLineageVertex());
        assertThat(sinkOnly.relations()).isEmpty();

        SourceLineageVertex dimension = sourceVertex("cat.db.dim");
        lookup.setAdditionalLineageSources(Collections.singletonList(dimension));
        LineageGraph graph =
                LineageGraphUtils.convertToLineageGraph(Collections.singletonList(sink));
        assertThat(graph.sources()).containsExactly(dimension);
        assertThat(graph.relations()).hasSize(1);
        assertInputs(graph, sink, dimension);

        Transformation<Long> partialSink =
                new DataStream<>(env, lookup).sinkTo(new DiscardingSink<>()).getTransformation();
        for (Transformation<?> root : Arrays.asList(lookup, partialSink)) {
            LineageGraph partial =
                    LineageGraphUtils.convertToLineageGraph(Collections.singletonList(root));
            assertThat(partial.sources()).containsExactly(dimension);
            assertThat(partial.sinks()).isEmpty();
            assertThat(partial.relations()).isEmpty();
        }
    }

    @Test
    void testEmptyMetadataPreservesPhysicalSourceEdge() {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        SourceLineageVertex fact = sourceVertex("fact");
        SinkTransformation<Long, Long> sink = sink(env, lookup(source(env, fact)), "sink");
        LineageGraph graph = LineageGraphUtils.convertToLineageGraph(Arrays.asList(sink, sink));
        assertThat(graph.sources()).containsExactly(fact);
        assertThat(graph.relations()).hasSize(1);
        assertInputs(graph, sink, fact);
    }

    @ParameterizedTest
    @ValueSource(ints = {100, 1000})
    void testSharedBranchesHaveExactEdgeCountsAndLinearMetadataReads(int branches) {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        SourceLineageVertex fact = sourceVertex("fact");
        SourceLineageVertex dimension = sourceVertex("cat.db.dim");
        CountingLookupTransformation lookup = new CountingLookupTransformation(source(env, fact));
        lookup.setAdditionalLineageSources(Collections.singletonList(dimension));
        List<Transformation<?>> roots = new ArrayList<>();
        List<SinkTransformation<Long, Long>> sinks = new ArrayList<>();
        for (int i = 0; i < branches; i++) {
            SinkTransformation<Long, Long> sink = sink(env, lookup, "sink-" + i);
            sinks.add(sink);
            roots.add(sink);
            roots.add(sink);
        }

        LineageGraph graph = LineageGraphUtils.convertToLineageGraph(roots);

        assertThat(graph.sources()).containsExactlyInAnyOrder(fact, dimension);
        assertThat(graph.sinks()).hasSize(branches);
        assertThat(graph.relations()).hasSize(2 * branches);
        for (SinkTransformation<Long, Long> sink : sinks) {
            assertInputs(graph, sink, fact, dimension);
        }
        assertThat(lookup.metadataReads).isEqualTo(2 * branches);
    }

    private static void assertInputs(
            LineageGraph graph,
            SinkTransformation<Long, Long> sink,
            SourceLineageVertex... sources) {
        assertThat(graph.relations())
                .filteredOn(edge -> edge.sink() == sink.getLineageVertex())
                .extracting(edge -> edge.source())
                .containsExactlyInAnyOrder(sources);
        for (SourceLineageVertex source : sources) {
            assertThat(graph.relations())
                    .filteredOn(
                            edge ->
                                    edge.sink() == sink.getLineageVertex()
                                            && edge.source() == source)
                    .hasSize(1);
        }
    }

    private static SourceLineageVertex sourceVertex(String name) {
        return LineageUtils.sourceLineageVertexOf(
                Boundedness.BOUNDED, new DefaultLineageDataset(name, "", Collections.emptyMap()));
    }

    private static Transformation<Long> source(
            StreamExecutionEnvironment env, SourceLineageVertex vertex) {
        return env.fromSource(new LineageSource(vertex), WatermarkStrategy.noWatermarks(), "fact")
                .getTransformation();
    }

    private static OneInputTransformation<Long, Long> lookup(Transformation<Long> input) {
        return new OneInputTransformation<>(
                input,
                "lookup",
                new StreamMap<>((MapFunction<Long, Long>) value -> value),
                Types.LONG,
                1);
    }

    private static SinkTransformation<Long, Long> sink(
            StreamExecutionEnvironment env, Transformation<Long> input, String name) {
        return (SinkTransformation<Long, Long>)
                new DataStream<>(env, input).sinkTo(new LineageSink(name)).getTransformation();
    }

    private static class LineageSource extends NumberSequenceSource
            implements LineageVertexProvider {
        private final SourceLineageVertex vertex;

        private LineageSource(SourceLineageVertex vertex) {
            super(1, 5);
            this.vertex = vertex;
        }

        @Override
        public LineageVertex getLineageVertex() {
            return vertex;
        }
    }

    private static class LineageSink extends DiscardingSink<Long> implements LineageVertexProvider {
        private final LineageVertex vertex;

        private LineageSink(String name) {
            vertex =
                    LineageUtils.lineageVertexOf(
                            new DefaultLineageDataset(name, "", Collections.emptyMap()));
        }

        @Override
        public LineageVertex getLineageVertex() {
            return vertex;
        }
    }

    private static class CountingLookupTransformation extends OneInputTransformation<Long, Long> {
        private int metadataReads;

        private CountingLookupTransformation(Transformation<Long> input) {
            super(
                    input,
                    "lookup",
                    new StreamMap<>((MapFunction<Long, Long>) value -> value),
                    Types.LONG,
                    1);
        }

        @Override
        public List<SourceLineageVertex> getAdditionalLineageSources() {
            metadataReads++;
            return super.getAdditionalLineageSources();
        }
    }
}
