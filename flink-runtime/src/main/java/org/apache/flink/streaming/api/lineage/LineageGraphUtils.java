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
 *
 */

package org.apache.flink.streaming.api.lineage;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.streaming.api.transformations.LegacySinkTransformation;
import org.apache.flink.streaming.api.transformations.LegacySourceTransformation;
import org.apache.flink.streaming.api.transformations.PhysicalTransformation;
import org.apache.flink.streaming.api.transformations.SinkTransformation;
import org.apache.flink.streaming.api.transformations.SourceTransformation;

import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Utils for building lineage graph from transformations. */
@Internal
public class LineageGraphUtils {

    /** Convert transforms to LineageGraph. */
    public static LineageGraph convertToLineageGraph(List<Transformation<?>> transformations) {
        DefaultLineageGraph.LineageGraphBuilder builder = DefaultLineageGraph.builder();

        // Keep identity pairs across repeated roots, while visiting shared sources for each sink.
        Map<LineageVertex, Set<SourceLineageVertex>> connectedSources = new IdentityHashMap<>();

        // find complete edges
        for (Transformation<?> transformation : transformations) {
            List<LineageEdge> edges = processSink(transformation, builder, connectedSources);
            for (LineageEdge lineageEdge : edges) {
                builder.addLineageEdge(lineageEdge);
            }
        }

        // find standalone sources
        for (Transformation<?> transformation : transformations) {
            processSources(transformation).forEach(builder::addSourceVertex);
        }

        return builder.build();
    }

    private static List<LineageEdge> processSink(
            Transformation<?> transformation,
            DefaultLineageGraph.LineageGraphBuilder builder,
            Map<LineageVertex, Set<SourceLineageVertex>> connectedSources) {
        List<LineageEdge> lineageEdges = new ArrayList<>();
        LineageVertex sinkLineageVertex = null;
        if (transformation instanceof SinkTransformation) {
            sinkLineageVertex = ((SinkTransformation<?, ?>) transformation).getLineageVertex();
        } else if (transformation instanceof LegacySinkTransformation) {
            sinkLineageVertex = ((LegacySinkTransformation) transformation).getLineageVertex();
        }

        if (sinkLineageVertex != null) {
            List<Transformation<?>> predecessors = transformation.getTransitivePredecessors();
            Set<SourceLineageVertex> sources =
                    connectedSources.computeIfAbsent(
                            sinkLineageVertex,
                            ignored -> Collections.newSetFromMap(new IdentityHashMap<>()));
            for (Transformation<?> predecessor : predecessors) {
                for (SourceLineageVertex source : processSources(predecessor)) {
                    if (sources.add(source)) {
                        lineageEdges.add(new DefaultLineageEdge(source, sinkLineageVertex));
                    }
                }
            }

            if (sources.isEmpty()) {
                // In case all of the source connectors haven't integrated with lineage provider
                builder.addSinkVertex(sinkLineageVertex);
            }
        } else {
            List<Transformation<?>> predecessors = transformation.getTransitivePredecessors();
            for (Transformation<?> predecessor : predecessors) {
                processSources(predecessor).forEach(builder::addSourceVertex);
            }
        }
        return lineageEdges;
    }

    private static List<SourceLineageVertex> processSources(Transformation<?> transformation) {
        List<SourceLineageVertex> sources = new ArrayList<>();
        if (transformation instanceof SourceTransformation) {
            if (((SourceTransformation) transformation).getLineageVertex() != null) {
                sources.add(
                        (SourceLineageVertex)
                                ((SourceTransformation) transformation).getLineageVertex());
            }
        } else if (transformation instanceof LegacySourceTransformation) {
            if (((LegacySourceTransformation) transformation).getLineageVertex() != null) {
                sources.add(
                        (SourceLineageVertex)
                                ((LegacySourceTransformation) transformation).getLineageVertex());
            }
        }
        if (transformation instanceof PhysicalTransformation) {
            sources.addAll(
                    ((PhysicalTransformation<?>) transformation).getAdditionalLineageSources());
        }
        return sources;
    }
}
