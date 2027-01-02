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

package org.apache.flink.table.planner.lineage;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.streaming.api.lineage.LineageDataset;
import org.apache.flink.streaming.api.lineage.LineageDatasetFacet;
import org.apache.flink.streaming.api.lineage.LineageVertex;
import org.apache.flink.streaming.api.lineage.LineageVertexProvider;
import org.apache.flink.streaming.api.lineage.SourceLineageVertex;
import org.apache.flink.table.catalog.ContextResolvedTable;
import org.apache.flink.table.connector.source.DynamicTableSource;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Resolves optional lookup metadata without accessing runtime provider factories. */
@Internal
public final class LookupTableLineageResolver {

    private LookupTableLineageResolver() {}

    /**
     * Keeps the logical table identity and resolves dataset and boundedness independently,
     * preferring the raw function over the table source. The fallback describes metadata in the
     * calling node's execution context; it neither infers lookup boundedness from a cache scan nor
     * changes scheduling.
     */
    public static Optional<TableSourceLineageVertex> resolve(
            @Nullable ContextResolvedTable table,
            @Nullable Object rawLookupFunction,
            @Nullable DynamicTableSource tableSource,
            Boundedness fallbackBoundedness) {
        if (table == null) {
            return Optional.empty();
        }
        final String name;
        try {
            name = table.getIdentifier().asSummaryString();
        } catch (UnsupportedOperationException
                | IllegalArgumentException
                | IllegalStateException e) {
            return Optional.empty();
        }

        final Map<Object, CandidateSnapshot> candidates = new IdentityHashMap<>();
        final CandidateSnapshot raw = readCandidate(rawLookupFunction, name, candidates);
        final CandidateSnapshot source =
                raw.dataset.isPresent() && raw.boundedness.isPresent()
                        ? CandidateSnapshot.EMPTY
                        : readCandidate(tableSource, name, candidates);
        final Optional<LineageDataset> dataset =
                raw.dataset.isPresent() ? raw.dataset : source.dataset;
        final Boundedness boundedness =
                raw.boundedness.orElse(source.boundedness.orElse(fallbackBoundedness));

        // CRT failures must not retry providers or be mistaken for connector metadata failures.
        final TableLineageDatasetImpl tableDataset;
        try {
            tableDataset = new TableLineageDatasetImpl(table, dataset);
        } catch (UnsupportedOperationException
                | IllegalArgumentException
                | IllegalStateException e) {
            return Optional.empty();
        }
        return Optional.of(
                new TableSourceLineageVertexImpl(
                        Collections.singletonList(tableDataset), boundedness));
    }

    private static CandidateSnapshot readCandidate(
            @Nullable Object candidate, String name, Map<Object, CandidateSnapshot> candidates) {
        if (!(candidate instanceof LineageVertexProvider)) {
            return CandidateSnapshot.EMPTY;
        }
        final CandidateSnapshot cached = candidates.get(candidate);
        if (cached != null) {
            return cached;
        }
        final LineageVertex vertex;
        try {
            vertex = ((LineageVertexProvider) candidate).getLineageVertex();
        } catch (RuntimeException e) {
            candidates.put(candidate, CandidateSnapshot.EMPTY);
            return CandidateSnapshot.EMPTY;
        }
        final CandidateSnapshot snapshot =
                vertex == null
                        ? CandidateSnapshot.EMPTY
                        : new CandidateSnapshot(readDataset(vertex, name), readBoundedness(vertex));
        candidates.put(candidate, snapshot);
        return snapshot;
    }

    private static Optional<LineageDataset> readDataset(LineageVertex vertex, String name) {
        try {
            final List<LineageDataset> datasets = new ArrayList<>(vertex.datasets());
            // The shared selector may access datasets repeatedly; only this stable adapter is read.
            final LineageVertex stableVertex = () -> datasets;
            final Optional<LineageDataset> selected =
                    TableLineageUtils.findLineageDataset(name, Optional.of(stableVertex));
            if (!selected.isPresent()) {
                return Optional.empty();
            }
            final String namespace = selected.get().namespace();
            if (namespace == null) {
                return Optional.empty();
            }
            final Map<String, LineageDatasetFacet> facets = new HashMap<>(selected.get().facets());
            return Optional.of(new LookupDatasetSnapshot(name, namespace, facets));
        } catch (RuntimeException e) {
            return Optional.empty();
        }
    }

    private static Optional<Boundedness> readBoundedness(LineageVertex vertex) {
        try {
            return vertex instanceof SourceLineageVertex
                    ? Optional.ofNullable(((SourceLineageVertex) vertex).boundedness())
                    : Optional.empty();
        } catch (RuntimeException e) {
            return Optional.empty();
        }
    }

    private static final class CandidateSnapshot {
        private static final CandidateSnapshot EMPTY =
                new CandidateSnapshot(Optional.empty(), Optional.empty());

        private final Optional<LineageDataset> dataset;
        private final Optional<Boundedness> boundedness;

        private CandidateSnapshot(
                Optional<LineageDataset> dataset, Optional<Boundedness> boundedness) {
            this.dataset = dataset;
            this.boundedness = boundedness;
        }
    }

    private static final class LookupDatasetSnapshot implements LineageDataset {
        private final String name;
        private final String namespace;
        private final Map<String, LineageDatasetFacet> facets;

        private LookupDatasetSnapshot(
                String name, String namespace, Map<String, LineageDatasetFacet> facets) {
            this.name = name;
            this.namespace = namespace;
            this.facets = Collections.unmodifiableMap(facets);
        }

        @Override
        public String name() {
            return name;
        }

        @Override
        public String namespace() {
            return namespace;
        }

        @Override
        public Map<String, LineageDatasetFacet> facets() {
            return facets;
        }
    }
}
