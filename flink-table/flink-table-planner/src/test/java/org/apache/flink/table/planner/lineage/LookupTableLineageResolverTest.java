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

import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.streaming.api.lineage.LineageDataset;
import org.apache.flink.streaming.api.lineage.LineageDatasetFacet;
import org.apache.flink.streaming.api.lineage.LineageVertex;
import org.apache.flink.streaming.api.lineage.LineageVertexProvider;
import org.apache.flink.streaming.api.lineage.SourceLineageVertex;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.catalog.CatalogBaseTable;
import org.apache.flink.table.catalog.CatalogTable;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ContextResolvedTable;
import org.apache.flink.table.catalog.GenericInMemoryCatalog;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.catalog.ResolvedCatalogBaseTable;
import org.apache.flink.table.catalog.ResolvedCatalogTable;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.LookupTableSource;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.factories.Factory;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.AbstractList;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static org.apache.flink.api.connector.source.Boundedness.BOUNDED;
import static org.apache.flink.api.connector.source.Boundedness.CONTINUOUS_UNBOUNDED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests the production resolver with counted connector metadata implementations. */
class LookupTableLineageResolverTest {
    private static final ObjectIdentifier IDENTIFIER = ObjectIdentifier.of("cat", "db", "Dim");
    private static final LineageDatasetFacet RAW_FACET = () -> "raw";
    private static final LineageDatasetFacet SOURCE_FACET = () -> "source";
    private static final Map<String, LineageDatasetFacet> RAW_FACETS =
            Collections.singletonMap("raw", RAW_FACET);
    private static final Map<String, LineageDatasetFacet> SOURCE_FACETS =
            Collections.singletonMap("source", SOURCE_FACET);

    @Test
    void rawWinsAndSourceIsNotRead() {
        final Dataset dataset = rawDataset();
        final Vertex vertex = new Vertex(dataset);
        final Provider raw = new Provider(vertex);
        final Source source = source();
        assertResult(resolve(raw, source, CONTINUOUS_UNBOUNDED), "raw://dim", RAW_FACETS, BOUNDED);
        assertThat(raw.reads).isOne();
        assertThat(vertex.datasetReads).isOne();
        assertThat(vertex.boundReads).isOne();
        assertThat(dataset.nameReads).isZero();
        assertThat(dataset.namespaceReads).isOne();
        assertThat(dataset.facetReads).isOne();
        assertThat(source.reads).isZero();
    }

    @Test
    void emptyNamespaceAndFacetsAreValidRawValues() {
        final Dataset dataset = new Dataset("short", "", Collections.emptyMap());
        final Source source = source();
        assertResult(
                resolve(new Provider(new Vertex(dataset)), source, CONTINUOUS_UNBOUNDED),
                "",
                Collections.emptyMap(),
                BOUNDED);
        assertThat(source.reads).isZero();
    }

    @ParameterizedTest
    @EnumSource(Fault.class)
    void invalidRawDatasetFallsBackToWholeSourceDataset(Fault fault) {
        final Fixture fixture = new Fixture(fault);
        final Source source = source();
        assertResult(
                resolve(fixture.raw, source, CONTINUOUS_UNBOUNDED),
                "source://dim",
                SOURCE_FACETS,
                BOUNDED);
        fixture.assertReads();
        assertThat(source.reads).isOne();
        assertThat(source.vertex.datasetReads).isOne();
        assertThat(source.vertex.boundReads).isOne();
    }

    @ParameterizedTest
    @EnumSource(Fault.class)
    void invalidRawAndSourceDatasetsKeepLogicalFallback(Fault fault) {
        final Fixture fixture = new Fixture(fault);
        final Source source = source();
        source.vertex.datasets = () -> null;
        source.vertex.bound = () -> CONTINUOUS_UNBOUNDED;
        final Boundedness expected =
                fault == Fault.NULL_VERTEX || fault == Fault.VERTEX_FAILURE
                        ? CONTINUOUS_UNBOUNDED
                        : BOUNDED;
        assertResult(resolve(fixture.raw, source, BOUNDED), "", Collections.emptyMap(), expected);
        fixture.assertReads();
        assertThat(source.reads).isOne();
    }

    @ParameterizedTest
    @EnumSource(Fault.class)
    void invalidRawWithoutSourceKeepsKnownRawBound(Fault fault) {
        final Fixture fixture = new Fixture(fault);
        final Boundedness expected =
                fault == Fault.NULL_VERTEX || fault == Fault.VERTEX_FAILURE
                        ? CONTINUOUS_UNBOUNDED
                        : BOUNDED;
        assertResult(
                resolve(fixture.raw, null, CONTINUOUS_UNBOUNDED),
                "",
                Collections.emptyMap(),
                expected);
        fixture.assertReads();
    }

    @Test
    void missingProviderUsesSource() {
        final Source source = source();
        assertResult(
                resolve(new Object(), source, CONTINUOUS_UNBOUNDED),
                "source://dim",
                SOURCE_FACETS,
                BOUNDED);
        assertThat(source.reads).isOne();
    }

    @ParameterizedTest
    @EnumSource(Boundedness.class)
    void unknownMetadataUsesNodeFallbackWithoutCreatingRuntimeProviders(Boundedness fallback) {
        final Source source = source();
        source.vertex.datasets = Collections::emptyList;
        source.vertex.bound = () -> null;
        assertResult(resolve(null, source, fallback), "", Collections.emptyMap(), fallback);
        assertThat(source.reads).isOne();
        assertThat(source.scanReads).isZero();
        assertThat(source.lookupReads).isZero();
        assertResult(resolve(new Object(), null, fallback), "", Collections.emptyMap(), fallback);
    }

    @ParameterizedTest
    @EnumSource(Boundedness.class)
    void sourceWithoutMetadataProviderUsesFallbackAndNeverCreatesRuntime(Boundedness fallback) {
        final NoMetadataSource source = new NoMetadataSource();
        assertResult(resolve(null, source, fallback), "", Collections.emptyMap(), fallback);
        assertThat(source.scanReads).isZero();
        assertThat(source.lookupReads).isZero();
    }

    @ParameterizedTest
    @EnumSource(UnknownBound.class)
    void validRawDatasetSurvivesUnknownBoundAndUsesSourceBound(UnknownBound unknown) {
        final Dataset dataset = rawDataset();
        final Vertex vertex = new Vertex(dataset);
        final Provider raw = new Provider(vertex);
        unknown.apply(raw, vertex);
        final Source source = source();
        source.vertex.bound = () -> CONTINUOUS_UNBOUNDED;
        assertResult(resolve(raw, source, BOUNDED), "raw://dim", RAW_FACETS, CONTINUOUS_UNBOUNDED);
        assertThat(raw.reads).isOne();
        assertThat(vertex.datasetReads).isOne();
        assertThat(vertex.boundReads).isEqualTo(unknown == UnknownBound.PLAIN_VERTEX ? 0 : 1);
        assertThat(source.reads).isOne();
        assertThat(dataset.namespaceReads).isOne();
        assertThat(dataset.facetReads).isOne();
    }

    @ParameterizedTest
    @EnumSource(UnknownBound.class)
    void bothUnknownBoundsUseFallbackWithoutLosingRawDataset(UnknownBound unknown) {
        for (Boundedness fallback : Boundedness.values()) {
            final Vertex vertex = new Vertex(rawDataset());
            final Provider raw = new Provider(vertex);
            unknown.apply(raw, vertex);
            final Source source = source();
            source.vertex.bound =
                    () -> {
                        throw new IllegalStateException("optional bound");
                    };
            assertResult(resolve(raw, source, fallback), "raw://dim", RAW_FACETS, fallback);
            assertThat(raw.reads).isOne();
            assertThat(source.reads).isOne();
        }
    }

    @Test
    void sourceBoundFailureDoesNotDiscardItsDataset() {
        final Source source = source();
        source.vertex.bound =
                () -> {
                    throw new IllegalStateException("optional bound");
                };
        assertResult(
                resolve(null, source, CONTINUOUS_UNBOUNDED),
                "source://dim",
                SOURCE_FACETS,
                CONTINUOUS_UNBOUNDED);
        assertThat(source.vertex.boundReads).isOne();
        assertThat(source.vertex.datasetReads).isOne();
    }

    @Test
    void namespaceFailurePreservesRawBoundAgainstConflictingSource() {
        final Dataset dataset = rawDataset();
        dataset.namespace =
                () -> {
                    throw new IllegalStateException("optional namespace");
                };
        final Source source = source();
        source.vertex.bound = () -> CONTINUOUS_UNBOUNDED;
        assertResult(
                resolve(new Provider(new Vertex(dataset)), source, CONTINUOUS_UNBOUNDED),
                "source://dim",
                SOURCE_FACETS,
                BOUNDED);
        assertThat(dataset.facetReads).isZero();
    }

    @ParameterizedTest
    @EnumSource(Boundedness.class)
    void explicitRawBoundWinsInBothNodeContexts(Boundedness rawBound) {
        for (Boundedness fallback : Boundedness.values()) {
            final Vertex vertex = new Vertex(rawDataset());
            vertex.bound = () -> rawBound;
            final Source source = source();
            assertResult(
                    resolve(new Provider(vertex), source, fallback),
                    "raw://dim",
                    RAW_FACETS,
                    rawBound);
            assertThat(source.reads).isZero();
        }
    }

    @Test
    void multipleDatasetsSelectFirstFullLogicalNameOnly() {
        final Dataset shortName = rawDataset();
        final Dataset firstMatch = new Dataset(IDENTIFIER.asSummaryString(), "first", RAW_FACETS);
        final Dataset laterMatch =
                new Dataset(IDENTIFIER.asSummaryString(), "later", SOURCE_FACETS);
        final Vertex vertex = new Vertex(shortName);
        vertex.datasets = () -> Arrays.asList(shortName, firstMatch, laterMatch);
        final Source source = source();
        assertResult(resolve(new Provider(vertex), source, BOUNDED), "first", RAW_FACETS, BOUNDED);
        assertThat(vertex.datasetReads).isOne();
        assertThat(shortName.nameReads).isOne();
        assertThat(shortName.namespaceReads).isZero();
        assertThat(shortName.facetReads).isZero();
        assertThat(firstMatch.nameReads).isOne();
        assertThat(firstMatch.namespaceReads).isOne();
        assertThat(firstMatch.facetReads).isOne();
        assertThat(laterMatch.nameReads).isZero();
        assertThat(laterMatch.namespaceReads).isZero();
        assertThat(laterMatch.facetReads).isZero();
        assertThat(source.reads).isZero();
    }

    @Test
    void originalListsMapsAndDatasetChangesCannotAlterResolvedSnapshot() {
        final Map<String, LineageDatasetFacet> facets = new HashMap<>(RAW_FACETS);
        final Dataset dataset = new Dataset("short", "raw://dim", facets);
        final List<LineageDataset> datasets = new ArrayList<>(Collections.singletonList(dataset));
        final Vertex vertex = new Vertex(dataset);
        vertex.datasets = () -> datasets;
        final TableSourceLineageVertex result = resolve(new Provider(vertex), null, BOUNDED);
        datasets.clear();
        facets.clear();
        dataset.namespace = () -> "changed";
        dataset.facets = () -> SOURCE_FACETS;
        assertResult(result, "raw://dim", RAW_FACETS, BOUNDED);
        assertResult(result, "raw://dim", RAW_FACETS, BOUNDED);
        assertThat(vertex.datasetReads).isOne();
        assertThat(dataset.nameReads).isZero();
        assertThat(dataset.namespaceReads).isOne();
        assertThat(dataset.facetReads).isOne();
        assertThat(result.datasets().get(0).facets().get("raw")).isSameAs(RAW_FACET);
    }

    @Test
    void listIsCopiedBeforeSelectorReadsDatasetNames() {
        final List<LineageDataset> datasets = new ArrayList<>();
        final Dataset first = rawDataset();
        first.name =
                () -> {
                    datasets.clear();
                    return "unrelated";
                };
        final Dataset match = new Dataset(IDENTIFIER.asSummaryString(), "match", RAW_FACETS);
        datasets.add(first);
        datasets.add(match);
        final Vertex vertex = new Vertex(first);
        vertex.datasets = () -> datasets;
        assertResult(
                resolve(new Provider(vertex), null, CONTINUOUS_UNBOUNDED),
                "match",
                RAW_FACETS,
                BOUNDED);
        assertThat(datasets).isEmpty();
        assertThat(vertex.datasetReads).isOne();
    }

    @Test
    void sameProviderIdentityIsReadOnceWhenSourceWouldOtherwiseBeNeeded() {
        final Source shared = source();
        shared.vertex.bound = () -> null;
        assertResult(
                resolve(shared, shared, CONTINUOUS_UNBOUNDED),
                "source://dim",
                SOURCE_FACETS,
                CONTINUOUS_UNBOUNDED);
        assertThat(shared.reads).isOne();
        assertThat(shared.vertex.datasetReads).isOne();
        assertThat(shared.vertex.boundReads).isOne();
        assertThat(shared.dataset.namespaceReads).isOne();
        assertThat(shared.dataset.facetReads).isOne();
    }

    @Test
    void failedSameProviderIsNotRetried() {
        final Source shared = source();
        shared.value =
                () -> {
                    throw new IllegalStateException("optional vertex");
                };
        assertResult(resolve(shared, shared, BOUNDED), "", Collections.emptyMap(), BOUNDED);
        assertThat(shared.reads).isOne();
        assertThat(shared.vertex.datasetReads).isZero();
        assertThat(shared.vertex.boundReads).isZero();
    }

    @Test
    void equalButDistinctProvidersAreNotConflated() {
        final Source raw = source();
        final Source source = source();
        raw.vertex.datasets = Collections::emptyList;
        raw.vertex.bound = () -> null;
        assertThat(raw).isEqualTo(source);
        assertThat(raw).isNotSameAs(source);
        assertResult(
                resolve(raw, source, CONTINUOUS_UNBOUNDED), "source://dim", SOURCE_FACETS, BOUNDED);
        assertThat(raw.reads).isOne();
        assertThat(source.reads).isOne();
    }

    @Test
    void logicalCatalogSchemaTableAndObjectPathComeFromCrt() {
        final ResolvedSchema schema = ResolvedSchema.of(Column.physical("id", DataTypes.INT()));
        final CatalogTable catalogTable =
                CatalogTable.newBuilder()
                        .schema(Schema.newBuilder().fromResolvedSchema(schema).build())
                        .options(Collections.emptyMap())
                        .build();
        final GenericInMemoryCatalog catalog = new GenericInMemoryCatalog("cat", "db");
        final ContextResolvedTable table =
                ContextResolvedTable.permanent(
                        IDENTIFIER, catalog, new ResolvedCatalogTable(catalogTable, schema));
        final TableSourceLineageVertex result =
                LookupTableLineageResolver.resolve(
                                table, new Provider(new Vertex(rawDataset())), null, BOUNDED)
                        .get();
        assertResult(result, "raw://dim", RAW_FACETS, BOUNDED);
        final TableLineageDataset dataset = (TableLineageDataset) result.datasets().get(0);
        assertThat(dataset.table()).isSameAs(catalogTable);
        assertThat(dataset.table().getUnresolvedSchema())
                .isSameAs(catalogTable.getUnresolvedSchema());
        assertThat(dataset.objectPath()).isEqualTo(IDENTIFIER.toObjectPath());
        assertThat(dataset.catalogContext().getCatalogName()).isEqualTo("cat");
        assertThat(dataset.catalogContext().getClazz()).isEqualTo(catalog.getClass());
    }

    @Test
    void nullCrtSkipsAllCandidateReads() {
        final Provider raw = new Provider(new Vertex(rawDataset()));
        final Source source = source();
        assertThat(LookupTableLineageResolver.resolve(null, raw, source, BOUNDED)).isEmpty();
        assertThat(raw.reads).isZero();
        assertThat(source.reads).isZero();
    }

    @ParameterizedTest
    @MethodSource("crtFailures")
    void finiteCrtConstructionFailuresSkipWithoutRetryingSource(RuntimeException failure) {
        final FailingResolvedTable resolvedTable = new FailingResolvedTable(failure);
        final ContextResolvedTable table =
                ContextResolvedTable.temporary(IDENTIFIER, resolvedTable);
        final Provider raw = new Provider(new Vertex(rawDataset()));
        final Source source = source();
        assertThat(resolvedTable.originReads).isZero();
        assertThat(LookupTableLineageResolver.resolve(table, raw, source, BOUNDED)).isEmpty();
        assertThat(resolvedTable.originReads).isOne();
        assertThat(raw.reads).isOne();
        assertThat(source.reads).isZero();
    }

    @Test
    void unrelatedCrtRuntimeFailuresPropagate() {
        final RuntimeException failure = new NullPointerException("CRT failure");
        final FailingResolvedTable resolvedTable = new FailingResolvedTable(failure);
        final ContextResolvedTable table =
                ContextResolvedTable.temporary(IDENTIFIER, resolvedTable);
        final Provider raw = new Provider(new Vertex(rawDataset()));
        final Source source = source();
        assertThatThrownBy(() -> LookupTableLineageResolver.resolve(table, raw, source, BOUNDED))
                .isSameAs(failure);
        assertThat(resolvedTable.originReads).isOne();
        assertThat(raw.reads).isOne();
        assertThat(source.reads).isZero();
    }

    @ParameterizedTest
    @EnumSource(ErrorSite.class)
    void metadataErrorsPropagate(ErrorSite site) {
        final AssertionError failure = new AssertionError("metadata error");
        final Dataset dataset = rawDataset();
        final Vertex vertex = new Vertex(dataset);
        final Provider raw = new Provider(vertex);
        site.apply(raw, vertex, dataset, failure);
        final Source source = source();
        assertThatThrownBy(() -> resolve(raw, source, BOUNDED)).isSameAs(failure);
        assertThat(raw.reads).isOne();
        assertThat(source.reads).isZero();
    }

    @Test
    void crtConstructionErrorsPropagate() {
        final AssertionError failure = new AssertionError("CRT error");
        final FailingResolvedTable resolvedTable = new FailingResolvedTable(failure);
        final ContextResolvedTable table =
                ContextResolvedTable.temporary(IDENTIFIER, resolvedTable);
        final Provider raw = new Provider(new Vertex(rawDataset()));
        final Source source = source();
        assertThatThrownBy(() -> LookupTableLineageResolver.resolve(table, raw, source, BOUNDED))
                .isSameAs(failure);
        assertThat(resolvedTable.originReads).isOne();
        assertThat(raw.reads).isOne();
        assertThat(source.reads).isZero();
    }

    @ParameterizedTest
    @MethodSource("catalogFactoryFailures")
    void catalogFactoryIsOnlyAccessedAfterResolution(Throwable failure) {
        final FailingFactoryCatalog catalog = new FailingFactoryCatalog(failure);
        final ContextResolvedTable table =
                ContextResolvedTable.permanent(IDENTIFIER, catalog, table().getResolvedTable());
        final Provider raw = new Provider(new Vertex(rawDataset()));
        final Source source = source();
        final TableSourceLineageVertex result =
                LookupTableLineageResolver.resolve(table, raw, source, BOUNDED).get();
        assertResult(result, "raw://dim", RAW_FACETS, BOUNDED);
        final TableLineageDataset dataset = (TableLineageDataset) result.datasets().get(0);
        assertThat(dataset.catalogContext().getCatalogName()).isEqualTo("cat");
        assertThat(catalog.factoryReads).isZero();
        // CatalogContext stores the catalog; factory discovery is lazy, outside resolve().
        assertThatThrownBy(() -> dataset.catalogContext().getFactoryIdentifier()).isSameAs(failure);
        assertThat(catalog.factoryReads).isOne();
        assertThat(raw.reads).isOne();
        assertThat(source.reads).isZero();
    }

    private static Stream<Throwable> catalogFactoryFailures() {
        return Stream.of(
                new UnsupportedOperationException("catalog factory"),
                new IllegalArgumentException("catalog factory"),
                new IllegalStateException("catalog factory"),
                new NullPointerException("catalog factory"),
                new AssertionError("catalog factory"));
    }

    private static Stream<RuntimeException> crtFailures() {
        return Stream.of(
                new UnsupportedOperationException("CRT"),
                new IllegalArgumentException("CRT"),
                new IllegalStateException("CRT"));
    }

    private static TableSourceLineageVertex resolve(
            Object raw, DynamicTableSource source, Boundedness fallback) {
        return LookupTableLineageResolver.resolve(table(), raw, source, fallback).get();
    }

    private static ContextResolvedTable table() {
        final ResolvedSchema schema = ResolvedSchema.of(Column.physical("id", DataTypes.INT()));
        return ContextResolvedTable.temporary(
                IDENTIFIER,
                new ResolvedCatalogTable(
                        CatalogTable.newBuilder()
                                .schema(Schema.newBuilder().fromResolvedSchema(schema).build())
                                .options(Collections.emptyMap())
                                .build(),
                        schema));
    }

    private static void assertResult(
            TableSourceLineageVertex result,
            String namespace,
            Map<String, LineageDatasetFacet> facets,
            Boundedness boundedness) {
        assertThat(result).isInstanceOf(TableSourceLineageVertexImpl.class);
        assertThat(result.boundedness()).isEqualTo(boundedness);
        assertThat(result.datasets()).hasSize(1);
        final LineageDataset dataset = result.datasets().get(0);
        assertThat(dataset).isInstanceOf(TableLineageDatasetImpl.class);
        assertThat(dataset.name()).isEqualTo(IDENTIFIER.asSummaryString());
        assertThat(dataset.namespace()).isEqualTo(namespace);
        assertThat(dataset.facets()).containsExactlyInAnyOrderEntriesOf(facets);
    }

    private static Dataset rawDataset() {
        return new Dataset("Dim", "raw://dim", RAW_FACETS);
    }

    private static Source source() {
        return new Source(new Dataset("Dim", "source://dim", SOURCE_FACETS));
    }

    /** Exercises CRT.getTable() through its real resolved-table delegation. */
    private static final class FailingResolvedTable
            implements ResolvedCatalogBaseTable<CatalogTable> {
        private final ResolvedCatalogTable delegate = table().getResolvedTable();
        private final Throwable failure;
        private int originReads;

        private FailingResolvedTable(Throwable failure) {
            this.failure = failure;
        }

        @Override
        public CatalogTable getOrigin() {
            originReads++;
            throwFailure(failure);
            throw new AssertionError("unreachable");
        }

        @Override
        public ResolvedSchema getResolvedSchema() {
            return delegate.getResolvedSchema();
        }

        @Override
        public TableKind getTableKind() {
            return delegate.getTableKind();
        }

        @Override
        public Schema getUnresolvedSchema() {
            return delegate.getUnresolvedSchema();
        }

        @Override
        public Map<String, String> getOptions() {
            return delegate.getOptions();
        }

        @Override
        public String getComment() {
            return delegate.getComment();
        }

        @Override
        public CatalogBaseTable copy() {
            return new FailingResolvedTable(failure);
        }

        @Override
        public Optional<String> getDescription() {
            return delegate.getDescription();
        }

        @Override
        public Optional<String> getDetailedDescription() {
            return delegate.getDetailedDescription();
        }
    }

    private static final class FailingFactoryCatalog extends GenericInMemoryCatalog {
        private final Throwable failure;
        private int factoryReads;

        private FailingFactoryCatalog(Throwable failure) {
            super("cat", "db");
            this.failure = failure;
        }

        @Override
        public Optional<Factory> getFactory() {
            factoryReads++;
            throwFailure(failure);
            throw new AssertionError("unreachable");
        }
    }

    private static class Provider implements LineageVertexProvider {
        Supplier<LineageVertex> value;
        int reads;

        Provider(LineageVertex vertex) {
            value = () -> vertex;
        }

        @Override
        public LineageVertex getLineageVertex() {
            reads++;
            return value.get();
        }
    }

    private static final class Source extends Provider
            implements ScanTableSource, LookupTableSource {
        private final Dataset dataset;
        private final Vertex vertex;
        private int scanReads;
        private int lookupReads;

        Source(Dataset dataset) {
            super(new Vertex(dataset));
            this.dataset = dataset;
            this.vertex = (Vertex) value.get();
        }

        @Override
        public ChangelogMode getChangelogMode() {
            throw new AssertionError("No changelog inspection for metadata");
        }

        @Override
        public ScanRuntimeProvider getScanRuntimeProvider(ScanContext context) {
            scanReads++;
            // A bounded full-cache snapshot is not evidence for lookup boundedness.
            return () -> true;
        }

        @Override
        public LookupRuntimeProvider getLookupRuntimeProvider(LookupContext context) {
            lookupReads++;
            throw new AssertionError("No lookup provider creation for metadata");
        }

        @Override
        public DynamicTableSource copy() {
            throw new AssertionError("No source copying for metadata");
        }

        @Override
        public String asSummaryString() {
            throw new AssertionError("No source summary inspection for metadata");
        }

        @Override
        public boolean equals(Object other) {
            return other instanceof Source;
        }

        @Override
        public int hashCode() {
            return 1;
        }
    }

    private static final class NoMetadataSource implements ScanTableSource, LookupTableSource {
        private int scanReads;
        private int lookupReads;

        @Override
        public ChangelogMode getChangelogMode() {
            throw new AssertionError("No changelog inspection for metadata");
        }

        @Override
        public ScanRuntimeProvider getScanRuntimeProvider(ScanContext context) {
            scanReads++;
            return () -> true;
        }

        @Override
        public LookupRuntimeProvider getLookupRuntimeProvider(LookupContext context) {
            lookupReads++;
            throw new AssertionError("No lookup runtime creation for metadata");
        }

        @Override
        public DynamicTableSource copy() {
            throw new AssertionError("No source copying for metadata");
        }

        @Override
        public String asSummaryString() {
            throw new AssertionError("No summary inspection for metadata");
        }
    }

    private static final class Vertex implements SourceLineageVertex {
        private Supplier<List<LineageDataset>> datasets;
        private Supplier<Boundedness> bound = () -> BOUNDED;
        private int datasetReads;
        private int boundReads;

        Vertex(Dataset dataset) {
            datasets = () -> Collections.singletonList(dataset);
        }

        @Override
        public List<LineageDataset> datasets() {
            datasetReads++;
            return datasets.get();
        }

        @Override
        public Boundedness boundedness() {
            boundReads++;
            return bound.get();
        }
    }

    private static final class Dataset implements LineageDataset {
        private Supplier<String> name;
        private Supplier<String> namespace;
        private Supplier<Map<String, LineageDatasetFacet>> facets;
        private int nameReads;
        private int namespaceReads;
        private int facetReads;

        Dataset(String name, String namespace, Map<String, LineageDatasetFacet> facets) {
            this.name = () -> name;
            this.namespace = () -> namespace;
            this.facets = () -> facets;
        }

        @Override
        public String name() {
            nameReads++;
            return name.get();
        }

        @Override
        public String namespace() {
            namespaceReads++;
            return namespace.get();
        }

        @Override
        public Map<String, LineageDatasetFacet> facets() {
            facetReads++;
            return facets.get();
        }
    }

    private enum Fault {
        NULL_VERTEX,
        VERTEX_FAILURE,
        NULL_LIST,
        EMPTY_LIST,
        LIST_FAILURE,
        LIST_COPY_FAILURE,
        NO_MATCH,
        NAME_FAILURE,
        NULL_NAMESPACE,
        NAMESPACE_FAILURE,
        NULL_FACETS,
        FACETS_FAILURE,
        FACETS_COPY_FAILURE
    }

    private static final class Fixture {
        private final Dataset dataset = rawDataset();
        private final Vertex vertex = new Vertex(dataset);
        private final Provider raw = new Provider(vertex);
        private final Fault fault;

        Fixture(Fault fault) {
            this.fault = fault;
            switch (fault) {
                case NULL_VERTEX:
                    raw.value = () -> null;
                    break;
                case VERTEX_FAILURE:
                    raw.value =
                            () -> {
                                throw new IllegalStateException("optional vertex");
                            };
                    break;
                case NULL_LIST:
                    vertex.datasets = () -> null;
                    break;
                case EMPTY_LIST:
                    vertex.datasets = Collections::emptyList;
                    break;
                case LIST_FAILURE:
                    vertex.datasets =
                            () -> {
                                throw new IllegalStateException("optional list");
                            };
                    break;
                case LIST_COPY_FAILURE:
                    vertex.datasets = () -> failingList(new IllegalStateException("list copy"));
                    break;
                case NO_MATCH:
                    vertex.datasets = () -> Arrays.asList(dataset, rawDataset());
                    break;
                case NAME_FAILURE:
                    vertex.datasets = () -> Arrays.asList(dataset, rawDataset());
                    dataset.name =
                            () -> {
                                throw new IllegalStateException("optional name");
                            };
                    break;
                case NULL_NAMESPACE:
                    dataset.namespace = () -> null;
                    break;
                case NAMESPACE_FAILURE:
                    dataset.namespace =
                            () -> {
                                throw new IllegalStateException("optional namespace");
                            };
                    break;
                case NULL_FACETS:
                    dataset.facets = () -> null;
                    break;
                case FACETS_FAILURE:
                    dataset.facets =
                            () -> {
                                throw new IllegalStateException("optional facets");
                            };
                    break;
                case FACETS_COPY_FAILURE:
                    dataset.facets = () -> failingMap(new IllegalStateException("facets copy"));
                    break;
                default:
                    throw new AssertionError(fault);
            }
        }

        void assertReads() {
            assertThat(raw.reads).isOne();
            final boolean noVertex = fault == Fault.NULL_VERTEX || fault == Fault.VERTEX_FAILURE;
            assertThat(vertex.datasetReads).isEqualTo(noVertex ? 0 : 1);
            assertThat(vertex.boundReads).isEqualTo(noVertex ? 0 : 1);
            final boolean selected =
                    fault == Fault.NULL_NAMESPACE
                            || fault == Fault.NAMESPACE_FAILURE
                            || fault == Fault.NULL_FACETS
                            || fault == Fault.FACETS_FAILURE
                            || fault == Fault.FACETS_COPY_FAILURE;
            assertThat(dataset.namespaceReads).isEqualTo(selected ? 1 : 0);
            final boolean facetsRead =
                    fault == Fault.NULL_FACETS
                            || fault == Fault.FACETS_FAILURE
                            || fault == Fault.FACETS_COPY_FAILURE;
            assertThat(dataset.facetReads).isEqualTo(facetsRead ? 1 : 0);
            assertThat(dataset.nameReads)
                    .isEqualTo(fault == Fault.NO_MATCH || fault == Fault.NAME_FAILURE ? 1 : 0);
        }
    }

    private enum UnknownBound {
        NULL_BOUND,
        BOUND_FAILURE,
        PLAIN_VERTEX;

        void apply(Provider provider, Vertex vertex) {
            switch (this) {
                case NULL_BOUND:
                    vertex.bound = () -> null;
                    break;
                case BOUND_FAILURE:
                    vertex.bound =
                            () -> {
                                throw new IllegalStateException("optional bound");
                            };
                    break;
                case PLAIN_VERTEX:
                    provider.value = () -> (LineageVertex) vertex::datasets;
                    break;
                default:
                    throw new AssertionError(this);
            }
        }
    }

    private enum ErrorSite {
        PROVIDER,
        DATASETS,
        LIST_COPY,
        NAME,
        NAMESPACE,
        FACETS,
        FACETS_COPY,
        BOUND;

        void apply(Provider raw, Vertex vertex, Dataset dataset, AssertionError failure) {
            switch (this) {
                case PROVIDER:
                    raw.value =
                            () -> {
                                throw failure;
                            };
                    break;
                case DATASETS:
                    vertex.datasets =
                            () -> {
                                throw failure;
                            };
                    break;
                case LIST_COPY:
                    vertex.datasets = () -> failingList(failure);
                    break;
                case NAME:
                    vertex.datasets = () -> Arrays.asList(dataset, rawDataset());
                    dataset.name =
                            () -> {
                                throw failure;
                            };
                    break;
                case NAMESPACE:
                    dataset.namespace =
                            () -> {
                                throw failure;
                            };
                    break;
                case FACETS:
                    dataset.facets =
                            () -> {
                                throw failure;
                            };
                    break;
                case FACETS_COPY:
                    dataset.facets = () -> failingMap(failure);
                    break;
                case BOUND:
                    vertex.bound =
                            () -> {
                                throw failure;
                            };
                    break;
                default:
                    throw new AssertionError(this);
            }
        }
    }

    private static List<LineageDataset> failingList(Throwable failure) {
        return new AbstractList<LineageDataset>() {
            @Override
            public LineageDataset get(int index) {
                throwFailure(failure);
                throw new AssertionError("unreachable");
            }

            @Override
            public int size() {
                return 1;
            }
        };
    }

    private static Map<String, LineageDatasetFacet> failingMap(Throwable failure) {
        return new AbstractMap<String, LineageDatasetFacet>() {
            @Override
            public Set<Entry<String, LineageDatasetFacet>> entrySet() {
                throwFailure(failure);
                throw new AssertionError("unreachable");
            }
        };
    }

    private static void throwFailure(Throwable failure) {
        if (failure instanceof Error) {
            throw (Error) failure;
        }
        throw (RuntimeException) failure;
    }
}
