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

import org.apache.flink.streaming.api.lineage.LineageDataset;
import org.apache.flink.streaming.api.lineage.LineageDatasetFacet;
import org.apache.flink.streaming.api.lineage.LineageVertex;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.catalog.Catalog;
import org.apache.flink.table.catalog.CatalogTable;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ContextResolvedTable;
import org.apache.flink.table.catalog.GenericInMemoryCatalog;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.catalog.ResolvedCatalogTable;
import org.apache.flink.table.catalog.ResolvedSchema;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.apache.flink.table.planner.lineage.TableLineageUtils.createTableLineageDataset;
import static org.apache.flink.table.planner.lineage.TableLineageUtils.findLineageDataset;
import static org.apache.flink.table.utils.CatalogManagerMocks.DEFAULT_CATALOG;
import static org.assertj.core.api.Assertions.assertThat;

/** Test for {@link TableLineageUtils}. */
class TableLineageUtilsTest {

    private static final Catalog CATALOG = new GenericInMemoryCatalog(DEFAULT_CATALOG, "db1");
    private static final ResolvedSchema CATALOG_TABLE_RESOLVED_SCHEMA =
            new ResolvedSchema(
                    Arrays.asList(
                            Column.physical("a", DataTypes.STRING()),
                            Column.physical("b", DataTypes.INT()),
                            Column.physical("c", DataTypes.BOOLEAN())),
                    Collections.emptyList(),
                    null,
                    Collections.emptyList(),
                    null);
    private static final Schema CATALOG_TABLE_SCHEMA =
            Schema.newBuilder().fromResolvedSchema(CATALOG_TABLE_RESOLVED_SCHEMA).build();
    private static final Map<String, String> TABLE_OPTIONS = new HashMap<>();

    static {
        TABLE_OPTIONS.put("a", "1");
        TABLE_OPTIONS.put("b", "10");
        TABLE_OPTIONS.put("d", "4");
    }

    @Test
    void testCreateTableLineageDatasetWithCatalog() {
        final ObjectIdentifier objectIdentifier =
                ObjectIdentifier.of(DEFAULT_CATALOG, "my_db", "my_permanent_table");
        final ContextResolvedTable resolvedTable =
                ContextResolvedTable.permanent(
                        objectIdentifier,
                        CATALOG,
                        new ResolvedCatalogTable(
                                CatalogTable.newBuilder()
                                        .schema(CATALOG_TABLE_SCHEMA)
                                        .comment("my table")
                                        .partitionKeys(Collections.emptyList())
                                        .options(TABLE_OPTIONS)
                                        .build(),
                                CATALOG_TABLE_RESOLVED_SCHEMA));

        LineageDataset lineageDataset = createTableLineageDataset(resolvedTable, Optional.empty());
        assertThat(lineageDataset).isInstanceOf(TableLineageDatasetImpl.class);

        TableLineageDatasetImpl tableLineageDataset = (TableLineageDatasetImpl) lineageDataset;
        assertThat(tableLineageDataset.catalogContext().getCatalogName())
                .isEqualTo(DEFAULT_CATALOG);
        assertThat(tableLineageDataset.name()).isEqualTo(objectIdentifier.asSummaryString());
    }

    @Test
    void testCreateTableLineageDatasetWithoutCatalog() {
        final ObjectIdentifier objectIdentifier =
                ObjectIdentifier.of("default_cat", "default_db", "my_temporary_table");
        final ContextResolvedTable resolvedTable =
                ContextResolvedTable.temporary(
                        objectIdentifier,
                        new ResolvedCatalogTable(
                                CatalogTable.newBuilder()
                                        .schema(CATALOG_TABLE_SCHEMA)
                                        .comment("my table")
                                        .partitionKeys(Collections.emptyList())
                                        .options(TABLE_OPTIONS)
                                        .build(),
                                CATALOG_TABLE_RESOLVED_SCHEMA));

        LineageDataset lineageDataset = createTableLineageDataset(resolvedTable, Optional.empty());
        assertThat(lineageDataset).isInstanceOf(TableLineageDatasetImpl.class);

        TableLineageDatasetImpl tableLineageDataset = (TableLineageDatasetImpl) lineageDataset;
        assertThat(tableLineageDataset.catalogContext().getCatalogName()).isEmpty();
        assertThat(tableLineageDataset.name()).isEqualTo(objectIdentifier.asSummaryString());
    }

    @Test
    void testSharedSelectorWithoutVertexOrDatasets() {
        assertThat(findLineageDataset("cat.db.Dim", Optional.empty())).isEmpty();
        final LineageVertex empty = Collections::emptyList;
        assertThat(findLineageDataset("cat.db.Dim", Optional.of(empty))).isEmpty();
    }

    @Test
    void testSharedSelectorAcceptsSingleShortNameWithoutReadingName() {
        final LineageDataset dataset =
                new LineageDataset() {
                    @Override
                    public String name() {
                        throw new AssertionError(
                                "A single dataset must not require a matching name");
                    }

                    @Override
                    public String namespace() {
                        return "single://dim";
                    }

                    @Override
                    public Map<String, LineageDatasetFacet> facets() {
                        return Collections.emptyMap();
                    }
                };
        final LineageVertex vertex = () -> Collections.singletonList(dataset);
        assertThat(findLineageDataset("cat.db.Dim", Optional.of(vertex))).containsSame(dataset);
    }

    @Test
    void testSharedSelectorReturnsFirstFullNameMatch() {
        final LineageDataset shortName = dataset("Dim", "short");
        final LineageDataset first = dataset("cat.db.Dim", "first");
        final LineageDataset second = dataset("cat.db.Dim", "second");
        final LineageVertex vertex = () -> Arrays.asList(shortName, first, second);
        assertThat(findLineageDataset("cat.db.Dim", Optional.of(vertex))).containsSame(first);
    }

    @Test
    void testSharedSelectorRejectsMultipleUnmatchedShortNames() {
        final LineageVertex vertex =
                () -> Arrays.asList(dataset("Dim", "short"), dataset("other.db.Dim", "other"));
        assertThat(findLineageDataset("cat.db.Dim", Optional.of(vertex))).isEmpty();
    }

    @Test
    void testExistingCreateTableLineageDatasetUsesSameSelector() {
        final ObjectIdentifier identifier = ObjectIdentifier.of("cat", "db", "Dim");
        final ContextResolvedTable table =
                ContextResolvedTable.temporary(
                        identifier,
                        new ResolvedCatalogTable(
                                CatalogTable.newBuilder()
                                        .schema(CATALOG_TABLE_SCHEMA)
                                        .options(TABLE_OPTIONS)
                                        .build(),
                                CATALOG_TABLE_RESOLVED_SCHEMA));
        final LineageDataset shortName = dataset("Dim", "short://dim");
        final LineageDataset first = dataset(identifier.asSummaryString(), "first://dim");
        final LineageDataset second = dataset(identifier.asSummaryString(), "second://dim");
        final List<List<LineageDataset>> candidates =
                Arrays.asList(
                        Collections.singletonList(shortName),
                                Arrays.asList(shortName, first, second),
                        Arrays.asList(shortName, dataset("other.db.Dim", "other")),
                                Collections.emptyList());
        for (List<LineageDataset> datasets : candidates) {
            final LineageVertex vertex = () -> datasets;
            final Optional<LineageDataset> selected =
                    findLineageDataset(identifier.asSummaryString(), Optional.of(vertex));
            final TableLineageDataset actual =
                    (TableLineageDataset) createTableLineageDataset(table, Optional.of(vertex));
            assertThat(actual.name()).isEqualTo(identifier.asSummaryString());
            assertThat(actual.namespace())
                    .isEqualTo(selected.map(LineageDataset::namespace).orElse(""));
            assertThat(actual.facets())
                    .containsExactlyInAnyOrderEntriesOf(
                            selected.map(LineageDataset::facets).orElse(Collections.emptyMap()));
            assertThat(actual.table()).isSameAs(table.getTable());
            assertThat(actual.objectPath()).isEqualTo(identifier.toObjectPath());
            assertThat(actual.catalogContext().getCatalogName()).isEmpty();
        }
    }

    private static LineageDataset dataset(String name, String namespace) {
        final Map<String, LineageDatasetFacet> facets =
                Collections.singletonMap("storage", () -> "storage");
        return new LineageDataset() {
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
        };
    }
}
