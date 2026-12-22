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

package org.apache.flink.table.api.internal.materializedtable;

import org.apache.flink.annotation.Internal;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.Schema.UnresolvedColumn;
import org.apache.flink.table.catalog.CatalogManager;
import org.apache.flink.table.catalog.CatalogMaterializedTable.LogicalRefreshMode;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.DataTypeFactory;
import org.apache.flink.table.catalog.IntervalFreshness;
import org.apache.flink.table.catalog.ResolvedCatalogMaterializedTable;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.catalog.StartMode;
import org.apache.flink.table.catalog.TableDistribution;
import org.apache.flink.table.operations.QueryOperation;
import org.apache.flink.table.operations.materializedtable.MaterializedTableMergeContext;

import javax.annotation.Nullable;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.flink.table.operations.materializedtable.MaterializedTableDefinitionUtils.mergeDeclaredSchema;
import static org.apache.flink.table.operations.materializedtable.MaterializedTableDefinitionUtils.toPhysicalSchema;

/**
 * The {@link MaterializedTableMergeContext} of {@code MaterializedTable#alter()}: the stored
 * definition with the edits of the alter, with the semantics of the equivalent {@code CREATE OR
 * ALTER MATERIALIZED TABLE} statement, except that appended columns the declared schema doesn't
 * declare are stored as nullable.
 */
@Internal
final class EvolutionMaterializedTableMergeContext implements MaterializedTableMergeContext {

    private static final String OPERATION_NAME = "ALTER MATERIALIZED TABLE";

    private final ResolvedCatalogMaterializedTable storedTable;
    private final @Nullable QueryOperation newQuery;
    private final @Nullable String newSerializedQuery;
    private final Map<String, String> options;
    private final @Nullable Schema declaredSchema;
    private final @Nullable TableDistribution distribution;
    private final DataTypeFactory dataTypeFactory;
    private final ResolvedSchema querySchema;

    EvolutionMaterializedTableMergeContext(
            ResolvedCatalogMaterializedTable storedTable,
            @Nullable QueryOperation newQuery,
            @Nullable String newSerializedQuery,
            Map<String, String> options,
            @Nullable Schema declaredSchema,
            @Nullable TableDistribution distribution,
            CatalogManager catalogManager) {
        this.storedTable = storedTable;
        this.newQuery = newQuery;
        this.newSerializedQuery = newSerializedQuery;
        this.options = options;
        this.declaredSchema = declaredSchema;
        this.distribution = distribution;
        this.dataTypeFactory = catalogManager.getDataTypeFactory();
        this.querySchema =
                toPhysicalSchema(
                        newQuery == null
                                ? storedPersistedColumns(storedTable)
                                : newQuery.getResolvedSchema());
    }

    private static ResolvedSchema storedPersistedColumns(
            ResolvedCatalogMaterializedTable storedTable) {
        final List<Column> persistedColumns =
                storedTable.getResolvedSchema().getColumns().stream()
                        .filter(Column::isPersisted)
                        .collect(Collectors.toUnmodifiableList());
        return ResolvedSchema.of(persistedColumns);
    }

    @Override
    public boolean hasSchemaDefinition() {
        return declaredSchema != null;
    }

    @Override
    public boolean hasConstraintDefinition() {
        return declaredSchema != null;
    }

    @Override
    public Schema getMergedSchema() {
        return mergeDeclaredSchema(
                declaredSchema, querySchemaToMerge(), dataTypeFactory, OPERATION_NAME);
    }

    private ResolvedSchema querySchemaToMerge() {
        if (newQuery == null || declaredSchema == null) {
            return querySchema;
        }
        final Set<String> declaredColumnNames =
                declaredSchema.getColumns().stream()
                        .map(UnresolvedColumn::getName)
                        .collect(Collectors.toUnmodifiableSet());
        final List<Column> columns =
                querySchema.getColumns().stream()
                        .map(
                                column ->
                                        declaredColumnNames.contains(column.getName())
                                                ? column
                                                : column.copy(column.getDataType().nullable()))
                        .collect(Collectors.toUnmodifiableList());
        return ResolvedSchema.of(columns);
    }

    @Override
    public ResolvedSchema getQuerySchema() {
        return querySchema;
    }

    @Override
    public Map<String, String> getOptions() {
        return options;
    }

    @Override
    public List<String> getPartitionKeys() {
        return storedTable.getPartitionKeys();
    }

    @Override
    public Optional<TableDistribution> getDistribution() {
        return Optional.ofNullable(distribution);
    }

    @Override
    public @Nullable String getComment() {
        return storedTable.getComment();
    }

    @Override
    public IntervalFreshness getFreshness() {
        return storedTable.getDefinitionFreshness();
    }

    @Override
    public LogicalRefreshMode getLogicalRefreshMode() {
        return storedTable.getLogicalRefreshMode();
    }

    @Override
    public @Nullable StartMode getStartMode() {
        return storedTable.getStartMode().orElse(null);
    }

    @Override
    public String getOriginalQuery() {
        return newSerializedQuery != null ? newSerializedQuery : storedTable.getOriginalQuery();
    }

    @Override
    public String getExpandedQuery() {
        return newSerializedQuery != null ? newSerializedQuery : storedTable.getExpandedQuery();
    }

    /** The new query, or {@code null} if the alter keeps the stored query. */
    @Override
    public @Nullable QueryOperation getQueryOperation() {
        return newQuery;
    }

    @Override
    public QueryOperation alignQuery(ResolvedCatalogMaterializedTable table) {
        throw new UnsupportedOperationException("An alter does not align its query.");
    }
}
