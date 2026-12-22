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
import org.apache.flink.table.api.MaterializedTableDescriptor;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.Schema.UnresolvedPhysicalColumn;
import org.apache.flink.table.api.TableException;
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
import java.util.stream.Collectors;

import static org.apache.flink.table.operations.materializedtable.MaterializedTableDefinitionUtils.mergeDeclaredSchema;
import static org.apache.flink.table.operations.materializedtable.MaterializedTableDefinitionUtils.toPhysicalSchema;

/**
 * The {@link MaterializedTableMergeContext} of {@code Table#materializeInto}, with the semantics of
 * the equivalent {@code CREATE [OR ALTER] MATERIALIZED TABLE} statement.
 */
@Internal
final class DescriptorMaterializedTableMergeContext implements MaterializedTableMergeContext {

    private final MaterializedTableDescriptor descriptor;
    private final QueryOperation queryOperation;
    private final String serializedQuery;
    private final @Nullable StartMode startMode;
    private final DataTypeFactory dataTypeFactory;
    private final ResolvedSchema querySchema;
    private final String operationName;

    DescriptorMaterializedTableMergeContext(
            MaterializedTableDescriptor descriptor,
            QueryOperation queryOperation,
            String serializedQuery,
            @Nullable StartMode startMode,
            CatalogManager catalogManager,
            String operationName) {
        this.descriptor = descriptor;
        this.queryOperation = queryOperation;
        this.serializedQuery = serializedQuery;
        this.startMode = startMode;
        this.dataTypeFactory = catalogManager.getDataTypeFactory();
        this.querySchema = toPhysicalSchema(queryOperation.getResolvedSchema());
        this.operationName = operationName;
    }

    @Override
    public boolean hasSchemaDefinition() {
        // A column list defines the schema only if it starts with a physical column.
        return descriptor
                .getSchema()
                .map(
                        schema ->
                                !schema.getColumns().isEmpty()
                                        && schema.getColumns().get(0)
                                                instanceof UnresolvedPhysicalColumn)
                .orElse(false);
    }

    @Override
    public boolean hasConstraintDefinition() {
        return descriptor.getSchema().flatMap(Schema::getPrimaryKey).isPresent()
                || hasSchemaDefinition();
    }

    @Override
    public Schema getMergedSchema() {
        return mergeDeclaredSchema(
                descriptor.getSchema().orElse(null), querySchema, dataTypeFactory, operationName);
    }

    @Override
    public ResolvedSchema getQuerySchema() {
        return querySchema;
    }

    @Override
    public Map<String, String> getOptions() {
        return descriptor.getOptions();
    }

    @Override
    public List<String> getPartitionKeys() {
        return descriptor.getPartitionKeys();
    }

    @Override
    public Optional<TableDistribution> getDistribution() {
        return descriptor.getDistribution();
    }

    @Override
    public @Nullable String getComment() {
        return descriptor.getComment().orElse(null);
    }

    @Override
    public @Nullable IntervalFreshness getFreshness() {
        return descriptor.getFreshness().orElse(null);
    }

    @Override
    public LogicalRefreshMode getLogicalRefreshMode() {
        return LogicalRefreshMode.valueOf(descriptor.getRefreshStrategy().getKind().name());
    }

    @Override
    public @Nullable StartMode getStartMode() {
        return startMode;
    }

    @Override
    public String getOriginalQuery() {
        return serializedQuery;
    }

    @Override
    public String getExpandedQuery() {
        return serializedQuery;
    }

    @Override
    public QueryOperation getQueryOperation() {
        return queryOperation;
    }

    @Override
    public QueryOperation alignQuery(ResolvedCatalogMaterializedTable table) {
        // The merge keeps every persisted column at its query position and only adds
        // non-persisted columns, so the query already lines up with the sink.
        final List<String> persistedColumns =
                table.getResolvedSchema().getColumns().stream()
                        .filter(Column::isPersisted)
                        .map(Column::getName)
                        .collect(Collectors.toList());
        if (!persistedColumns.equals(querySchema.getColumnNames())) {
            throw new TableException(
                    String.format(
                            "The persisted columns %s of the materialized table do not match the query columns %s.",
                            persistedColumns, querySchema.getColumnNames()));
        }
        return queryOperation;
    }
}
