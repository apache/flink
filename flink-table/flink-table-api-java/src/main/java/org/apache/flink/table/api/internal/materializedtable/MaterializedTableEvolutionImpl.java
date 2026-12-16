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
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigurationUtils;
import org.apache.flink.table.api.ExplainDetail;
import org.apache.flink.table.api.ExplainFormat;
import org.apache.flink.table.api.MaterializedTable;
import org.apache.flink.table.api.MaterializedTableDescriptor;
import org.apache.flink.table.api.MaterializedTableEvolution;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.Schema.UnresolvedColumn;
import org.apache.flink.table.api.Schema.UnresolvedComputedColumn;
import org.apache.flink.table.api.Schema.UnresolvedMetadataColumn;
import org.apache.flink.table.api.Schema.UnresolvedPrimaryKey;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.api.internal.TableEnvironmentInternal;
import org.apache.flink.table.api.internal.TableImpl;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ResolvedCatalogMaterializedTable;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.catalog.TableDistribution;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.table.operations.QueryOperation;
import org.apache.flink.table.operations.materializedtable.AlterMaterializedTableChangeOperation;
import org.apache.flink.table.operations.materializedtable.MaterializedTableDefinitionUtils;
import org.apache.flink.table.operations.materializedtable.MaterializedTableOperationFactory;
import org.apache.flink.util.Preconditions;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;

import static org.apache.flink.table.operations.materializedtable.MaterializedTableDefinitionUtils.buildSchema;
import static org.apache.flink.table.operations.materializedtable.MaterializedTableDefinitionUtils.parseQuery;
import static org.apache.flink.table.operations.materializedtable.MaterializedTableDefinitionUtils.serializeQuery;

/** Implementation of {@link MaterializedTableEvolution}. */
@Internal
final class MaterializedTableEvolutionImpl implements MaterializedTableEvolution {

    private static final Logger LOG = LoggerFactory.getLogger(MaterializedTableEvolutionImpl.class);

    private final TableEnvironmentInternal tableEnvironment;
    private final MaterializedTableImpl materializedTable;
    private @Nullable String newSerializedQuery;

    /** The last edit of each option: its new value, or empty for a reset. */
    private final Map<String, Optional<String>> optionEdits = new LinkedHashMap<>();

    /**
     * The schema edits in call order, applied to the stored schema when the alter is built. Each
     * edit is checked against the schema that the earlier edits left.
     */
    private final List<UnaryOperator<Schema>> schemaEdits = new ArrayList<>();

    /** The columns of all dropColumns(...) calls, checked against the final query. */
    private final Set<String> droppedColumns = new LinkedHashSet<>();

    /** The distribution edits in call order; empty for a drop. */
    private final List<Optional<TableDistribution>> distributionEdits = new ArrayList<>();

    MaterializedTableEvolutionImpl(
            TableEnvironmentInternal tableEnvironment, MaterializedTableImpl materializedTable) {
        this.tableEnvironment = tableEnvironment;
        this.materializedTable = materializedTable;
    }

    @Override
    public MaterializedTableEvolution query(Table query) {
        Preconditions.checkNotNull(query, "Query must not be null.");
        if (((TableImpl) query).getTableEnvironment() != tableEnvironment) {
            throw new ValidationException(
                    "Only tables from the same TableEnvironment can be used as the query of a materialized table.");
        }
        newSerializedQuery =
                serializeQuery(query.getQueryOperation(), tableEnvironment.getCatalogManager());
        return this;
    }

    @Override
    public MaterializedTableEvolution query(String query) {
        Preconditions.checkNotNull(query, "Query must not be null.");
        return query(tableEnvironment.sqlQuery(query));
    }

    @Override
    public MaterializedTableEvolution option(String key, String value) {
        Preconditions.checkNotNull(key, "Key must not be null.");
        Preconditions.checkNotNull(value, "Value must not be null.");
        optionEdits.put(key, Optional.of(value));
        return this;
    }

    @Override
    public <T> MaterializedTableEvolution option(ConfigOption<T> configOption, T value) {
        Preconditions.checkNotNull(configOption, "Config option must not be null.");
        Preconditions.checkNotNull(value, "Value must not be null.");
        return option(configOption.key(), ConfigurationUtils.convertValue(value, String.class));
    }

    @Override
    public MaterializedTableEvolution resetOption(String key) {
        Preconditions.checkNotNull(key, "Key must not be null.");
        if (key.equals(FactoryUtil.CONNECTOR.key())) {
            throw new ValidationException(
                    "The option 'connector' of a materialized table cannot be reset.");
        }
        optionEdits.put(key, Optional.empty());
        return this;
    }

    @Override
    public MaterializedTableEvolution addSchema(Schema schema) {
        checkSchemaEdit(schema);
        schemaEdits.add(current -> withAdded(current, schema));
        return this;
    }

    @Override
    public MaterializedTableEvolution modifySchema(Schema schema) {
        checkSchemaEdit(schema);
        schemaEdits.add(current -> withModified(current, schema));
        return this;
    }

    @Override
    public MaterializedTableEvolution dropColumns(String... columnNames) {
        Preconditions.checkNotNull(columnNames, "Column names must not be null.");
        if (columnNames.length == 0) {
            throw new ValidationException("dropColumns(...) must name at least one column.");
        }
        final Set<String> uniqueNames = new LinkedHashSet<>();
        for (String columnName : columnNames) {
            Preconditions.checkNotNull(columnName, "Column name must not be null.");
            if (!uniqueNames.add(columnName)) {
                throw new ValidationException(
                        String.format(
                                "dropColumns(...) names column `%s` more than once.", columnName));
            }
        }
        final List<String> names = List.copyOf(uniqueNames);
        schemaEdits.add(current -> withoutColumns(current, names));
        droppedColumns.addAll(names);
        return this;
    }

    @Override
    public MaterializedTableEvolution dropWatermark() {
        schemaEdits.add(MaterializedTableEvolutionImpl::withoutWatermark);
        return this;
    }

    @Override
    public MaterializedTableEvolution dropPrimaryKey() {
        schemaEdits.add(MaterializedTableEvolutionImpl::withoutPrimaryKey);
        return this;
    }

    @Override
    public MaterializedTableEvolution dropConstraint(String constraintName) {
        Preconditions.checkNotNull(constraintName, "Constraint name must not be null.");
        schemaEdits.add(current -> withoutConstraint(current, constraintName));
        return this;
    }

    @Override
    public MaterializedTableEvolution distributedBy(String... bucketKeys) {
        return setDistribution(MaterializedTableDescriptor.newBuilder().distributedBy(bucketKeys));
    }

    @Override
    public MaterializedTableEvolution distributedBy(int numberOfBuckets, String... bucketKeys) {
        return setDistribution(
                MaterializedTableDescriptor.newBuilder()
                        .distributedBy(numberOfBuckets, bucketKeys));
    }

    @Override
    public MaterializedTableEvolution distributedByHash(String... bucketKeys) {
        return setDistribution(
                MaterializedTableDescriptor.newBuilder().distributedByHash(bucketKeys));
    }

    @Override
    public MaterializedTableEvolution distributedByHash(int numberOfBuckets, String... bucketKeys) {
        return setDistribution(
                MaterializedTableDescriptor.newBuilder()
                        .distributedByHash(numberOfBuckets, bucketKeys));
    }

    @Override
    public MaterializedTableEvolution distributedByRange(String... bucketKeys) {
        return setDistribution(
                MaterializedTableDescriptor.newBuilder().distributedByRange(bucketKeys));
    }

    @Override
    public MaterializedTableEvolution distributedByRange(
            int numberOfBuckets, String... bucketKeys) {
        return setDistribution(
                MaterializedTableDescriptor.newBuilder()
                        .distributedByRange(numberOfBuckets, bucketKeys));
    }

    @Override
    public MaterializedTableEvolution distributedInto(int numberOfBuckets) {
        return setDistribution(
                MaterializedTableDescriptor.newBuilder().distributedInto(numberOfBuckets));
    }

    @Override
    public MaterializedTableEvolution dropDistribution() {
        distributionEdits.add(Optional.empty());
        return this;
    }

    @Override
    public MaterializedTable execute() {
        final AlterMaterializedTableChangeOperation operation = buildOperation();
        if (operation.getTableChanges().isEmpty()) {
            LOG.info(
                    "Materialized table '{}' was not altered, the changes leave its definition as it is.",
                    materializedTable.getIdentifier().asSummaryString());
        } else {
            tableEnvironment.executeInternal(operation);
        }
        return MaterializedTableImpl.of(tableEnvironment, materializedTable.getIdentifier());
    }

    @Override
    public String explain(ExplainFormat format, ExplainDetail... extraDetails) {
        return tableEnvironment.explainInternal(
                List.of(withRefreshQuery(buildOperation())), format, extraDetails);
    }

    private static void checkSchemaEdit(Schema schema) {
        Preconditions.checkNotNull(schema, "Schema must not be null.");
        if (schema.getColumns().isEmpty()
                && schema.getWatermarkSpecs().isEmpty()
                && schema.getPrimaryKey().isEmpty()) {
            throw new ValidationException(
                    "addSchema(...) and modifySchema(...) must declare at least one column, a watermark or a primary key.");
        }
        final Set<String> columnNames = new HashSet<>();
        for (UnresolvedColumn column : schema.getColumns()) {
            if (!columnNames.add(column.getName())) {
                throw new ValidationException(
                        String.format(
                                "addSchema(...) and modifySchema(...) declare column `%s` more than once.",
                                column.getName()));
            }
        }
        MaterializedTableDefinitionUtils.rejectUnsupportedSchemaParts(schema);
    }

    private MaterializedTableEvolution setDistribution(
            MaterializedTableDescriptor.Builder declaration) {
        distributionEdits.add(Optional.of(declaration.build().getDistribution().orElseThrow()));
        return this;
    }

    private AlterMaterializedTableChangeOperation withRefreshQuery(
            AlterMaterializedTableChangeOperation operation) {
        if (operation.getAsQueryOperation() != null) {
            return operation;
        }
        final ResolvedCatalogMaterializedTable oldTable = operation.getOldTable();
        final QueryOperation storedQuery =
                parseQuery(oldTable.getExpandedQuery(), tableEnvironment.getParser());
        return new AlterMaterializedTableChangeOperation(
                materializedTable.getIdentifier(),
                currentTable -> operation.getTableChanges(),
                oldTable,
                storedQuery);
    }

    @VisibleForTesting
    AlterMaterializedTableChangeOperation buildOperation() {
        final ResolvedCatalogMaterializedTable storedTable = materializedTable.lookUp();
        final Map<String, String> options = new LinkedHashMap<>(storedTable.getOptions());
        optionEdits.forEach(
                (key, value) ->
                        value.ifPresentOrElse(
                                newValue -> options.put(key, newValue), () -> options.remove(key)));
        final EvolutionMaterializedTableMergeContext definition =
                new EvolutionMaterializedTableMergeContext(
                        storedTable,
                        parseNewQuery(),
                        newSerializedQuery,
                        Collections.unmodifiableMap(options),
                        declaredSchema(storedTable),
                        resultingDistribution(storedTable),
                        tableEnvironment.getCatalogManager());
        checkDroppedColumnsNotProducedByQuery(
                storedTable.getResolvedSchema(), definition.getQuerySchema());
        return new MaterializedTableOperationFactory(
                        tableEnvironment.getCatalogManager(), tableEnvironment.getConfig())
                .alter(materializedTable.getIdentifier(), storedTable, definition);
    }

    private @Nullable QueryOperation parseNewQuery() {
        if (newSerializedQuery == null) {
            return null;
        }
        return parseQuery(newSerializedQuery, tableEnvironment.getParser());
    }

    private @Nullable Schema declaredSchema(ResolvedCatalogMaterializedTable storedTable) {
        if (newSerializedQuery != null && schemaEdits.isEmpty()) {
            return null;
        }
        Schema schema =
                Schema.newBuilder().fromResolvedSchema(storedTable.getResolvedSchema()).build();
        for (UnaryOperator<Schema> edit : schemaEdits) {
            schema = edit.apply(schema);
        }
        return schema;
    }

    /** Appends the columns of {@code added} and adds its watermark and primary key. */
    private static Schema withAdded(Schema current, Schema added) {
        for (UnresolvedColumn column : added.getColumns()) {
            if (findColumn(current, column.getName()).isPresent()) {
                throw new ValidationException(
                        String.format(
                                "Column `%s` already exists in the materialized table.",
                                column.getName()));
            }
        }
        if (!added.getWatermarkSpecs().isEmpty() && !current.getWatermarkSpecs().isEmpty()) {
            throw new ValidationException("The materialized table already defines a watermark.");
        }
        if (added.getPrimaryKey().isPresent() && current.getPrimaryKey().isPresent()) {
            throw new ValidationException("The materialized table already defines a primary key.");
        }
        return buildSchema(
                Schema.newBuilder()
                        .fromColumns(current.getColumns())
                        .fromColumns(added.getColumns()),
                added.getWatermarkSpecs().isEmpty()
                        ? current.getWatermarkSpecs()
                        : added.getWatermarkSpecs(),
                added.getPrimaryKey().or(current::getPrimaryKey).orElse(null));
    }

    /**
     * Replaces the columns, watermark and primary key that {@code modified} declares. A replaced
     * column keeps its position, and its comment unless the new column declares one.
     */
    private static Schema withModified(Schema current, Schema modified) {
        for (UnresolvedColumn column : modified.getColumns()) {
            checkKindKept(checkColumnExists(current, column.getName()), column);
        }
        if (!modified.getWatermarkSpecs().isEmpty()) {
            checkWatermarkExists(current);
        }
        if (modified.getPrimaryKey().isPresent()) {
            checkPrimaryKeyExists(current);
        }
        final Map<String, UnresolvedColumn> modifiedColumns =
                modified.getColumns().stream()
                        .collect(
                                Collectors.toUnmodifiableMap(
                                        UnresolvedColumn::getName, Function.identity()));
        final Schema.Builder builder = Schema.newBuilder();
        for (UnresolvedColumn column : current.getColumns()) {
            final UnresolvedColumn newColumn =
                    modifiedColumns.getOrDefault(column.getName(), column);
            builder.fromColumns(List.of(newColumn));
            if (newColumn.getComment().isEmpty()) {
                column.getComment().ifPresent(builder::withComment);
            }
        }
        return buildSchema(
                builder,
                modified.getWatermarkSpecs().isEmpty()
                        ? current.getWatermarkSpecs()
                        : modified.getWatermarkSpecs(),
                modified.getPrimaryKey().or(current::getPrimaryKey).orElse(null));
    }

    private static Schema withoutColumns(Schema current, List<String> columnNames) {
        columnNames.forEach(columnName -> checkColumnExists(current, columnName));
        final List<UnresolvedColumn> keptColumns =
                current.getColumns().stream()
                        .filter(column -> !columnNames.contains(column.getName()))
                        .collect(Collectors.toUnmodifiableList());
        return buildSchema(
                Schema.newBuilder().fromColumns(keptColumns),
                current.getWatermarkSpecs(),
                current.getPrimaryKey().orElse(null));
    }

    private static Schema withoutWatermark(Schema current) {
        checkWatermarkExists(current);
        return buildSchema(
                Schema.newBuilder().fromColumns(current.getColumns()),
                List.of(),
                current.getPrimaryKey().orElse(null));
    }

    private static Schema withoutPrimaryKey(Schema current) {
        checkPrimaryKeyExists(current);
        return buildSchema(
                Schema.newBuilder().fromColumns(current.getColumns()),
                current.getWatermarkSpecs(),
                null);
    }

    private static Schema withoutConstraint(Schema current, String constraintName) {
        final boolean namesPrimaryKey =
                current.getPrimaryKey()
                        .map(UnresolvedPrimaryKey::getConstraintName)
                        .filter(constraintName::equals)
                        .isPresent();
        if (!namesPrimaryKey) {
            throw new ValidationException(
                    String.format(
                            "The materialized table does not define a constraint named `%s`.",
                            constraintName));
        }
        return withoutPrimaryKey(current);
    }

    private static void checkKindKept(UnresolvedColumn currentColumn, UnresolvedColumn newColumn) {
        final String currentKind = columnKind(currentColumn);
        final String newKind = columnKind(newColumn);
        if (!currentKind.equals(newKind)) {
            throw new ValidationException(
                    String.format(
                            "Changing of %s column `%s` to %s column is not supported.",
                            currentKind, currentColumn.getName(), newKind));
        }
    }

    private static String columnKind(UnresolvedColumn column) {
        if (column instanceof UnresolvedComputedColumn) {
            return "computed";
        }
        if (column instanceof UnresolvedMetadataColumn) {
            return "metadata";
        }
        return MaterializedTableDefinitionUtils.PHYSICAL_COLUMN_KIND;
    }

    private void checkDroppedColumnsNotProducedByQuery(
            ResolvedSchema storedSchema, ResolvedSchema querySchema) {
        final Optional<String> producedColumn =
                droppedColumns.stream()
                        .filter(
                                columnName ->
                                        storedSchema
                                                .getColumn(columnName)
                                                .map(Column::isPersisted)
                                                .orElse(true))
                        .filter(columnName -> querySchema.getColumn(columnName).isPresent())
                        .findFirst();
        if (producedColumn.isPresent()) {
            throw new ValidationException(
                    String.format(
                            "Column `%s` cannot be dropped: the defining query produces it.",
                            producedColumn.get()));
        }
    }

    private static Optional<UnresolvedColumn> findColumn(Schema schema, String columnName) {
        return schema.getColumns().stream()
                .filter(column -> column.getName().equals(columnName))
                .findFirst();
    }

    private static UnresolvedColumn checkColumnExists(Schema schema, String columnName) {
        return findColumn(schema, columnName)
                .orElseThrow(
                        () ->
                                new ValidationException(
                                        String.format(
                                                "Column `%s` does not exist in the materialized table.",
                                                columnName)));
    }

    private static void checkWatermarkExists(Schema schema) {
        if (schema.getWatermarkSpecs().isEmpty()) {
            throw new ValidationException("The materialized table does not define a watermark.");
        }
    }

    private static void checkPrimaryKeyExists(Schema schema) {
        if (schema.getPrimaryKey().isEmpty()) {
            throw new ValidationException("The materialized table does not define a primary key.");
        }
    }

    private @Nullable TableDistribution resultingDistribution(
            ResolvedCatalogMaterializedTable storedTable) {
        TableDistribution distribution = storedTable.getDistribution().orElse(null);
        for (final Optional<TableDistribution> edit : distributionEdits) {
            if (edit.isEmpty() && distribution == null) {
                throw new ValidationException(
                        String.format(
                                "Materialized table %s does not have a distribution to drop.",
                                materializedTable.getIdentifier()));
            }
            distribution = edit.orElse(null);
        }
        return distribution;
    }

    @Override
    public String toString() {
        return "MaterializedTableEvolution of '"
                + materializedTable.getIdentifier().asSummaryString()
                + "'";
    }
}
