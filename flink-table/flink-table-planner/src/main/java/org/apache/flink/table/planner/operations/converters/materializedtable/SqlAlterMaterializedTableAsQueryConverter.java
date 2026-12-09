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

package org.apache.flink.table.planner.operations.converters.materializedtable;

import org.apache.flink.sql.parser.ddl.materializedtable.SqlAlterMaterializedTableAsQuery;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.catalog.ResolvedCatalogMaterializedTable;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.catalog.TableChange;
import org.apache.flink.table.operations.Operation;
import org.apache.flink.table.operations.materializedtable.AlterMaterializedTableAsQueryOperation;
import org.apache.flink.table.operations.materializedtable.MaterializedTableDefinitionUtils;
import org.apache.flink.table.planner.calcite.FlinkPlannerImpl;
import org.apache.flink.table.planner.operations.PlannerQueryOperation;
import org.apache.flink.table.planner.operations.converters.SqlNodeConvertUtils;

import org.apache.calcite.sql.SqlNode;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

import static org.apache.flink.table.planner.operations.converters.SqlNodeConvertUtils.toQueryOperation;

/** A converter for {@link SqlAlterMaterializedTableAsQuery}. */
public class SqlAlterMaterializedTableAsQueryConverter
        extends AbstractAlterMaterializedTableConverter<SqlAlterMaterializedTableAsQuery> {

    @Override
    protected Operation convertToOperation(
            SqlAlterMaterializedTableAsQuery sqlAlterTableAsQuery,
            ResolvedCatalogMaterializedTable oldTable,
            ConvertContext context) {
        final ObjectIdentifier identifier = resolveIdentifier(sqlAlterTableAsQuery, context);
        final FlinkPlannerImpl flinkPlanner = context.getFlinkPlanner();
        final SqlNode asQuerySqlNode = sqlAlterTableAsQuery.getAsQuery();
        final SqlNode validatedAsQuery = flinkPlanner.validate(asQuerySqlNode);
        final PlannerQueryOperation asQuery = toQueryOperation(validatedAsQuery, context);

        return new AlterMaterializedTableAsQueryOperation(
                identifier, gatherTableChanges(sqlAlterTableAsQuery, context), oldTable, asQuery);
    }

    @Override
    protected Function<ResolvedCatalogMaterializedTable, List<TableChange>> gatherTableChanges(
            SqlAlterMaterializedTableAsQuery sqlAlterTableAsQuery, ConvertContext context) {
        return oldTable -> {
            // Validate and extract schema from query
            SqlNode asQuery = sqlAlterTableAsQuery.getAsQuery();
            SqlNode validatedQuery = context.getSqlValidator().validate(asQuery);
            String expandedQuery = context.toQuotedSqlString(validatedQuery);
            PlannerQueryOperation queryOperation =
                    new PlannerQueryOperation(
                            context.toRelRoot(validatedQuery).project(), () -> expandedQuery);

            ResolvedSchema oldSchema = oldTable.getResolvedSchema();
            ResolvedSchema newSchema = queryOperation.getResolvedSchema();
            List<TableChange> tableChanges =
                    new ArrayList<>(
                            MaterializedTableDefinitionUtils.validateAndExtractColumnChanges(
                                    oldSchema, newSchema, false));

            if (!tableChanges.isEmpty()) {
                final boolean hasNonPersistedColumn =
                        oldSchema.getColumns().stream().anyMatch(c -> !c.isPersisted());
                if (hasNonPersistedColumn) {
                    throw new ValidationException(
                            "ALTER query for MATERIALIZED TABLE "
                                    + "with schema containing non persisted columns is not supported, "
                                    + "consider using CREATE OR ALTER MATERIALIZED TABLE instead");
                }
            }
            String originalQuery =
                    SqlNodeConvertUtils.extractOriginalAsQueryText(
                                    context, sqlAlterTableAsQuery.getAsQueryKeywordPos())
                            .orElse(context.toQuotedSqlString(asQuery));
            tableChanges.add(TableChange.modifyDefinitionQuery(originalQuery, expandedQuery));
            return tableChanges;
        };
    }
}
