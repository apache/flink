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

package org.apache.flink.table.planner.operations.converters;

import org.apache.flink.sql.parser.ddl.connection.SqlAlterConnectionRename;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.catalog.CatalogManager;
import org.apache.flink.table.catalog.ContextResolvedConnection;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.catalog.UnresolvedIdentifier;
import org.apache.flink.table.operations.NopOperation;
import org.apache.flink.table.operations.Operation;
import org.apache.flink.table.operations.ddl.AlterConnectionRenameOperation;
import org.apache.flink.util.StringUtils;

import org.apache.calcite.sql.SqlIdentifier;

import java.util.Optional;

/** A converter for {@link SqlAlterConnectionRename}. */
public class SqlAlterConnectionRenameConverter
        implements SqlNodeConverter<SqlAlterConnectionRename> {

    @Override
    public Operation convertSqlNode(
            SqlAlterConnectionRename sqlAlterConnectionRename, ConvertContext context) {
        final SqlIdentifier newName = sqlAlterConnectionRename.getNewConnectionName();
        if (!newName.isSimple() || StringUtils.isNullOrWhitespaceOnly(newName.getSimple())) {
            throw new ValidationException(
                    String.format(
                            "The new connection name must be a simple identifier, but was '%s'.",
                            newName));
        }

        final CatalogManager catalogManager = context.getCatalogManager();
        final ObjectIdentifier connectionIdentifier =
                catalogManager.qualifyIdentifier(
                        UnresolvedIdentifier.of(sqlAlterConnectionRename.getFullName()));
        final Optional<ContextResolvedConnection> connection =
                catalogManager.getResolvedConnection(connectionIdentifier);
        final boolean ignoreIfNotExists = sqlAlterConnectionRename.ifConnectionExists();
        if (connection.isEmpty()) {
            if (ignoreIfNotExists) {
                return new NopOperation();
            }
            throw new ValidationException(
                    String.format(
                            "Connection with identifier '%s' does not exist.",
                            connectionIdentifier.asSummaryString()));
        }
        if (connection.get().isTemporary()) {
            throw new ValidationException(
                    String.format(
                            "Connection with identifier '%s' is a temporary connection.",
                            connectionIdentifier.asSummaryString()));
        }

        return new AlterConnectionRenameOperation(
                connectionIdentifier, newName.getSimple(), ignoreIfNotExists);
    }
}
