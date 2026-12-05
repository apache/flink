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

package org.apache.flink.table.operations.ddl;

import org.apache.flink.annotation.Internal;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.api.internal.TableResultImpl;
import org.apache.flink.table.api.internal.TableResultInternal;
import org.apache.flink.table.catalog.Catalog;
import org.apache.flink.table.catalog.CatalogManager;
import org.apache.flink.table.catalog.ContextResolvedConnection;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.catalog.exceptions.ConnectionAlreadyExistException;
import org.apache.flink.table.catalog.exceptions.ConnectionNotExistException;

/** Operation for ALTER CONNECTION .. RENAME TO .. statements. */
@Internal
public class AlterConnectionRenameOperation implements AlterOperation {

    private static final String CONNECTION_ALREADY_EXISTS =
            "Connection with identifier '%s' already exists.";

    private final ObjectIdentifier connectionIdentifier;
    private final String newConnectionName;
    private final boolean ignoreIfNotExists;

    public AlterConnectionRenameOperation(
            ObjectIdentifier connectionIdentifier,
            String newConnectionName,
            boolean ignoreIfNotExists) {
        this.connectionIdentifier = connectionIdentifier;
        this.newConnectionName = newConnectionName;
        this.ignoreIfNotExists = ignoreIfNotExists;
    }

    public ObjectIdentifier getConnectionIdentifier() {
        return connectionIdentifier;
    }

    public String getNewConnectionName() {
        return newConnectionName;
    }

    public boolean ignoreIfNotExists() {
        return ignoreIfNotExists;
    }

    @Override
    public String asSummaryString() {
        return String.format(
                "ALTER CONNECTION %s%s RENAME TO %s",
                ignoreIfNotExists ? "IF EXISTS " : "",
                connectionIdentifier.asSummaryString(),
                newConnectionName);
    }

    @Override
    public TableResultInternal execute(Context ctx) {
        final CatalogManager catalogManager = ctx.getCatalogManager();
        final ObjectIdentifier targetIdentifier =
                ObjectIdentifier.of(
                        connectionIdentifier.getCatalogName(),
                        connectionIdentifier.getDatabaseName(),
                        newConnectionName);
        if (catalogManager
                .getResolvedConnection(targetIdentifier)
                .map(ContextResolvedConnection::isTemporary)
                .orElse(false)) {
            throw new ValidationException(
                    String.format(CONNECTION_ALREADY_EXISTS, targetIdentifier.asSummaryString()));
        }

        final Catalog catalog =
                catalogManager.getCatalogOrThrowException(connectionIdentifier.getCatalogName());
        try {
            catalog.renameConnection(
                    connectionIdentifier.toObjectPath(), newConnectionName, ignoreIfNotExists);
            return TableResultImpl.TABLE_RESULT_OK;
        } catch (ConnectionAlreadyExistException e) {
            throw new ValidationException(
                    String.format(CONNECTION_ALREADY_EXISTS, targetIdentifier.asSummaryString()),
                    e);
        } catch (ConnectionNotExistException e) {
            throw new ValidationException(
                    String.format("Could not execute %s", asSummaryString()), e);
        }
    }
}
