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

package org.apache.flink.table.api;

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.table.catalog.CatalogMaterializedTable.RefreshMode;
import org.apache.flink.table.catalog.CatalogMaterializedTable.RefreshStatus;
import org.apache.flink.table.catalog.IntervalFreshness;
import org.apache.flink.table.catalog.ObjectIdentifier;

import java.util.Map;
import java.util.Optional;

/**
 * A handle on an existing materialized table, returned by {@link MaterializedPipeline#execute()}
 * and {@link TableEnvironment#fromMaterializedTable(String)}.
 *
 * <p>Every getter reads the current definition of the materialized table. This means a change made
 * elsewhere is visible on the next call. Separate calls are not read atomically.
 */
@PublicEvolving
public interface MaterializedTable extends Explainable<MaterializedTable> {

    /** The fully qualified identifier of the materialized table. */
    ObjectIdentifier getIdentifier();

    /**
     * The refresh status.
     *
     * <p>{@link RefreshStatus#ACTIVATED} means the refresh was started, not that it is running.
     *
     * @throws ValidationException if no materialized table exists at its path anymore, or a
     *     temporary table or view shadows it.
     */
    RefreshStatus getRefreshStatus();

    /**
     * The query as written in SQL. For a materialized table declared with the Table API, it is the
     * SQL generated from the Table API query.
     *
     * @throws ValidationException if no materialized table exists at its path anymore, or a
     *     temporary table or view shadows it.
     */
    String getOriginalQuery();

    /**
     * Expanded text of the original materialized table definition with resolved identifiers.
     *
     * @throws ValidationException if no materialized table exists at its path anymore, or a
     *     temporary table or view shadows it.
     */
    String getExpandedQuery();

    /**
     * The declared freshness, or the configured default if none was declared.
     *
     * @throws ValidationException if no materialized table exists at its path anymore, or a
     *     temporary table or view shadows it.
     */
    IntervalFreshness getFreshness();

    /**
     * The refresh mode used to keep the materialized table within its freshness.
     *
     * @throws ValidationException if no materialized table exists at its path anymore, or a
     *     temporary table or view shadows it.
     */
    RefreshMode getRefreshMode();

    /**
     * A description of the refresh handler. Empty if the catalog records none.
     *
     * @throws ValidationException if no materialized table exists at its path anymore, or a
     *     temporary table or view shadows it.
     */
    Optional<String> getRefreshHandlerDescription();

    /**
     * This table's data, for querying it or building downstream tables on it, e.g. with {@link
     * Table#materializeInto(String, MaterializedTableDescriptor)}.
     *
     * @return the materialized table as a {@link Table}
     * @throws ValidationException if no materialized table exists at its path anymore, or a
     *     temporary table or view shadows it.
     */
    Table toTable();

    /**
     * The query that defines this table, for deriving a modified definition, e.g. with {@link
     * Table#materializeInto(String, MaterializedTableDescriptor)}.
     *
     * @return the expanded query as a {@link Table}
     * @throws ValidationException if no materialized table exists at its path anymore, or a
     *     temporary table or view shadows it.
     */
    Table toQuery();

    /**
     * This table's current definition, as a descriptor for re-declaring it, e.g. with {@link
     * Table#materializeInto(String, MaterializedTableDescriptor)}.
     *
     * <p>The descriptor declares every column, so re-declaring with a query that drops a physical
     * or persisted metadata column fails.
     *
     * @return a descriptor of the current definition
     * @throws ValidationException if no materialized table exists at its path anymore, or a
     *     temporary table or view shadows it.
     */
    MaterializedTableDescriptor toDescriptor();

    /**
     * Begins a change to this table's definition. The changes are applied together, as one {@code
     * CREATE OR ALTER MATERIALIZED TABLE} of the edited definition.
     *
     * @return A pending change to this table.
     */
    MaterializedTableEvolution alter();

    /**
     * Suspends this materialized table. Equivalent to {@code ALTER MATERIALIZED TABLE ... SUSPEND}.
     *
     * <p>Fails if no materialized table exists at {@link #getIdentifier()}, if a temporary table or
     * view shadows it, if it is still initializing or already suspended, or if its refresh job
     * cannot be stopped.
     */
    void suspend();

    /**
     * Like {@link #resume(Map)}, without dynamic options. Equivalent to {@code ALTER MATERIALIZED
     * TABLE ... RESUME}.
     *
     * <p>Fails if no materialized table exists at {@link #getIdentifier()}, if a temporary table or
     * view shadows it, if it is still initializing, or if its refresh job is still running.
     */
    void resume();

    /**
     * Resumes this materialized table. Equivalent to {@code ALTER MATERIALIZED TABLE ... RESUME
     * WITH (...)}.
     *
     * <p>Returns once the refresh job has been submitted, not when it is running.
     *
     * <p>Fails if no materialized table exists at {@link #getIdentifier()}, if a temporary table or
     * view shadows it, if it is still initializing, or if its refresh job is still running.
     *
     * @param dynamicOptions dynamic table options for this refresh job only.
     */
    void resume(Map<String, String> dynamicOptions);

    /**
     * Drops this materialized table, like {@link TableEnvironment#dropMaterializedTable(String)}
     * with {@link #getIdentifier()}. Equivalent to {@code drop(true)}.
     *
     * <p>Fails if a temporary table or view shadows the materialized table.
     *
     * @return true if a materialized table was found and the drop was executed, false if no
     *     materialized table exists at the identifier
     */
    boolean drop();

    /**
     * Drops this materialized table, like {@link TableEnvironment#dropMaterializedTable(String,
     * boolean)} with {@link #getIdentifier()}.
     *
     * <p>Fails if a temporary table or view shadows the materialized table.
     *
     * @param ignoreIfNotExists if false, fails if no materialized table exists at the identifier,
     *     including when a table or view exists there instead
     * @return true if a materialized table was found and the drop was executed, false if none
     *     exists and ignoreIfNotExists is true
     */
    boolean drop(boolean ignoreIfNotExists);
}
