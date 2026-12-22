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

package org.apache.flink.table.annotation;

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.table.functions.ProcessTableFunction;
import org.apache.flink.table.functions.ProcessTableFunction.TimeContext;
import org.apache.flink.table.types.inference.StaticArgumentTrait;
import org.apache.flink.types.RowKind;

/**
 * Declares traits for {@link ArgumentHint}. They enable basic validation by the framework.
 *
 * <p>Some traits have dependencies to other traits, which is why this enum reflects a hierarchy in
 * which {@link #SCALAR}, {@link #ROW_SEMANTIC_TABLE}, and {@link #SET_SEMANTIC_TABLE} are the
 * top-level roots.
 */
@PublicEvolving
public enum ArgumentTrait {

    /**
     * An argument that accepts a scalar value. For example: f(1), f(true), f('Some string').
     *
     * <p>It's the default if no {@link ArgumentHint} is provided.
     */
    SCALAR(true, StaticArgumentTrait.SCALAR),

    /**
     * An argument that accepts a table with row semantics. This trait only applies to {@link
     * ProcessTableFunction} (PTF).
     *
     * <p>For scalability, input tables are distributed across so-called "virtual processors". A
     * virtual processor, as defined by the SQL standard, executes a PTF instance and has access
     * only to a portion of the entire table. The argument declaration decides about the size of the
     * portion and co-location of data. Conceptually, tables can be processed either "per row" (i.e.
     * with row semantics) or "per set" (i.e. with set semantics).
     *
     * <p>A table with row semantics assumes that there is no correlation between rows and each row
     * can be processed independently. The framework is free in how to distribute rows across
     * virtual processors and each virtual processor has access only to the currently processed row.
     */
    ROW_SEMANTIC_TABLE(true, StaticArgumentTrait.ROW_SEMANTIC_TABLE),

    /**
     * An argument that accepts a table with set semantics. This trait only applies to {@link
     * ProcessTableFunction} (PTF).
     *
     * <p>For scalability, input tables are distributed across so-called "virtual processors". A
     * virtual processor, as defined by the SQL standard, executes a PTF instance and has access
     * only to a portion of the entire table. The argument declaration decides about the size of the
     * portion and co-location of data. Conceptually, tables can be processed either "per row" (i.e.
     * with row semantics) or "per set" (i.e. with set semantics).
     *
     * <p>A table with set semantics assumes that there is a correlation between rows. When calling
     * the function, the PARTITION BY clause defines the columns for correlation. The framework
     * ensures that all rows belonging to same set are co-located. A PTF instance is able to access
     * all rows belonging to the same set. In other words: The virtual processor is scoped by a key
     * context.
     *
     * <p>It is also possible not to provide a key ({@link #OPTIONAL_PARTITION_BY}), in which case
     * only one virtual processor handles the entire table, thereby losing scalability benefits.
     */
    SET_SEMANTIC_TABLE(true, StaticArgumentTrait.SET_SEMANTIC_TABLE),

    /**
     * An argument that accepts a table with broadcast semantics. This trait only applies to {@link
     * ProcessTableFunction} (PTF).
     *
     * <p>A table with broadcast semantics serves as a side input next to tables with {@link
     * #ROW_SEMANTIC_TABLE} or {@link #SET_SEMANTIC_TABLE}. Every row of a broadcast table is sent
     * to all virtual processors, independent of the key context defined by the PARTITION BY clause.
     * The PTF can store the broadcast information in state entries of kind {@link
     * StateKind#BROADCAST}. When processing rows of the main table(s), broadcast state entries are
     * available for read access.
     *
     * <p>While processing a broadcast row, the PTF can only modify {@link StateKind#BROADCAST}
     * state entries. State entries that are scoped to a set are passed as null. The PTF must not
     * emit results via {@code collect()} or register/clear timers.
     *
     * <p>By default, a change to a broadcast state entry has no effect on rows of the main table(s)
     * that have been processed before. Rows of different tables are not processed in a
     * deterministic order. Use {@link #NOTIFY_STATEFUL_SETS} to re-evaluate all stateful sets based
     * on the broadcast information.
     *
     * <p>A signature may declare multiple broadcast table arguments, but must declare at least one
     * {@link #ROW_SEMANTIC_TABLE} or {@link #SET_SEMANTIC_TABLE} argument next to them.
     */
    BROADCAST_SEMANTIC_TABLE(true, StaticArgumentTrait.BROADCAST_SEMANTIC_TABLE),

    /**
     * Defines that a PARTITION BY clause is optional for {@link #SET_SEMANTIC_TABLE}. By default,
     * it is mandatory for improving the parallel execution by distributing the table by key.
     *
     * <p>Note: This trait is only valid for {@link #SET_SEMANTIC_TABLE} arguments.
     */
    OPTIONAL_PARTITION_BY(false, StaticArgumentTrait.OPTIONAL_PARTITION_BY),

    /**
     * Notifies all existing stateful sets to re-evaluate based on the given broadcast row and the
     * potentially updated broadcast state entries.
     *
     * <p>For every broadcast row, {@code eval()} is called multiple times:
     *
     * <ol>
     *   <li>First, without scoping to a set (as described in {@link #BROADCAST_SEMANTIC_TABLE}):
     *       This call updates the broadcast state, if available.
     *   <li>Next, once for every set that holds at least one state entry: In this phase, the {@code
     *       eval()} implementation has access to the incoming broadcast row, as well as all (keyed)
     *       state entries.
     * </ol>
     *
     * <p>At least one state entry scoped to a set must be declared. Sets without state entries are
     * not notified. Registered timers alone don't count as state. Sets whose state entries have
     * expired due to a time-to-live (TTL) might still be notified until the state backend has
     * cleaned them up. In this case, the state entries of the set are empty, and writing to them
     * during notification keeps the set alive.
     *
     * <p>During notification, state entries of the set and timers are accessible and broadcast
     * state is read-only. Similar to processing a row of the main table(s), the PTF can emit
     * results via {@code collect()} and register timers. Results contain the partition key of the
     * set.
     *
     * <p>Note: Notifying stateful sets is expensive. For every broadcast row, all keys in state are
     * loaded and a PTF's {@code eval()} is called for each of them. Processing of other rows and
     * checkpointing is blocked until all sets have been notified. Thus, this trait should only be
     * used if broadcast rows are rare compared to rows of the main table(s) and the overall key
     * space is relatively low.
     *
     * <p>Note: This trait is only valid for {@link #BROADCAST_SEMANTIC_TABLE} arguments and
     * requires at least one {@link #SET_SEMANTIC_TABLE} argument.
     */
    NOTIFY_STATEFUL_SETS(false, StaticArgumentTrait.NOTIFY_STATEFUL_SETS),

    /**
     * Defines that all columns of a table argument (i.e. {@link #ROW_SEMANTIC_TABLE} or {@link
     * #SET_SEMANTIC_TABLE}) are included in the output of the PTF. By default, only columns of the
     * PARTITION BY clause are passed through.
     *
     * <p>Given a table t (containing columns k and v), and a PTF f() (producing columns c1 and c2),
     * the output of a {@code SELECT * FROM f(table_arg => TABLE t PARTITION BY k)} uses the
     * following order:
     *
     * <pre>
     * Default: | k | c1 | c2 |
     * With pass-through columns: | k | v | c1 | c2 |
     * </pre>
     *
     * <p>Pass-through columns are only available for append-only PTFs taking a single table
     * argument and don't use timers.
     *
     * <p>Note: This trait is valid for {@link #ROW_SEMANTIC_TABLE} and {@link #SET_SEMANTIC_TABLE}
     * arguments.
     */
    PASS_COLUMNS_THROUGH(false, StaticArgumentTrait.PASS_COLUMNS_THROUGH),

    /**
     * Defines that updates are allowed as input to the given table argument. By default, a table
     * argument is insert-only and updates will be rejected.
     *
     * <p>Input tables become updating when sub queries such as aggregations or outer joins force an
     * incremental computation. For example, the following query only works if the function is able
     * to digest retraction messages:
     *
     * <pre>
     * // The change +I[1] followed by -U[1], +U[2], -U[2], +U[3] will enter the function
     * // if `table_arg` is declared with SUPPORTS_UPDATES
     * WITH UpdatingTable AS (
     *   SELECT COUNT(*) FROM (VALUES 1, 2, 3)
     * )
     * SELECT * FROM f(table_arg => TABLE UpdatingTable)
     * </pre>
     *
     * <p>If updates should be supported, ensure that the data type of the table argument is chosen
     * in a way that it can encode changes. In other words: choose a row type that exposes the
     * {@link RowKind} change flag.
     *
     * <p>The changelog of the backing input table decides which kinds of changes enter the
     * function:
     *
     * <ul>
     *   <li>{+I} if the input table is append-only.
     *   <li>{+I,+U,-D} if the input table is upserting and either the table argument has {@link
     *       #SET_SEMANTIC_TABLE} and is partitioned by the upsert key, or the function emits only
     *       inserts.
     *   <li>{+I,-U,+U,-D} (i.e. including {@link RowKind#UPDATE_BEFORE}) otherwise.
     * </ul>
     *
     * <p>Use {@link #REQUIRE_UPDATE_BEFORE} to enforce retractions for all updating cases.
     *
     * <p>For upserting tables, if the changelog contains key-only deletions (also known as partial
     * deletions), only upsert key fields are set when a row enters the function. Non-key fields are
     * set to null, regardless of NOT NULL constraints. Use {@link #REQUIRE_FULL_DELETE} to enforce
     * that only full deletes enter the function.
     *
     * <p>Use {@link #IGNORE_RETRACTIONS} if the function needs neither {@link
     * RowKind#UPDATE_BEFORE} nor {@link RowKind#DELETE} messages.
     *
     * <p>This trait is intended for advanced use cases. Please note that inputs are always
     * insert-only in batch mode. Thus, if the PTF should produce the same results in both batch and
     * streaming mode, results should be emitted based on watermarks and event-time.
     *
     * <p>The trait {@link #PASS_COLUMNS_THROUGH} is not supported if this trait is declared.
     *
     * <p>The `on_time` argument is not supported if the PTF receives updates.
     *
     * <p>Note: This trait is valid for {@link #ROW_SEMANTIC_TABLE} and {@link #SET_SEMANTIC_TABLE}
     * arguments.
     *
     * @see #REQUIRE_UPDATE_BEFORE
     * @see #REQUIRE_FULL_DELETE
     * @see #IGNORE_RETRACTIONS
     */
    SUPPORT_UPDATES(false, StaticArgumentTrait.SUPPORT_UPDATES),

    /**
     * Defines that a table argument which {@link #SUPPORT_UPDATES} should include a {@link
     * RowKind#UPDATE_BEFORE} message when encoding updates. In other words: it enforces presenting
     * the updating table in retract changelog mode.
     *
     * <p>This trait is intended for advanced use cases. By default, updates are encoded as emitted
     * by the input operation. Thus, the updating table might be encoded in upsert changelog mode
     * and deletes might only contain keys.
     *
     * <p>The following example shows how the input changelog encodes updates differently:
     *
     * <pre>
     * // Given a table UpdatingTable(name STRING PRIMARY KEY, score INT)
     * // backed by upsert changelog with changes
     * // +I[Alice, 42], +I[Bob, 0], +U[Bob, 2], +U[Bob, 100], -D[Bob, NULL].
     *
     * // Given a function `f` that declares `table_arg` with REQUIRE_UPDATE_BEFORE.
     * SELECT * FROM f(table_arg => TABLE UpdatingTable PARTITION BY name)
     *
     * // The following changes will enter the function:
     * // +I[Alice, 42], +I[Bob, 0], -U[Bob, 0], +U[Bob, 2], -U[Bob, 2], +U[Bob, 100], -U[Bob, 100]
     *
     * // In both encodings, a materialized table would only contain a row for Alice.
     * </pre>
     *
     * <p>Note: This trait is valid for table arguments that {@link #SUPPORT_UPDATES}.
     *
     * @see #SUPPORT_UPDATES
     */
    REQUIRE_UPDATE_BEFORE(false, StaticArgumentTrait.REQUIRE_UPDATE_BEFORE),

    /**
     * Defines that a table argument which {@link #SUPPORT_UPDATES} should include all fields in the
     * {@link RowKind#DELETE} message if the updating table is backed by an upsert changelog.
     *
     * <p>This trait is intended for advanced use cases. For upserting tables, if the changelog
     * contains key-only deletes (also known as partial deletes), only upsert key fields are set
     * when a row enters the function. Non-key fields are set to null, regardless of NOT NULL
     * constraints.
     *
     * <p>The following example shows how the input changelog encodes updates differently:
     *
     * <pre>
     * // Given a table UpdatingTable(name STRING PRIMARY KEY, score INT)
     * // backed by upsert changelog with changes
     * // +I[Alice, 42], +I[Bob, 0], +U[Bob, 2], +U[Bob, 100], -D[Bob, NULL].
     *
     * // Given a function `f` that declares `table_arg` with REQUIRE_FULL_DELETE.
     * SELECT * FROM f(table_arg => TABLE UpdatingTable PARTITION BY name)
     *
     * // The following changes will enter the function:
     * // +I[Alice, 42], +I[Bob, 0], +U[Bob, 2], +U[Bob, 100], -D[Bob, 100].
     *
     * // In both encodings, a materialized table would only contain a row for Alice.
     * </pre>
     *
     * <p>Note: This trait is valid for table arguments that {@link #SUPPORT_UPDATES}.
     *
     * @see #SUPPORT_UPDATES
     */
    REQUIRE_FULL_DELETE(false, StaticArgumentTrait.REQUIRE_FULL_DELETE),

    /**
     * Defines that a table argument which {@link #SUPPORT_UPDATES} reads only {@link
     * RowKind#INSERT} and {@link RowKind#UPDATE_AFTER} messages. The function never receives {@link
     * RowKind#UPDATE_BEFORE} or {@link RowKind#DELETE} messages of this table argument.
     *
     * <p>This trait is intended for functions that only look at the latest version of each row, for
     * example to emit it as an event. The function must not rely on retractions, for example to
     * learn the previous version of a row or that a row was deleted.
     *
     * <p>In return, the system can provide the updating table more cheaply. It drops retractions
     * early and needs neither an upsert key nor a stateful normalization of an upsert changelog in
     * front of the function. Without the normalization, the function may receive an update that
     * repeats the previous row of its key.
     *
     * <p>The following example shows which changes enter the function:
     *
     * <pre>
     * // Given a table UpdatingTable(name STRING PRIMARY KEY, score INT)
     * // backed by upsert changelog with changes
     * // +I[Alice, 42], +I[Bob, 0], +U[Bob, 2], +U[Bob, 100], -D[Bob, NULL].
     *
     * // Given a function `f` that declares `table_arg` with IGNORE_RETRACTIONS.
     * SELECT * FROM f(table_arg => TABLE UpdatingTable)
     *
     * // The following changes will enter the function:
     * // +I[Alice, 42], +I[Bob, 0], +U[Bob, 2], +U[Bob, 100]
     * </pre>
     *
     * <p>Note: This trait is valid for table arguments that {@link #SUPPORT_UPDATES}. It cannot be
     * combined with {@link #REQUIRE_UPDATE_BEFORE} or {@link #REQUIRE_FULL_DELETE}.
     *
     * @see #SUPPORT_UPDATES
     */
    IGNORE_RETRACTIONS(false, StaticArgumentTrait.IGNORE_RETRACTIONS),

    /**
     * Defines that an {@code on_time} argument must be provided, referencing a watermarked
     * timestamp column in the given table.
     *
     * <p>The {@code on_time} argument indicates which column provides the event-time timestamp. In
     * other words, it specifies the column that defines the timestamp for when a row was generated.
     * This timestamp is used within the PTF for timers and time-based operations when the watermark
     * progresses the logical clock.
     *
     * <p>By default, the {@code on_time} argument is optional. If no timestamp column is set for
     * the PTF, the {@link TimeContext#time()} will return null. If the {@code on_time} argument is
     * provided, {@link TimeContext#time()} will return it and the PTF will return a {@code rowtime}
     * column in the output, allowing subsequent operations to access and propagate the resulting
     * event-time timestamp.
     *
     * <p>For example:
     *
     * <pre>
     *     CREATE TABLE t (v STRING, ts TIMESTAMP_LTZ(3), WATERMARK FOR ts AS ts - INTERVAL '2' SECONDS);
     *
     *     SELECT v, rowtime FROM f(table_arg => TABLE t, on_time => DESCRIPTOR(ts));
     * </pre>
     *
     * <p>Note: This trait is valid for {@link #ROW_SEMANTIC_TABLE} and {@link #SET_SEMANTIC_TABLE}
     * arguments.
     */
    REQUIRE_ON_TIME(false, StaticArgumentTrait.REQUIRE_ON_TIME);

    private final boolean isRoot;
    private final StaticArgumentTrait staticTrait;

    ArgumentTrait(boolean isRoot, StaticArgumentTrait staticTrait) {
        this.isRoot = isRoot;
        this.staticTrait = staticTrait;
    }

    public boolean isRoot() {
        return isRoot;
    }

    public StaticArgumentTrait toStaticTrait() {
        return staticTrait;
    }
}
