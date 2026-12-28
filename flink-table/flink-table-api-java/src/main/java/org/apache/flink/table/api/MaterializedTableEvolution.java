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
import org.apache.flink.configuration.ConfigOption;

/**
 * A pending change to an existing materialized table, returned by {@link
 * MaterializedTable#alter()}.
 *
 * <p>Changes apply in call order to the table's definition as the catalog stores it when {@link
 * #execute()} or {@link #explain(ExplainDetail...)} runs.
 */
@PublicEvolving
public interface MaterializedTableEvolution extends Explainable<MaterializedTableEvolution> {

    /**
     * Replaces the defining query.
     *
     * <p>As for {@link Table#materializeInto(String)}, the query is stored as SQL text, so it must
     * be expressible in SQL.
     *
     * <p>Combined with schema changes, the alter fails if the query produces a column of the edited
     * schema with a type that does not implicitly cast to that column's type.
     *
     * @param query The new defining query.
     * @return This evolution.
     * @throws ValidationException if the query cannot be stored as SQL
     * @throws ValidationException if the query belongs to another {@link TableEnvironment}
     */
    MaterializedTableEvolution query(Table query);

    /**
     * Like {@link #query(Table)}, with the query as SQL text. Equivalent to {@code
     * query(tEnv.sqlQuery(query))}.
     *
     * @param query The new defining query as SQL text.
     * @return This evolution.
     * @throws SqlParserException if the query cannot be parsed
     * @throws ValidationException if the query cannot be validated
     * @throws ValidationException if the query cannot be stored as SQL
     */
    MaterializedTableEvolution query(String query);

    /**
     * Sets an option.
     *
     * @param key The option key.
     * @param value The option value.
     * @return This evolution.
     */
    MaterializedTableEvolution option(String key, String value);

    /**
     * Sets an option.
     *
     * @param configOption The option.
     * @param value The option value.
     * @return This evolution.
     */
    <T> MaterializedTableEvolution option(ConfigOption<T> configOption, T value);

    /**
     * Resets an option.
     *
     * @param key The option key.
     * @return This evolution.
     * @throws ValidationException if {@code key} is {@code connector}
     */
    MaterializedTableEvolution resetOption(String key);

    /**
     * Adds the columns, watermark and primary key declared in {@code schema}. New columns are
     * appended.
     *
     * @param schema The columns, watermark and primary key to add.
     * @return This evolution.
     * @throws ValidationException if {@code schema} declares nothing, declares a column more than
     *     once, or declares indexes or immutable columns
     */
    MaterializedTableEvolution addSchema(Schema schema);

    /**
     * Modifies the columns, watermark and primary key declared in {@code schema}. A modified column
     * keeps its position, and its comment unless a new one is declared.
     *
     * @param schema The columns, watermark and primary key to modify.
     * @return This evolution.
     * @throws ValidationException if {@code schema} declares nothing, declares a column more than
     *     once, or declares indexes or immutable columns
     */
    MaterializedTableEvolution modifySchema(Schema schema);

    /**
     * Drops the columns. Dropping a persisted column that the new query no longer produces may be
     * rejected when the alter is executed.
     *
     * @param columnNames The names of the columns to drop.
     * @return This evolution.
     * @throws ValidationException if no name is given or a name repeats
     */
    MaterializedTableEvolution dropColumns(String... columnNames);

    /**
     * Drops the watermark.
     *
     * @return This evolution.
     */
    MaterializedTableEvolution dropWatermark();

    /**
     * Drops the primary key.
     *
     * @return This evolution.
     */
    MaterializedTableEvolution dropPrimaryKey();

    /**
     * Drops the constraint.
     *
     * @param constraintName The name of the constraint to drop.
     * @return This evolution.
     */
    MaterializedTableEvolution dropConstraint(String constraintName);

    /**
     * Distributes into buckets over the given columns. Algorithm and count are connector-defined.
     *
     * <p>Replaces the distribution of the definition left by the earlier changes, if it has one,
     * and otherwise adds it.
     *
     * @param bucketKeys The bucket key columns.
     * @return This evolution.
     * @throws ValidationException if no bucket key is given
     */
    MaterializedTableEvolution distributedBy(String... bucketKeys);

    /**
     * Distributes into the given number of buckets over the given columns.
     *
     * <p>Replaces the distribution of the definition left by the earlier changes, if it has one,
     * and otherwise adds it.
     *
     * @param numberOfBuckets The number of buckets.
     * @param bucketKeys The bucket key columns.
     * @return This evolution.
     * @throws ValidationException if no bucket key is given
     */
    MaterializedTableEvolution distributedBy(int numberOfBuckets, String... bucketKeys);

    /**
     * Distributes by hash over the given columns. The bucket count is connector-defined.
     *
     * <p>Replaces the distribution of the definition left by the earlier changes, if it has one,
     * and otherwise adds it.
     *
     * @param bucketKeys The bucket key columns.
     * @return This evolution.
     * @throws ValidationException if no bucket key is given
     */
    MaterializedTableEvolution distributedByHash(String... bucketKeys);

    /**
     * Distributes into the given number of buckets by hash over the given columns.
     *
     * <p>Replaces the distribution of the definition left by the earlier changes, if it has one,
     * and otherwise adds it.
     *
     * @param numberOfBuckets The number of buckets.
     * @param bucketKeys The bucket key columns.
     * @return This evolution.
     * @throws ValidationException if no bucket key is given
     */
    MaterializedTableEvolution distributedByHash(int numberOfBuckets, String... bucketKeys);

    /**
     * Distributes by range over the given columns. The bucket count is connector-defined.
     *
     * <p>Replaces the distribution of the definition left by the earlier changes, if it has one,
     * and otherwise adds it.
     *
     * @param bucketKeys The bucket key columns.
     * @return This evolution.
     * @throws ValidationException if no bucket key is given
     */
    MaterializedTableEvolution distributedByRange(String... bucketKeys);

    /**
     * Distributes into the given number of buckets by range over the given columns.
     *
     * <p>Replaces the distribution of the definition left by the earlier changes, if it has one,
     * and otherwise adds it.
     *
     * @param numberOfBuckets The number of buckets.
     * @param bucketKeys The bucket key columns.
     * @return This evolution.
     * @throws ValidationException if no bucket key is given
     */
    MaterializedTableEvolution distributedByRange(int numberOfBuckets, String... bucketKeys);

    /**
     * Distributes into the given number of buckets. The algorithm is connector-defined.
     *
     * <p>Replaces the distribution of the definition left by the earlier changes, if it has one,
     * and otherwise adds it.
     *
     * @param numberOfBuckets The number of buckets.
     * @return This evolution.
     */
    MaterializedTableEvolution distributedInto(int numberOfBuckets);

    /**
     * Drops the distribution.
     *
     * <p>{@link #execute()} and {@code explain()} fail if the definition left by the earlier
     * changes has no distribution.
     *
     * @return This evolution.
     */
    MaterializedTableEvolution dropDistribution();

    /**
     * Applies all changes as one alter, with the semantics of {@code CREATE OR ALTER MATERIALIZED
     * TABLE}. Changes that leave the definition as it is alter nothing.
     *
     * <p>If the alter changes the definition, a running continuous refresh job is restarted once,
     * and its streaming state starts empty. The recorded start mode is unchanged. In that case this
     * method returns once the materialized table is altered and, if a refresh job is restarted,
     * once the new job has been submitted.
     *
     * @return A new handle on the altered table.
     * @throws ValidationException if the table does not exist or is not a materialized table
     * @throws ValidationException if a schema change names a column, watermark, primary key or
     *     constraint that the schema left by the earlier changes does not define, or adds one that
     *     it already defines
     * @throws ValidationException if a schema change changes the kind of a column
     * @throws ValidationException if the edited schema declares a primary key on a nullable column
     * @throws ValidationException if a dropped column is produced by the query, unless it is a
     *     stored computed or virtual metadata column
     * @throws ValidationException if the edited schema declares a physical or persisted metadata
     *     column that the query does not produce, or with a type that the query's column does not
     *     implicitly cast to
     * @throws ValidationException if the edited schema declares a computed or virtual metadata
     *     column that the query also produces
     * @throws ValidationException if {@link #dropDistribution()} is called when the definition left
     *     by the earlier changes has no distribution
     */
    MaterializedTable execute();
}
