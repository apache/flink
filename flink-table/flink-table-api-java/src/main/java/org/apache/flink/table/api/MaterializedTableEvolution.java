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
     * Distributes into buckets over the given columns. Algorithm and count are connector-defined.
     *
     * <p>Replaces the table's distribution, if it has one, and otherwise adds it.
     *
     * @param bucketKeys The bucket key columns.
     * @return This evolution.
     * @throws ValidationException if no bucket key is given
     */
    MaterializedTableEvolution distributedBy(String... bucketKeys);

    /**
     * Distributes into the given number of buckets over the given columns.
     *
     * <p>Replaces the table's distribution, if it has one, and otherwise adds it.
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
     * <p>Replaces the table's distribution, if it has one, and otherwise adds it.
     *
     * @param bucketKeys The bucket key columns.
     * @return This evolution.
     * @throws ValidationException if no bucket key is given
     */
    MaterializedTableEvolution distributedByHash(String... bucketKeys);

    /**
     * Distributes into the given number of buckets by hash over the given columns.
     *
     * <p>Replaces the table's distribution, if it has one, and otherwise adds it.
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
     * <p>Replaces the table's distribution, if it has one, and otherwise adds it.
     *
     * @param bucketKeys The bucket key columns.
     * @return This evolution.
     * @throws ValidationException if no bucket key is given
     */
    MaterializedTableEvolution distributedByRange(String... bucketKeys);

    /**
     * Distributes into the given number of buckets by range over the given columns.
     *
     * <p>Replaces the table's distribution, if it has one, and otherwise adds it.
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
     * <p>Replaces the table's distribution, if it has one, and otherwise adds it.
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
     * @throws ValidationException if {@link #dropDistribution()} is called when the definition left
     *     by the earlier changes has no distribution
     */
    MaterializedTable execute();
}
