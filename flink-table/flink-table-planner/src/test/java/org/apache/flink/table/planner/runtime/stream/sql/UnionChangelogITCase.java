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

package org.apache.flink.table.planner.runtime.stream.sql;

import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.config.ExecutionConfigOptions;
import org.apache.flink.table.planner.factories.TestValuesTableFactory;
import org.apache.flink.test.junit5.MiniClusterExtension;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/** Verifies the final materialized result when a union combines changelog inputs. */
@Timeout(120)
class UnionChangelogITCase {

    @RegisterExtension
    private static final MiniClusterExtension MINI_CLUSTER =
            new MiniClusterExtension(
                    new MiniClusterResourceConfiguration.Builder()
                            .setNumberTaskManagers(1)
                            .setNumberSlotsPerTaskManager(4)
                            .build());

    @AfterEach
    void clearData() {
        TestValuesTableFactory.clearAllData();
    }

    @Test
    void groupedAggregateFirst() throws Exception {
        verifyResult(false);
    }

    @Test
    void globalAggregateFirst() throws Exception {
        verifyResult(true);
    }

    @Test
    void primaryKeySinkWithoutCorrelate() throws Exception {
        final TableEnvironment env = createTableEnvironment();
        env.executeSql(
                "CREATE TABLE sink_pk (shop INT, n BIGINT, PRIMARY KEY (shop) NOT ENFORCED) "
                        + "WITH ('connector' = 'values', 'sink-insert-only' = 'false')");
        env.executeSql(
                        "INSERT INTO sink_pk SELECT shop, n FROM ("
                                + "SELECT shop, COUNT(*) AS n FROM orders GROUP BY shop "
                                + "UNION ALL "
                                + "SELECT 100 AS shop, COUNT(*) AS n FROM orders)")
                .await();

        assertThat(TestValuesTableFactory.getResultsAsStrings("sink_pk"))
                .containsExactlyInAnyOrder(
                        "+I[0, 6666]", "+I[1, 6667]", "+I[2, 6667]", "+I[100, 20000]");
    }

    private static void verifyResult(boolean globalFirst) throws Exception {
        final TableEnvironment env = createTableEnvironment();
        env.executeSql(
                "CREATE TABLE sink (shop INT, x BIGINT) WITH ("
                        + "'connector' = 'values', 'sink-insert-only' = 'false')");

        final String grouped = "SELECT shop, COUNT(*) AS n FROM orders GROUP BY shop";
        final String global = "SELECT 100 AS shop, COUNT(*) AS n FROM orders";
        final String union =
                globalFirst ? global + " UNION ALL " + grouped : grouped + " UNION ALL " + global;
        env.executeSql(
                        "INSERT INTO sink SELECT DISTINCT shop, x FROM ("
                                + union
                                + ") CROSS JOIN UNNEST(ARRAY[n, -n]) AS u(x)")
                .await();

        assertThat(TestValuesTableFactory.getResultsAsStrings("sink"))
                .containsExactlyInAnyOrder(
                        "+I[0, 6666]",
                        "+I[0, -6666]",
                        "+I[1, 6667]",
                        "+I[1, -6667]",
                        "+I[2, 6667]",
                        "+I[2, -6667]",
                        "+I[100, 20000]",
                        "+I[100, -20000]");
    }

    private static TableEnvironment createTableEnvironment() {
        final TableEnvironment env = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
        env.getConfig().set(ExecutionConfigOptions.TABLE_EXEC_RESOURCE_DEFAULT_PARALLELISM, 4);
        env.getConfig().set(RestartStrategyOptions.RESTART_STRATEGY, "none");
        env.executeSql(
                "CREATE TABLE orders (id INT, shop AS MOD(id, 3)) WITH ("
                        + "'connector' = 'datagen', 'number-of-rows' = '20000', "
                        + "'rows-per-second' = '1000000', "
                        + "'fields.id.kind' = 'sequence', "
                        + "'fields.id.start' = '1', 'fields.id.end' = '20000')");
        return env;
    }
}
