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

import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.configuration.StateBackendOptions;
import org.apache.flink.configuration.StateRecoveryOptions;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.core.testutils.CommonTestUtils;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.config.ExecutionConfigOptions;
import org.apache.flink.table.planner.factories.TestValuesTableFactory;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.flink.types.Row;
import org.apache.flink.util.StateMigrationException;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.apache.flink.core.testutils.FlinkAssertions.anyCauseMatches;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests restoring the join state of a SQL job from a savepoint after the columns of a joined table
 * were changed without changing the field types by position.
 */
@ExtendWith(MiniClusterExtension.class)
class RowDataStateRestoreITCase {

    @TempDir private Path savepointDir;

    @AfterEach
    void clearData() {
        TestValuesTableFactory.clearAllData();
    }

    @Test
    void reorderedColumnsOfTheSameTypeAreRejected() throws Exception {
        String savepoint = runUntilSavepoint();

        assertThatThrownBy(() -> restore(savepoint, "id INT NOT NULL, qty INT, price INT"))
                // The message of a rejected keyed state, as opposed to operator state.
                .satisfies(
                        anyCauseMatches(StateMigrationException.class, "The new state serializer"));
    }

    @Test
    void renamedColumnKeepsItsValues() throws Exception {
        String savepoint = runUntilSavepoint();

        restore(savepoint, "id INT NOT NULL, price INT, amount INT");

        assertThat(TestValuesTableFactory.getResultsAsStrings("Result"))
                .containsExactlyInAnyOrder("+I[1, 100, 3, 10]", "+I[2, 200, 5, 20]");
    }

    private String runUntilSavepoint() throws Exception {
        TableEnvironment tEnv = createTableEnvironment(new Configuration());
        // Order 2 precedes order 1, so it is in the join state once order 1 has been joined.
        createTables(
                tEnv,
                "id INT NOT NULL, price INT, qty INT",
                Arrays.asList(Row.of(2, 200, 5), Row.of(1, 100, 3)),
                Collections.singletonList(Row.of(1, 10)),
                false);

        JobClient job = insertJoinResult(tEnv);
        CommonTestUtils.waitUtil(
                () ->
                        TestValuesTableFactory.getResultsAsStrings("Result")
                                .equals(Collections.singletonList("+I[1, 100, 3, 10]")),
                Duration.ofMinutes(1),
                "The first row was not joined in time.");
        String savepoint =
                job.stopWithSavepoint(
                                false,
                                savepointDir.toUri().toString(),
                                SavepointFormatType.CANONICAL)
                        .get();
        TestValuesTableFactory.clearAllData();
        return savepoint;
    }

    private static void restore(String savepoint, String orderColumns) throws Exception {
        Configuration configuration = new Configuration();
        configuration.set(StateRecoveryOptions.SAVEPOINT_PATH, savepoint);
        TableEnvironment tEnv = createTableEnvironment(configuration);
        createTables(
                tEnv,
                orderColumns,
                Collections.emptyList(),
                Collections.singletonList(Row.of(2, 20)),
                true);

        insertJoinResult(tEnv).getJobExecutionResult().get();
    }

    private static TableEnvironment createTableEnvironment(Configuration configuration) {
        configuration.set(StateBackendOptions.STATE_BACKEND, "rocksdb");
        configuration.set(RestartStrategyOptions.RESTART_STRATEGY, "none");
        configuration.set(ExecutionConfigOptions.TABLE_EXEC_RESOURCE_DEFAULT_PARALLELISM, 1);
        return TableEnvironment.create(
                EnvironmentSettings.newInstance()
                        .inStreamingMode()
                        .withConfiguration(configuration)
                        .build());
    }

    private static void createTables(
            TableEnvironment tEnv,
            String orderColumns,
            List<Row> orders,
            List<Row> discounts,
            boolean terminating) {
        createSource(tEnv, "Orders", orderColumns, orders, terminating);
        createSource(tEnv, "Discounts", "id INT NOT NULL, discount INT", discounts, terminating);
        tEnv.executeSql(
                "CREATE TABLE `Result` (id INT, c1 INT, c2 INT, discount INT) "
                        + "WITH ('connector' = 'values')");
    }

    private static void createSource(
            TableEnvironment tEnv,
            String name,
            String columns,
            List<Row> rows,
            boolean terminating) {
        tEnv.executeSql(
                String.format(
                        "CREATE TABLE %s (%s, PRIMARY KEY (id) NOT ENFORCED) WITH ("
                                + "'connector' = 'values', "
                                + "'data-id' = '%s', "
                                + "'runtime-source' = 'NewSource', "
                                + "'terminating' = '%s')",
                        name, columns, TestValuesTableFactory.registerData(rows), terminating));
    }

    private static JobClient insertJoinResult(TableEnvironment tEnv) {
        return tEnv.executeSql(
                        "INSERT INTO `Result` SELECT o.*, d.discount "
                                + "FROM Orders o JOIN Discounts d ON o.id = d.id")
                .getJobClient()
                .get();
    }
}
