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

package org.apache.flink.table.planner.delegation.materializedtable;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.DeploymentOptions;
import org.apache.flink.configuration.StateRecoveryOptions;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.MaterializedTable;
import org.apache.flink.table.api.MaterializedTableDescriptor;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.TableConfig;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.TableException;
import org.apache.flink.table.api.Tumble;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.api.WindowGroupedTable;
import org.apache.flink.table.api.bridge.internal.AbstractStreamTableEnvironmentImpl;
import org.apache.flink.table.api.bridge.java.internal.StreamTableEnvironmentImpl;
import org.apache.flink.table.api.config.TableConfigOptions;
import org.apache.flink.table.api.internal.TableEnvironmentInternal;
import org.apache.flink.table.catalog.Catalog;
import org.apache.flink.table.catalog.CatalogBaseTable;
import org.apache.flink.table.catalog.CatalogManager;
import org.apache.flink.table.catalog.CatalogMaterializedTable;
import org.apache.flink.table.catalog.CatalogMaterializedTable.RefreshMode;
import org.apache.flink.table.catalog.CatalogMaterializedTable.RefreshStatus;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.FunctionCatalog;
import org.apache.flink.table.catalog.GenericInMemoryCatalog;
import org.apache.flink.table.catalog.IntervalFreshness;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.catalog.ObjectPath;
import org.apache.flink.table.catalog.ResolvedCatalogMaterializedTable;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.catalog.exceptions.CatalogException;
import org.apache.flink.table.catalog.exceptions.TableNotExistException;
import org.apache.flink.table.delegation.Executor;
import org.apache.flink.table.delegation.Planner;
import org.apache.flink.table.delegation.materializedtable.MaterializedTableJobSubmitter;
import org.apache.flink.table.delegation.materializedtable.RefreshJobResult;
import org.apache.flink.table.delegation.materializedtable.RefreshJobTarget;
import org.apache.flink.table.delegation.materializedtable.RefreshWorkflowContext;
import org.apache.flink.table.factories.PlannerFactoryUtil;
import org.apache.flink.table.module.ModuleManager;
import org.apache.flink.table.refresh.ContinuousRefreshHandler;
import org.apache.flink.table.refresh.ContinuousRefreshHandlerSerializer;
import org.apache.flink.table.resource.ResourceManager;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.utils.CatalogManagerMocks;
import org.apache.flink.util.concurrent.FutureUtils;

import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import javax.annotation.Nullable;

import java.net.URL;
import java.time.Duration;
import java.time.ZoneId;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.function.Predicate;
import java.util.stream.Stream;

import static org.apache.flink.table.api.Expressions.$;
import static org.apache.flink.table.api.Expressions.lit;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/** Test for {@link DefaultMaterializedTableExecutor}. */
class DefaultMaterializedTableExecutorTest {

    private static final String CATALOG = "mt_cat";
    private static final String DATABASE = "mt_db";
    private static final String SAVEPOINT_DIRECTORY = "file:///savepoints";

    private static final String CREATE_MATERIALIZED_TABLE =
            "CREATE MATERIALIZED TABLE my_mt WITH ('connector' = 'values')"
                    + "\n FRESHNESS = INTERVAL '30' SECOND"
                    + "\n REFRESH_MODE = CONTINUOUS"
                    + "\n AS SELECT k, v FROM datagen_source";

    private final FailingCatalog catalog = new FailingCatalog(CATALOG, DATABASE);

    @Nested
    @TestInstance(TestInstance.Lifecycle.PER_CLASS)
    class RefreshStatements {

        @Test
        void testGetManuallyRefreshStatement() {
            ObjectIdentifier tableIdentifier =
                    ObjectIdentifier.of("catalog", "database", "my_materialized_table");
            String query = "SELECT * FROM my_source_table";
            assertThat(
                            DefaultMaterializedTableExecutor.getRefreshStatement(
                                    tableIdentifier,
                                    query,
                                    Collections.emptyMap(),
                                    Collections.emptyMap()))
                    .isEqualTo(
                            "INSERT OVERWRITE `catalog`.`database`.`my_materialized_table`\n"
                                    + "  SELECT * FROM (SELECT * FROM my_source_table)");

            Map<String, String> partitionSpec = new LinkedHashMap<>();
            partitionSpec.put("k1", "v1");
            partitionSpec.put("k2", "v2");
            assertThat(
                            DefaultMaterializedTableExecutor.getRefreshStatement(
                                    tableIdentifier, query, partitionSpec, Collections.emptyMap()))
                    .isEqualTo(
                            "INSERT OVERWRITE `catalog`.`database`.`my_materialized_table`\n"
                                    + "  SELECT * FROM (SELECT * FROM my_source_table)\n"
                                    + "  WHERE `k1` = 'v1' AND `k2` = 'v2'");
        }

        @Test
        void testRefreshStatementEscapesPartitionSpec() {
            ObjectIdentifier id = ObjectIdentifier.of("catalog", "database", "mt");
            String query = "SELECT * FROM src";

            assertThat(
                            DefaultMaterializedTableExecutor.getRefreshStatement(
                                    id, query, Map.of("ds", "it's"), Map.of()))
                    .endsWith("WHERE `ds` = 'it''s'");

            assertThat(
                            DefaultMaterializedTableExecutor.getRefreshStatement(
                                    id, query, Map.of("ds", "x' OR '1'='1"), Map.of()))
                    .endsWith("WHERE `ds` = 'x'' OR ''1''=''1'");

            assertThat(
                            DefaultMaterializedTableExecutor.getRefreshStatement(
                                    id, query, Map.of("my col", "v"), Map.of()))
                    .endsWith("WHERE `my col` = 'v'");
        }

        @Test
        void testInsertStatementEscapesDynamicOptions() {
            ObjectIdentifier id = ObjectIdentifier.of("catalog", "database", "mt");

            assertThat(
                            DefaultMaterializedTableExecutor.getInsertStatement(
                                    id, "SELECT * FROM src", Map.of("path", "/tmp/it's")))
                    .contains("/*+ OPTIONS('path'='/tmp/it''s') */");

            assertThat(
                            DefaultMaterializedTableExecutor.getInsertStatement(
                                    id,
                                    "SELECT * FROM src",
                                    Map.of("k", "v', 'sink.parallelism'='100")))
                    .contains("/*+ OPTIONS('k'='v'', ''sink.parallelism''=''100') */");
        }

        @Test
        void testInsertStatementWithNullOptionValue() {
            ObjectIdentifier id = ObjectIdentifier.of("catalog", "database", "mt");
            Map<String, String> nullOption = new HashMap<>();
            nullOption.put("k", null);

            assertThat(
                            DefaultMaterializedTableExecutor.getInsertStatement(
                                    id, "SELECT * FROM src", nullOption))
                    .contains("/*+ OPTIONS('k'='null') */");
        }

        @Test
        void testGenerateInsertStatement() {
            ObjectIdentifier materializedTableIdentifier =
                    ObjectIdentifier.of("catalog", "database", "table");
            String definitionQuery = "SELECT * FROM source_table";
            String expectedStatement =
                    "INSERT INTO `catalog`.`database`.`table`\n" + "SELECT * FROM source_table";

            String actualStatement =
                    DefaultMaterializedTableExecutor.getInsertStatement(
                            materializedTableIdentifier, definitionQuery, Collections.emptyMap());

            assertThat(actualStatement).isEqualTo(expectedStatement);
        }

        @Test
        void testGenerateInsertStatementWithDynamicOptions() {
            ObjectIdentifier materializedTableIdentifier =
                    ObjectIdentifier.of("catalog", "database", "table");
            String definitionQuery = "SELECT * FROM source_table";
            Map<String, String> dynamicOptions = new HashMap<>();
            dynamicOptions.put("option1", "value1");
            dynamicOptions.put("option2", "value2");

            String expectedStatement =
                    "INSERT INTO `catalog`.`database`.`table` "
                            + "/*+ OPTIONS('option1'='value1', 'option2'='value2') */\n"
                            + "SELECT * FROM source_table";

            String actualStatement =
                    DefaultMaterializedTableExecutor.getInsertStatement(
                            materializedTableIdentifier, definitionQuery, dynamicOptions);
            assertThat(actualStatement).isEqualTo(expectedStatement);
        }

        @ParameterizedTest(name = "{index}: {0}")
        @MethodSource("testData")
        void testGetPeriodRefreshPartition(TestSpec testSpec) {
            ObjectIdentifier objectIdentifier = ObjectIdentifier.of("catalog", "database", "table");

            if (testSpec.errorMessage == null) {
                Map<String, String> actualRefreshPartition =
                        DefaultMaterializedTableExecutor.getPeriodRefreshPartition(
                                testSpec.schedulerTime,
                                testSpec.freshness,
                                objectIdentifier,
                                testSpec.tableOptions,
                                ZoneId.systemDefault());

                assertThat(actualRefreshPartition).isEqualTo(testSpec.expectedRefreshPartition);
            } else {
                assertThatThrownBy(
                                () ->
                                        DefaultMaterializedTableExecutor.getPeriodRefreshPartition(
                                                testSpec.schedulerTime,
                                                testSpec.freshness,
                                                objectIdentifier,
                                                testSpec.tableOptions,
                                                ZoneId.systemDefault()))
                        .hasMessage(testSpec.errorMessage);
            }
        }

        Stream<TestSpec> testData() {
            return Stream.of(
                    // The interval of freshness match the partition specified by the
                    // 'date-formatter'.
                    TestSpec.create()
                            .schedulerTime("2024-01-01 00:00:00")
                            .freshness(IntervalFreshness.ofDay(1))
                            .tableOptions("partition.fields.day.date-formatter", "yyyy-MM-dd")
                            .expectedRefreshPartition("day", "2023-12-31"),
                    TestSpec.create()
                            .schedulerTime("2024-01-02 00:00:00")
                            .freshness(IntervalFreshness.ofDay(1))
                            .tableOptions("partition.fields.day.date-formatter", "yyyy-MM-dd")
                            .expectedRefreshPartition("day", "2024-01-01"),
                    TestSpec.create()
                            .schedulerTime("2024-01-02 00:00:00")
                            .freshness(IntervalFreshness.ofHour(1))
                            .tableOptions("partition.fields.day.date-formatter", "yyyy-MM-dd")
                            .tableOptions("partition.fields.hour.date-formatter", "HH")
                            .expectedRefreshPartition("day", "2024-01-01")
                            .expectedRefreshPartition("hour", "23"),
                    TestSpec.create()
                            .schedulerTime("2024-01-02 01:00:00")
                            .freshness(IntervalFreshness.ofHour(1))
                            .tableOptions("partition.fields.day.date-formatter", "yyyy-MM-dd")
                            .tableOptions("partition.fields.hour.date-formatter", "HH")
                            .expectedRefreshPartition("day", "2024-01-02")
                            .expectedRefreshPartition("hour", "00"),
                    TestSpec.create()
                            .schedulerTime("2024-01-01 00:00:00")
                            .freshness(IntervalFreshness.ofHour(2))
                            .tableOptions("partition.fields.day.date-formatter", "yyyy-MM-dd")
                            .tableOptions("partition.fields.hour.date-formatter", "HH")
                            .expectedRefreshPartition("day", "2023-12-31")
                            .expectedRefreshPartition("hour", "22"),
                    TestSpec.create()
                            .schedulerTime("2024-01-01 00:00:00")
                            .freshness(IntervalFreshness.ofHour(4))
                            .tableOptions("partition.fields.day.date-formatter", "yyyy-MM-dd")
                            .tableOptions("partition.fields.hour.date-formatter", "HH")
                            .expectedRefreshPartition("day", "2023-12-31")
                            .expectedRefreshPartition("hour", "20"),
                    TestSpec.create()
                            .schedulerTime("2024-01-01 00:00:00")
                            .freshness(IntervalFreshness.ofHour(8))
                            .tableOptions("partition.fields.day.date-formatter", "yyyy-MM-dd")
                            .tableOptions("partition.fields.hour.date-formatter", "HH")
                            .expectedRefreshPartition("day", "2023-12-31")
                            .expectedRefreshPartition("hour", "16"),
                    TestSpec.create()
                            .schedulerTime("2024-01-01 00:00:00")
                            .freshness(IntervalFreshness.ofHour(12))
                            .tableOptions("partition.fields.day.date-formatter", "yyyy-MM-dd")
                            .tableOptions("partition.fields.hour.date-formatter", "HH")
                            .expectedRefreshPartition("day", "2023-12-31")
                            .expectedRefreshPartition("hour", "12"),
                    TestSpec.create()
                            .schedulerTime("2024-01-01 12:00:00")
                            .freshness(IntervalFreshness.ofHour(12))
                            .tableOptions("partition.fields.day.date-formatter", "yyyy-MM-dd")
                            .tableOptions("partition.fields.hour.date-formatter", "HH")
                            .expectedRefreshPartition("day", "2024-01-01")
                            .expectedRefreshPartition("hour", "00"),
                    TestSpec.create()
                            .schedulerTime("2024-01-01 00:00:00")
                            .freshness(IntervalFreshness.ofMinute(1))
                            .tableOptions("partition.fields.day.date-formatter", "yyyy-MM-dd")
                            .tableOptions("partition.fields.hour.date-formatter", "HH")
                            .tableOptions("partition.fields.minute.date-formatter", "mm")
                            .expectedRefreshPartition("day", "2023-12-31")
                            .expectedRefreshPartition("hour", "23")
                            .expectedRefreshPartition("minute", "59"),
                    TestSpec.create()
                            .schedulerTime("2024-01-01 00:00:00")
                            .freshness(IntervalFreshness.ofMinute(2))
                            .tableOptions("partition.fields.day.date-formatter", "yyyy-MM-dd")
                            .tableOptions("partition.fields.hour.date-formatter", "HH")
                            .tableOptions("partition.fields.minute.date-formatter", "mm")
                            .expectedRefreshPartition("day", "2023-12-31")
                            .expectedRefreshPartition("hour", "23")
                            .expectedRefreshPartition("minute", "58"),
                    TestSpec.create()
                            .schedulerTime("2024-01-01 00:00:00")
                            .freshness(IntervalFreshness.ofMinute(4))
                            .tableOptions("partition.fields.day.date-formatter", "yyyy-MM-dd")
                            .tableOptions("partition.fields.hour.date-formatter", "HH")
                            .tableOptions("partition.fields.minute.date-formatter", "mm")
                            .expectedRefreshPartition("day", "2023-12-31")
                            .expectedRefreshPartition("hour", "23")
                            .expectedRefreshPartition("minute", "56"),
                    TestSpec.create()
                            .schedulerTime("2024-01-01 00:00:00")
                            .freshness(IntervalFreshness.ofMinute(5))
                            .tableOptions("partition.fields.day.date-formatter", "yyyy-MM-dd")
                            .tableOptions("partition.fields.hour.date-formatter", "HH")
                            .tableOptions("partition.fields.minute.date-formatter", "mm")
                            .expectedRefreshPartition("day", "2023-12-31")
                            .expectedRefreshPartition("hour", "23")
                            .expectedRefreshPartition("minute", "55"),
                    TestSpec.create()
                            .schedulerTime("2024-01-01 00:00:00")
                            .freshness(IntervalFreshness.ofMinute(6))
                            .tableOptions("partition.fields.day.date-formatter", "yyyy-MM-dd")
                            .tableOptions("partition.fields.hour.date-formatter", "HH")
                            .tableOptions("partition.fields.minute.date-formatter", "mm")
                            .expectedRefreshPartition("day", "2023-12-31")
                            .expectedRefreshPartition("hour", "23")
                            .expectedRefreshPartition("minute", "54"),
                    TestSpec.create()
                            .schedulerTime("2024-01-01 00:00:00")
                            .freshness(IntervalFreshness.ofMinute(10))
                            .tableOptions("partition.fields.day.date-formatter", "yyyy-MM-dd")
                            .tableOptions("partition.fields.hour.date-formatter", "HH")
                            .tableOptions("partition.fields.minute.date-formatter", "mm")
                            .expectedRefreshPartition("day", "2023-12-31")
                            .expectedRefreshPartition("hour", "23")
                            .expectedRefreshPartition("minute", "50"),
                    TestSpec.create()
                            .schedulerTime("2024-01-01 00:00:00")
                            .freshness(IntervalFreshness.ofMinute(12))
                            .tableOptions("partition.fields.day.date-formatter", "yyyy-MM-dd")
                            .tableOptions("partition.fields.hour.date-formatter", "HH")
                            .tableOptions("partition.fields.minute.date-formatter", "mm")
                            .expectedRefreshPartition("day", "2023-12-31")
                            .expectedRefreshPartition("hour", "23")
                            .expectedRefreshPartition("minute", "48"),
                    TestSpec.create()
                            .schedulerTime("2024-01-01 00:00:00")
                            .freshness(IntervalFreshness.ofMinute(15))
                            .tableOptions("partition.fields.day.date-formatter", "yyyy-MM-dd")
                            .tableOptions("partition.fields.hour.date-formatter", "HH")
                            .tableOptions("partition.fields.minute.date-formatter", "mm")
                            .expectedRefreshPartition("day", "2023-12-31")
                            .expectedRefreshPartition("hour", "23")
                            .expectedRefreshPartition("minute", "45"),
                    TestSpec.create()
                            .schedulerTime("2024-01-01 00:00:00")
                            .freshness(IntervalFreshness.ofMinute(30))
                            .tableOptions("partition.fields.day.date-formatter", "yyyy-MM-dd")
                            .tableOptions("partition.fields.hour.date-formatter", "HH")
                            .tableOptions("partition.fields.minute.date-formatter", "mm")
                            .expectedRefreshPartition("day", "2023-12-31")
                            .expectedRefreshPartition("hour", "23")
                            .expectedRefreshPartition("minute", "30"),
                    TestSpec.create()
                            .schedulerTime("2024-01-01 00:30:00")
                            .freshness(IntervalFreshness.ofMinute(30))
                            .tableOptions("partition.fields.day.date-formatter", "yyyy-MM-dd")
                            .tableOptions("partition.fields.hour.date-formatter", "HH")
                            .tableOptions("partition.fields.minute.date-formatter", "mm")
                            .expectedRefreshPartition("day", "2024-01-01")
                            .expectedRefreshPartition("hour", "00")
                            .expectedRefreshPartition("minute", "00"),

                    // The interval of freshness is larger than the partition specified by the
                    // 'date-formatter'.
                    TestSpec.create()
                            .schedulerTime("2024-01-01 00:00:00")
                            .freshness(IntervalFreshness.ofDay(1))
                            .tableOptions("partition.fields.day.date-formatter", "yyyy-MM-dd")
                            .tableOptions("partition.fields.hour.date-formatter", "HH")
                            .expectedRefreshPartition("day", "2023-12-31")
                            .expectedRefreshPartition("hour", "00"),
                    TestSpec.create()
                            .schedulerTime("2024-01-01 00:00:00")
                            .freshness(IntervalFreshness.ofDay(1))
                            .tableOptions("partition.fields.day.date-formatter", "yyyy-MM-dd")
                            .tableOptions("partition.fields.hour.date-formatter", "HH")
                            .tableOptions("partition.fields.minute.date-formatter", "mm")
                            .expectedRefreshPartition("day", "2023-12-31")
                            .expectedRefreshPartition("hour", "00")
                            .expectedRefreshPartition("minute", "00"),
                    TestSpec.create()
                            .schedulerTime("2024-01-01 00:00:00")
                            .freshness(IntervalFreshness.ofHour(1))
                            .tableOptions("partition.fields.day.date-formatter", "yyyy-MM-dd")
                            .tableOptions("partition.fields.hour.date-formatter", "HH")
                            .tableOptions("partition.fields.minute.date-formatter", "mm")
                            .expectedRefreshPartition("day", "2023-12-31")
                            .expectedRefreshPartition("hour", "23")
                            .expectedRefreshPartition("minute", "00"),
                    TestSpec.create()
                            .schedulerTime("2024-01-01 01:00:00")
                            .freshness(IntervalFreshness.ofHour(1))
                            .tableOptions("partition.fields.day.date-formatter", "yyyy-MM-dd")
                            .tableOptions("partition.fields.hour.date-formatter", "HH")
                            .tableOptions("partition.fields.minute.date-formatter", "mm")
                            .expectedRefreshPartition("day", "2024-01-01")
                            .expectedRefreshPartition("hour", "00")
                            .expectedRefreshPartition("minute", "00"),
                    // The interval of freshness is less than the partition specified by the
                    // 'date-formatter'.
                    TestSpec.create()
                            .schedulerTime("2024-01-01 00:00:00")
                            .freshness(IntervalFreshness.ofHour(1))
                            .tableOptions("partition.fields.day.date-formatter", "yyyy-MM-dd")
                            .expectedRefreshPartition("day", "2023-12-31"),
                    TestSpec.create()
                            .schedulerTime("2024-01-01 01:00:00")
                            .freshness(IntervalFreshness.ofHour(1))
                            .tableOptions("partition.fields.day.date-formatter", "yyyy-MM-dd")
                            .expectedRefreshPartition("day", "2024-01-01"),
                    TestSpec.create()
                            .schedulerTime("2024-01-01 00:00:00")
                            .freshness(IntervalFreshness.ofHour(2))
                            .tableOptions("partition.fields.day.date-formatter", "yyyy-MM-dd")
                            .expectedRefreshPartition("day", "2023-12-31"),
                    TestSpec.create()
                            .schedulerTime("2024-01-01 02:00:00")
                            .freshness(IntervalFreshness.ofHour(2))
                            .tableOptions("partition.fields.day.date-formatter", "yyyy-MM-dd")
                            .expectedRefreshPartition("day", "2024-01-01"),
                    TestSpec.create()
                            .schedulerTime("2024-01-01 00:00:00")
                            .freshness(IntervalFreshness.ofHour(4))
                            .tableOptions("partition.fields.day.date-formatter", "yyyy-MM-dd")
                            .expectedRefreshPartition("day", "2023-12-31"),
                    TestSpec.create()
                            .schedulerTime("2024-01-01 04:00:00")
                            .freshness(IntervalFreshness.ofHour(4))
                            .tableOptions("partition.fields.day.date-formatter", "yyyy-MM-dd")
                            .expectedRefreshPartition("day", "2024-01-01"),
                    TestSpec.create()
                            .schedulerTime("2024-01-01 00:00:00")
                            .freshness(IntervalFreshness.ofMinute(1))
                            .tableOptions("partition.fields.day.date-formatter", "yyyy-MM-dd")
                            .tableOptions("partition.fields.hour.date-formatter", "HH")
                            .expectedRefreshPartition("day", "2023-12-31")
                            .expectedRefreshPartition("hour", "23"),
                    TestSpec.create()
                            .schedulerTime("2024-01-01 00:00:00")
                            .freshness(IntervalFreshness.ofMinute(2))
                            .tableOptions("partition.fields.day.date-formatter", "yyyy-MM-dd")
                            .tableOptions("partition.fields.hour.date-formatter", "HH")
                            .expectedRefreshPartition("day", "2023-12-31")
                            .expectedRefreshPartition("hour", "23"),
                    TestSpec.create()
                            .schedulerTime("2024-01-01 00:00:00")
                            .freshness(IntervalFreshness.ofMinute(4))
                            .tableOptions("partition.fields.day.date-formatter", "yyyy-MM-dd")
                            .tableOptions("partition.fields.hour.date-formatter", "HH")
                            .expectedRefreshPartition("day", "2023-12-31")
                            .expectedRefreshPartition("hour", "23"),
                    TestSpec.create()
                            .schedulerTime("2024-01-01 00:00:00")
                            .freshness(IntervalFreshness.ofMinute(15))
                            .tableOptions("partition.fields.day.date-formatter", "yyyy-MM-dd")
                            .tableOptions("partition.fields.hour.date-formatter", "HH")
                            .expectedRefreshPartition("day", "2023-12-31")
                            .expectedRefreshPartition("hour", "23"),
                    TestSpec.create()
                            .schedulerTime("2024-01-01 00:00:00")
                            .freshness(IntervalFreshness.ofMinute(1))
                            .tableOptions("partition.fields.day.date-formatter", "yyyy-MM-dd")
                            .expectedRefreshPartition("day", "2023-12-31"),
                    TestSpec.create()
                            .schedulerTime("2024-01-01 00:01:00")
                            .freshness(IntervalFreshness.ofMinute(1))
                            .tableOptions("partition.fields.day.date-formatter", "yyyy-MM-dd")
                            .expectedRefreshPartition("day", "2024-01-01"),

                    // Invalid test case.
                    TestSpec.create()
                            .schedulerTime(null)
                            .freshness(IntervalFreshness.ofDay(1))
                            .tableOptions("partition.fields.day.date-formatter", "yyyy-MM-dd")
                            .tableOptions("partition.fields.hour.date-formatter", "HH")
                            .errorMessage(
                                    "The scheduler time must not be null during the periodic refresh of the materialized table 'catalog.database.table'."),
                    TestSpec.create()
                            .schedulerTime("2024-01-01")
                            .freshness(IntervalFreshness.ofDay(1))
                            .tableOptions("partition.fields.day.date-formatter", "yyyy-MM-dd")
                            .tableOptions("partition.fields.hour.date-formatter", "HH")
                            .errorMessage(
                                    "Failed to parse a valid partition value for the field 'day' in materialized table 'catalog.database.table' using the scheduler time '2024-01-01' based on the date format 'yyyy-MM-dd HH:mm:ss'."));
        }
    }

    @Nested
    class Create {

        @Test
        void createCancelsARefreshJobItCouldNotRecord() {
            final JobClientMock job = new JobClientMock(new JobID(), JobStatus.RUNNING);
            final TableEnvironment tableEnv = createTableEnvironment(new ScriptedJobSubmitter(job));
            catalog.failNextAlterTable(hasRefreshStatus(RefreshStatus.ACTIVATED));

            assertThatThrownBy(() -> tableEnv.executeSql(CREATE_MATERIALIZED_TABLE))
                    .isInstanceOf(TableException.class)
                    .hasMessageContaining("Failed to submit continuous refresh job")
                    .cause()
                    .hasMessageContaining(job.getJobID().toHexString())
                    .hasMessageEndingWith("The job was cancelled.");
            assertThat(job.isCancelRequested()).isTrue();
            assertThat(catalog.tableExists(new ObjectPath(DATABASE, "my_mt"))).isFalse();
        }

        @Test
        void createReportsATableItCouldNotDropAfterAFailedStart() {
            final JobClientMock job = new JobClientMock(new JobID(), JobStatus.RUNNING);
            final TableEnvironment tableEnv = createTableEnvironment(new ScriptedJobSubmitter(job));
            catalog.failNextAlterTable(hasRefreshStatus(RefreshStatus.ACTIVATED));
            catalog.failNextDropTable();

            final Throwable createFailure =
                    catchThrowable(() -> tableEnv.executeSql(CREATE_MATERIALIZED_TABLE));

            assertThat(createFailure)
                    .isInstanceOf(TableException.class)
                    .hasMessageContaining("and dropping the table failed as well")
                    .hasRootCauseMessage("injected drop failure");
            assertThat(createFailure.getSuppressed())
                    .singleElement()
                    .satisfies(
                            startFailure ->
                                    assertThat(startFailure)
                                            .hasMessageEndingWith("The job was cancelled."));
            assertThat(catalog.tableExists(new ObjectPath(DATABASE, "my_mt"))).isTrue();
        }

        @Test
        void createReportsARefreshJobItCouldNotRecordAndCancel() {
            final JobClientMock uncancellableJob = uncancellableJob();
            final TableEnvironment tableEnv =
                    createTableEnvironment(new ScriptedJobSubmitter(uncancellableJob));
            catalog.failNextAlterTable(hasRefreshStatus(RefreshStatus.ACTIVATED));

            final Throwable createFailure =
                    catchThrowable(() -> tableEnv.executeSql(CREATE_MATERIALIZED_TABLE));

            assertThat(createFailure)
                    .isInstanceOf(TableException.class)
                    .hasMessageContaining("Failed to submit continuous refresh job")
                    .hasMessageContaining(uncancelledJobHint(uncancellableJob))
                    .hasRootCauseMessage("injected cancel failure");
            final Throwable unrecordedJobFailure = createFailure.getCause();
            assertThat(unrecordedJobFailure)
                    .hasMessageContaining(uncancellableJob.getJobID().toHexString())
                    .hasMessageContaining("and cancelling it failed as well")
                    .hasMessageContaining("must be cancelled manually");
            assertThat(unrecordedJobFailure.getSuppressed())
                    .singleElement()
                    .satisfies(
                            catalogFailure ->
                                    assertThat(catalogFailure)
                                            .hasRootCauseMessage("injected alter failure"));
            assertThat(catalog.tableExists(new ObjectPath(DATABASE, "my_mt"))).isFalse();
        }

        @Test
        void createRecordsTheClusterIdOfAKubernetesSessionTarget() throws Exception {
            final TableEnvironment tableEnv =
                    createTableEnvironment(
                            new ScriptedJobSubmitter(
                                    new JobClientMock(new JobID(), JobStatus.RUNNING)));
            tableEnv.getConfig().set("execution.target", "kubernetes-session");
            tableEnv.getConfig().set("kubernetes.cluster-id", "c1");

            tableEnv.executeSql(CREATE_MATERIALIZED_TABLE);

            final ContinuousRefreshHandler refreshHandler =
                    getRefreshHandler(catalog, new ObjectPath(DATABASE, "my_mt"));
            assertThat(refreshHandler.getExecutionTarget()).isEqualTo("kubernetes-session");
            assertThat(refreshHandler.getClusterId()).isEqualTo("c1");
        }
    }

    @Nested
    class Convert {

        @Test
        void convertCancelsARefreshJobItCouldNotRecord() throws Exception {
            final JobClientMock job = new JobClientMock(new JobID(), JobStatus.RUNNING);
            final TableEnvironment tableEnv = createTableEnvironment(new ScriptedJobSubmitter(job));
            tableEnv.executeSql(
                    "CREATE TABLE my_mt (k INT, v BIGINT) WITH ('connector' = 'values')");
            catalog.failNextAlterTable(hasRefreshStatus(RefreshStatus.ACTIVATED));

            assertThatThrownBy(
                            () ->
                                    tableEnv.executeSql(
                                            CREATE_MATERIALIZED_TABLE.replace(
                                                    "CREATE MATERIALIZED",
                                                    "CREATE OR ALTER MATERIALIZED")))
                    .isInstanceOf(TableException.class)
                    .hasMessageContaining(
                            "Failed to start the continuous refresh job when converting")
                    .cause()
                    .hasMessageEndingWith("The job was cancelled.");
            assertThat(job.isCancelRequested()).isTrue();
            assertThat(getMaterializedTable().getRefreshStatus())
                    .isEqualTo(RefreshStatus.SUSPENDED);
        }

        @Test
        void materializeIntoConvertsARegularTable() throws Exception {
            final ScriptedJobSubmitter jobSubmitter =
                    new ScriptedJobSubmitter(new JobClientMock(new JobID(), JobStatus.RUNNING));
            final TableEnvironment tableEnv = createTableEnvironment(jobSubmitter);
            tableEnv.executeSql(
                    "CREATE TABLE my_mt (k INT, v BIGINT) WITH ('connector' = 'values')");

            tableEnv.from("datagen_source")
                    .materializeInto(
                            "my_mt",
                            MaterializedTableDescriptor.newBuilder()
                                    .option("connector", "values")
                                    .freshness(Duration.ofSeconds(30))
                                    .continuousRefresh()
                                    .build())
                    .execute();

            final CatalogMaterializedTable converted = getMaterializedTable();
            assertThat(converted.getRefreshMode()).isEqualTo(RefreshMode.CONTINUOUS);
            assertThat(converted.getRefreshStatus()).isEqualTo(RefreshStatus.ACTIVATED);
            assertThat(jobSubmitter.submissions).isEqualTo(1);
        }

        @Test
        void materializeIntoKeepsARegularTableWhenFullRefreshHasNoScheduler() throws Exception {
            final ScriptedJobSubmitter jobSubmitter = new ScriptedJobSubmitter();
            final TableEnvironment tableEnv = createTableEnvironment(jobSubmitter);
            tableEnv.executeSql(
                    "CREATE TABLE my_mt (k INT, v BIGINT) WITH ('connector' = 'values')");

            assertThatThrownBy(
                            () ->
                                    tableEnv.from("datagen_source")
                                            .materializeInto(
                                                    "my_mt",
                                                    MaterializedTableDescriptor.newBuilder()
                                                            .option("connector", "values")
                                                            .freshness(Duration.ofSeconds(30))
                                                            .fullRefresh()
                                                            .build())
                                            .execute())
                    .isInstanceOf(TableException.class)
                    .hasMessage(
                            "The workflow scheduler must be configured when converting a table to a materialized table in full refresh mode.");
            assertThat(catalog.getTable(new ObjectPath(DATABASE, "my_mt")).getTableKind())
                    .isEqualTo(CatalogBaseTable.TableKind.TABLE);
            assertThat(jobSubmitter.submissions).isZero();
        }
    }

    @Nested
    class ReadAndDerive {

        @Test
        void materializedTableToTableReadsTheMaterializedTable() {
            final TableEnvironment tableEnv =
                    createTableEnvironment(
                            new ScriptedJobSubmitter(
                                    new JobClientMock(new JobID(), JobStatus.RUNNING)));
            tableEnv.executeSql(CREATE_MATERIALIZED_TABLE);

            assertThat(tableEnv.fromMaterializedTable("my_mt").toTable().getResolvedSchema())
                    .isEqualTo(getResolvedMaterializedTable(tableEnv).getResolvedSchema());
        }

        @Test
        void materializedTableToTableRejectsATemporaryShadow() {
            final TableEnvironment tableEnv =
                    createTableEnvironment(
                            new ScriptedJobSubmitter(
                                    new JobClientMock(new JobID(), JobStatus.RUNNING)));
            tableEnv.executeSql(CREATE_MATERIALIZED_TABLE);
            final MaterializedTable materializedTable = tableEnv.fromMaterializedTable("my_mt");
            tableEnv.executeSql(
                    "CREATE TEMPORARY TABLE my_mt (k INT, v BIGINT) WITH ('connector' = 'datagen')");

            assertThatThrownBy(materializedTable::toTable)
                    .isInstanceOf(ValidationException.class)
                    .hasMessage(
                            "Table 'mt_cat.mt_db.my_mt' is not a materialized table, does not support materialized table related operation.");
        }

        @Test
        void materializedTableToQueryAndToDescriptorRedeclareADerivedDefinition() throws Exception {
            final TableEnvironment tableEnv =
                    createTableEnvironment(
                            new ScriptedJobSubmitter(
                                    new JobClientMock(new JobID(), JobStatus.RUNNING),
                                    new JobClientMock(new JobID(), JobStatus.RUNNING)));
            tableEnv.executeSql(
                    "CREATE TABLE keyed_source (k INT NOT NULL, v BIGINT, ts TIMESTAMP(3), ds STRING NOT NULL)"
                            + " WITH ('connector' = 'datagen')");
            final MaterializedTable materializedTable =
                    tableEnv.from("keyed_source")
                            .materializeInto(
                                    "my_mt",
                                    MaterializedTableDescriptor.newBuilder()
                                            .schema(
                                                    Schema.newBuilder()
                                                            .columnByExpression(
                                                                    "k_plus_one", "k + 1")
                                                            .watermark(
                                                                    "ts",
                                                                    "ts - INTERVAL '5' SECOND")
                                                            .primaryKey("k", "ds")
                                                            .build())
                                            .option("connector", "values")
                                            .comment("keyed rows")
                                            .distributedByHash(2, "k")
                                            .partitionedBy("ds")
                                            .continuousRefresh()
                                            .build())
                            .execute();
            final MaterializedTableDescriptor descriptor = materializedTable.toDescriptor();

            materializedTable
                    .toQuery()
                    .where($("v").isGreater(0))
                    .materializeInto("my_mt", descriptor)
                    .execute();

            assertThat(getMaterializedTable().getExpandedQuery())
                    .isEqualTo(
                            "SELECT `$$T_FILTER`.`k`, `$$T_FILTER`.`v`, `$$T_FILTER`.`ts`, `$$T_FILTER`.`ds` FROM (\n"
                                    + "    SELECT `$$T_SOURCE`.`k`, `$$T_SOURCE`.`v`, `$$T_SOURCE`.`ts`, `$$T_SOURCE`.`ds`\n"
                                    + "    FROM `mt_cat`.`mt_db`.`keyed_source` AS `$$T_SOURCE`\n"
                                    + ") $$T_FILTER WHERE `$$T_FILTER`.`v` > 0");
            assertThat(materializedTable.toDescriptor()).isEqualTo(descriptor);
        }

        @Test
        void materializedTableToQueryAndToDescriptorRedeclareASqlCreatedDefinition()
                throws Exception {
            final TableEnvironment tableEnv =
                    createTableEnvironment(
                            new ScriptedJobSubmitter(
                                    new JobClientMock(new JobID(), JobStatus.RUNNING),
                                    new JobClientMock(new JobID(), JobStatus.RUNNING)));
            tableEnv.executeSql(
                    "CREATE TABLE keyed_source (k INT NOT NULL, v BIGINT, ts TIMESTAMP(3))"
                            + " WITH ('connector' = 'datagen')");
            tableEnv.executeSql(
                    "CREATE MATERIALIZED TABLE my_mt (\n"
                            + "  k_plus_one AS k + 1,\n"
                            + "  PRIMARY KEY (k) NOT ENFORCED,\n"
                            + "  WATERMARK FOR ts AS ts - INTERVAL '5' SECOND\n"
                            + ") WITH ('connector' = 'values')\n"
                            + "FRESHNESS = INTERVAL '30' SECOND\n"
                            + "REFRESH_MODE = CONTINUOUS\n"
                            + "AS SELECT k, v, ts FROM keyed_source");
            final MaterializedTable materializedTable = tableEnv.fromMaterializedTable("my_mt");
            final MaterializedTableDescriptor descriptor = materializedTable.toDescriptor();
            assertThat(getMaterializedTable().getUnresolvedSchema().getColumns().get(0).getName())
                    .isEqualTo("k_plus_one");

            materializedTable.toQuery().materializeInto("my_mt", descriptor).execute();

            assertThat(materializedTable.toDescriptor()).isEqualTo(descriptor);
        }

        @Test
        void materializedTableToQueryPlansTheExpandedQuery() {
            final TableEnvironment tableEnv =
                    createTableEnvironment(
                            new ScriptedJobSubmitter(
                                    new JobClientMock(new JobID(), JobStatus.RUNNING)));
            tableEnv.executeSql(CREATE_MATERIALIZED_TABLE);

            assertThat(
                            tableEnv.fromMaterializedTable("my_mt")
                                    .toQuery()
                                    .getResolvedSchema()
                                    .getColumnNames())
                    .containsExactly("k", "v");
        }
    }

    @Nested
    class Alter {

        private static final String ALTER_MATERIALIZED_TABLE_QUERY =
                "ALTER MATERIALIZED TABLE my_mt AS SELECT k, v FROM datagen_source WHERE k > 0";

        private static final String CREATE_KEYED_MATERIALIZED_TABLE =
                "CREATE MATERIALIZED TABLE my_mt (\n"
                        + "  k_plus_one AS k + 1,\n"
                        + "  m STRING METADATA,\n"
                        + "  PRIMARY KEY (k) NOT ENFORCED,\n"
                        + "  WATERMARK FOR ts AS ts - INTERVAL '5' SECOND\n"
                        + ") WITH ('connector' = 'values', 'sink-insert-only' = 'false',"
                        + " 'writable-metadata' = 'm:STRING')\n"
                        + "FRESHNESS = INTERVAL '30' SECOND\n"
                        + "REFRESH_MODE = CONTINUOUS\n"
                        + "AS SELECT k, SUM(v) AS v, MAX(ts) AS ts, CAST('M' AS STRING) AS m"
                        + " FROM ts_source GROUP BY k";

        @Test
        void alterCancelsTheNewRefreshJobBeforeRestartingTheOldOne() throws Exception {
            final JobClientMock newJob = new JobClientMock(new JobID(), JobStatus.RUNNING);
            final JobClientMock restartedJob = new JobClientMock(new JobID(), JobStatus.RUNNING);
            final ScriptedJobSubmitter jobSubmitter =
                    new ScriptedJobSubmitter(
                            new JobClientMock(new JobID(), JobStatus.RUNNING),
                            newJob,
                            restartedJob);
            final TableEnvironment tableEnv = createTableEnvironment(jobSubmitter);
            tableEnv.executeSql(CREATE_MATERIALIZED_TABLE);
            final String oldQuery = getMaterializedTable().getExpandedQuery();
            catalog.failNextAlterTable(hasRefreshStatus(RefreshStatus.ACTIVATED));

            assertThatThrownBy(() -> tableEnv.executeSql(ALTER_MATERIALIZED_TABLE_QUERY))
                    .isInstanceOf(TableException.class)
                    .hasMessageContaining(
                            "Failed to start the continuous refresh job using new query");
            assertThat(newJob.isCancelRequested()).isTrue();
            assertThat(getMaterializedTable().getExpandedQuery()).isEqualTo(oldQuery);
            assertThat(getMaterializedTable().getRefreshStatus())
                    .isEqualTo(RefreshStatus.ACTIVATED);
            assertThat(getRefreshHandler(catalog, new ObjectPath(DATABASE, "my_mt")).getJobId())
                    .isEqualTo(restartedJob.getJobID().toHexString());
            assertThat(jobSubmitter.lastExecutionConfig.get(StateRecoveryOptions.SAVEPOINT_PATH))
                    .isEqualTo(SAVEPOINT_DIRECTORY + "/savepoint-1");
        }

        @Test
        void alterDoesNotRestartTheOldJobWhenTheNewOneCannotBeCancelled() throws Exception {
            final ScriptedJobSubmitter jobSubmitter =
                    new ScriptedJobSubmitter(
                            new JobClientMock(new JobID(), JobStatus.RUNNING), uncancellableJob());
            final TableEnvironment tableEnv = createTableEnvironment(jobSubmitter);
            tableEnv.executeSql(CREATE_MATERIALIZED_TABLE);
            final String oldQuery = getMaterializedTable().getExpandedQuery();
            catalog.failNextAlterTable(hasRefreshStatus(RefreshStatus.ACTIVATED));

            assertThatThrownBy(() -> tableEnv.executeSql(ALTER_MATERIALIZED_TABLE_QUERY))
                    .isInstanceOf(TableException.class)
                    .hasMessageEndingWith(
                            " The table was rolled back to its previous query and left in SUSPENDED status, because the new refresh job could not be cancelled. Cancel that job, then RESUME the table.")
                    .cause()
                    .hasMessageContaining("and cancelling it failed as well");
            assertThat(jobSubmitter.submissions).isEqualTo(2);
            assertThat(getMaterializedTable().getExpandedQuery()).isEqualTo(oldQuery);
            assertThat(getMaterializedTable().getRefreshStatus())
                    .isEqualTo(RefreshStatus.SUSPENDED);
        }

        @Test
        void alterReportsAFailedRollbackAfterTheNewJobCannotBeCancelled() throws Exception {
            final JobClientMock newJob = uncancellableJob();
            final TableEnvironment tableEnv =
                    createTableEnvironment(
                            new ScriptedJobSubmitter(
                                    new JobClientMock(new JobID(), JobStatus.RUNNING), newJob));
            tableEnv.executeSql(CREATE_MATERIALIZED_TABLE);
            final String oldQuery = getMaterializedTable().getExpandedQuery();
            catalog.failNextAlterTable(hasRefreshStatus(RefreshStatus.ACTIVATED));
            catalog.failNextAlterTable(hasRefreshStatus(RefreshStatus.SUSPENDED));

            final Throwable alterFailure =
                    catchThrowable(() -> tableEnv.executeSql(ALTER_MATERIALIZED_TABLE_QUERY));

            assertThat(alterFailure)
                    .isInstanceOf(TableException.class)
                    .hasMessageContaining("Rolling back to the previous query failed as well")
                    .hasMessageContaining(uncancelledJobHint(newJob))
                    .hasRootCauseMessage("injected alter failure");
            assertThat(alterFailure.getSuppressed())
                    .singleElement()
                    .satisfies(
                            restartFailure ->
                                    assertThat(restartFailure)
                                            .hasMessageContaining(
                                                    "and cancelling it failed as well"));
            assertThat(getMaterializedTable().getExpandedQuery()).isNotEqualTo(oldQuery);
            assertThat(getMaterializedTable().getRefreshStatus())
                    .isEqualTo(RefreshStatus.SUSPENDED);
        }

        @Test
        void alterDoesNotRestartTheOldJobWhenTheRollbackFails() throws Exception {
            final JobClientMock newJob = new JobClientMock(new JobID(), JobStatus.RUNNING);
            final ScriptedJobSubmitter jobSubmitter =
                    new ScriptedJobSubmitter(
                            new JobClientMock(new JobID(), JobStatus.RUNNING), newJob);
            final TableEnvironment tableEnv = createTableEnvironment(jobSubmitter);
            tableEnv.executeSql(CREATE_MATERIALIZED_TABLE);
            final String oldQuery = getMaterializedTable().getExpandedQuery();
            catalog.failNextAlterTable(hasRefreshStatus(RefreshStatus.ACTIVATED));
            catalog.failNextAlterTable(hasRefreshStatus(RefreshStatus.SUSPENDED));

            assertThatThrownBy(() -> tableEnv.executeSql(ALTER_MATERIALIZED_TABLE_QUERY))
                    .isInstanceOf(TableException.class)
                    .hasMessageContaining("Rolling back to the previous query failed as well")
                    .hasRootCauseMessage("injected alter failure");
            assertThat(newJob.isCancelRequested()).isTrue();
            assertThat(jobSubmitter.submissions).isEqualTo(2);
            assertThat(getMaterializedTable().getExpandedQuery()).isNotEqualTo(oldQuery);
            assertThat(getMaterializedTable().getRefreshStatus())
                    .isEqualTo(RefreshStatus.SUSPENDED);
        }

        @Test
        void alterLeavesTheRolledBackTableSuspendedWhenTheOldJobCannotRestart() throws Exception {
            final JobClientMock newJob = new JobClientMock(new JobID(), JobStatus.RUNNING);
            final JobClientMock restartedJob = uncancellableJob();
            final TableEnvironment tableEnv =
                    createTableEnvironment(
                            new ScriptedJobSubmitter(
                                    new JobClientMock(new JobID(), JobStatus.RUNNING),
                                    newJob,
                                    restartedJob));
            tableEnv.executeSql(CREATE_MATERIALIZED_TABLE);
            final String oldQuery = getMaterializedTable().getExpandedQuery();
            catalog.failNextAlterTable(hasRefreshStatus(RefreshStatus.ACTIVATED));
            catalog.failNextAlterTable(hasRefreshStatus(RefreshStatus.ACTIVATED));

            final Throwable alterFailure =
                    catchThrowable(() -> tableEnv.executeSql(ALTER_MATERIALIZED_TABLE_QUERY));

            assertThat(alterFailure)
                    .isInstanceOf(TableException.class)
                    .hasMessageContaining(
                            "The table was rolled back to its previous query, but restarting its refresh job failed as well")
                    .hasMessageContaining(uncancelledJobHint(restartedJob));
            assertThat(alterFailure.getSuppressed())
                    .singleElement()
                    .satisfies(
                            newJobFailure ->
                                    assertThat(newJobFailure)
                                            .hasMessageEndingWith("The job was cancelled."));
            assertThat(newJob.isCancelRequested()).isTrue();
            assertThat(getMaterializedTable().getExpandedQuery()).isEqualTo(oldQuery);
            assertThat(getMaterializedTable().getRefreshStatus())
                    .isEqualTo(RefreshStatus.SUSPENDED);
        }

        @Test
        void newQueryKeepsComputedColumnPrimaryKeyAndWatermark() {
            final TableEnvironment tableEnv =
                    createTableEnvironment(
                            new ScriptedJobSubmitter(
                                    new JobClientMock(new JobID(), JobStatus.RUNNING)));
            tableEnv.executeSql(CREATE_KEYED_MATERIALIZED_TABLE);
            tableEnv.executeSql("ALTER MATERIALIZED TABLE my_mt SUSPEND");
            final ResolvedCatalogMaterializedTable before = getResolvedMaterializedTable(tableEnv);

            tableEnv.fromMaterializedTable("my_mt")
                    .alter()
                    .query(
                            "SELECT k, SUM(v) AS v, MAX(ts) AS ts, CAST('M' AS STRING) AS m, COUNT(*) AS cnt"
                                    + " FROM ts_source GROUP BY k")
                    .execute();
            final ResolvedSchema after = getResolvedMaterializedTable(tableEnv).getResolvedSchema();

            assertThat(after.getColumn("k_plus_one"))
                    .hasValueSatisfying(
                            column -> assertThat(column).isInstanceOf(Column.ComputedColumn.class));
            assertThat(after.getPrimaryKey()).isEqualTo(before.getResolvedSchema().getPrimaryKey());
            assertThat(after.getWatermarkSpecs())
                    .isEqualTo(before.getResolvedSchema().getWatermarkSpecs());
            assertThat(after.getColumnNames()).endsWith("cnt");
        }

        @Test
        void alterAcceptsATableApiQueryWhoseTypesDifferFromItsStoredText() throws Exception {
            final TableEnvironment tableEnv =
                    createTableEnvironment(
                            new ScriptedJobSubmitter(
                                    new JobClientMock(new JobID(), JobStatus.RUNNING)));
            final WindowGroupedTable windowGroups =
                    tableEnv.from("ts_source")
                            .window(Tumble.over(lit(1).seconds()).on($("ts")).as("w"))
                            .groupBy($("w"));
            windowGroups
                    .select($("w").start().as("window_start"), $("k").count().as("cnt"))
                    .materializeInto(
                            "my_mt",
                            MaterializedTableDescriptor.newBuilder()
                                    .option("connector", "values")
                                    .freshness(Duration.ofSeconds(30))
                                    .continuousRefresh()
                                    .build())
                    .execute();
            tableEnv.executeSql("ALTER MATERIALIZED TABLE my_mt SUSPEND");

            tableEnv.fromMaterializedTable("my_mt")
                    .alter()
                    .query(
                            windowGroups.select(
                                    $("w").start().as("window_start"),
                                    $("k").count().as("cnt"),
                                    $("v").sum().as("total")))
                    .execute();

            assertThat(getMaterializedTable().getUnresolvedSchema().getColumns())
                    .extracting(Schema.UnresolvedColumn::getName)
                    .containsExactly("window_start", "cnt", "total");
        }

        @Test
        void appendedColumnsAreStoredAsNullable() {
            final TableEnvironment tableEnv = createSuspendedKeyedMaterializedTable();

            tableEnv.fromMaterializedTable("my_mt")
                    .alter()
                    .query(keyedQueryAppending("COUNT(*) AS cnt"))
                    .addSchema(
                            Schema.newBuilder().columnByExpression("k_plus_two", "k + 2").build())
                    .execute();

            assertThat(storedLogicalType(tableEnv, "cnt"))
                    .isEqualTo(DataTypes.BIGINT().getLogicalType());
        }

        @Test
        void appendedColumnsDeclaredWithAddSchemaKeepTheirType() {
            final TableEnvironment tableEnv = createSuspendedKeyedMaterializedTable();

            tableEnv.fromMaterializedTable("my_mt")
                    .alter()
                    .query(keyedQueryAppending("COUNT(*) AS cnt"))
                    .addSchema(
                            Schema.newBuilder().column("cnt", DataTypes.BIGINT().notNull()).build())
                    .execute();

            assertThat(storedLogicalType(tableEnv, "cnt"))
                    .isEqualTo(DataTypes.BIGINT().notNull().getLogicalType());
        }

        @Test
        void rejectsAPrimaryKeyOnAnAppendedColumnThatAddSchemaDoesNotDeclare() {
            final TableEnvironment tableEnv = createSuspendedKeyedMaterializedTable();

            assertThatThrownBy(
                            () ->
                                    tableEnv.fromMaterializedTable("my_mt")
                                            .alter()
                                            .query(keyedQueryAppending("k AS k2"))
                                            .dropPrimaryKey()
                                            .addSchema(Schema.newBuilder().primaryKey("k2").build())
                                            .execute())
                    .isInstanceOf(ValidationException.class)
                    .hasMessage("Invalid primary key 'PK_k2'. Column 'k2' is nullable.");
        }

        @Test
        void storedColumnsKeepTheirTypes() {
            final TableEnvironment tableEnv = createSuspendedKeyedMaterializedTable();

            tableEnv.fromMaterializedTable("my_mt")
                    .alter()
                    .query(
                            "SELECT k, CAST(SUM(v) AS INT) AS v, MAX(ts) AS ts,"
                                    + " CAST('M' AS STRING) AS m FROM ts_source GROUP BY k")
                    .addSchema(
                            Schema.newBuilder().columnByExpression("k_plus_two", "k + 2").build())
                    .execute();

            assertThat(storedLogicalType(tableEnv, "v"))
                    .isEqualTo(DataTypes.BIGINT().getLogicalType());
            assertThat(
                            getResolvedMaterializedTable(tableEnv)
                                    .getResolvedSchema()
                                    .getColumn("k_plus_two"))
                    .isPresent();
        }

        @Test
        void dropColumnsTurnsAComputedColumnTheQueryProducesIntoAPhysicalOne() {
            final TableEnvironment tableEnv = createSuspendedKeyedMaterializedTable();

            tableEnv.fromMaterializedTable("my_mt")
                    .alter()
                    .query(keyedQueryAppending("k + 1 AS k_plus_one"))
                    .dropColumns("k_plus_one")
                    .execute();

            final Column kPlusOne =
                    getResolvedMaterializedTable(tableEnv)
                            .getResolvedSchema()
                            .getColumn("k_plus_one")
                            .orElseThrow();
            assertThat(kPlusOne.isPhysical()).isTrue();
            assertThat(kPlusOne.getDataType().getLogicalType())
                    .isEqualTo(DataTypes.INT().getLogicalType());
        }

        @Test
        void dropColumnsRejectsAColumnAddedAndProducedByTheQuery() {
            final TableEnvironment tableEnv = createSuspendedKeyedMaterializedTable();

            assertThatThrownBy(
                            () ->
                                    tableEnv.fromMaterializedTable("my_mt")
                                            .alter()
                                            .query(keyedQueryAppending("COUNT(*) AS cnt"))
                                            .addSchema(
                                                    Schema.newBuilder()
                                                            .column("cnt", DataTypes.BIGINT())
                                                            .build())
                                            .dropColumns("cnt")
                                            .execute())
                    .isInstanceOf(ValidationException.class)
                    .hasMessage("Column `cnt` cannot be dropped: the defining query produces it.");
        }

        private TableEnvironment createSuspendedKeyedMaterializedTable() {
            final TableEnvironment tableEnv =
                    createTableEnvironment(
                            new ScriptedJobSubmitter(
                                    new JobClientMock(new JobID(), JobStatus.RUNNING)));
            tableEnv.executeSql(CREATE_KEYED_MATERIALIZED_TABLE);
            tableEnv.executeSql("ALTER MATERIALIZED TABLE my_mt SUSPEND");
            return tableEnv;
        }
    }

    @Nested
    class SuspendAndResume {

        @Test
        void suspendNamesTheSavepointWhenTheCatalogWriteFails() throws Exception {
            final TableEnvironment tableEnv =
                    createTableEnvironment(
                            new ScriptedJobSubmitter(
                                    new JobClientMock(new JobID(), JobStatus.RUNNING)));
            tableEnv.executeSql(CREATE_MATERIALIZED_TABLE);
            catalog.failNextAlterTable(hasRefreshStatus(RefreshStatus.SUSPENDED));

            assertThatThrownBy(() -> tableEnv.executeSql("ALTER MATERIALIZED TABLE my_mt SUSPEND"))
                    .isInstanceOf(TableException.class)
                    .hasMessageContaining(SAVEPOINT_DIRECTORY + "/savepoint-1")
                    .hasMessageContaining("'execution.state-recovery.path'");
            assertThat(getMaterializedTable().getRefreshStatus())
                    .isEqualTo(RefreshStatus.ACTIVATED);
        }

        @Test
        void resumeDoesNotRestartARefreshJobThatIsOnlyLocallySuspended() {
            final JobClientMock suspendedJob = new JobClientMock(new JobID(), JobStatus.SUSPENDED);
            final ScriptedJobSubmitter jobSubmitter = new ScriptedJobSubmitter(suspendedJob);
            final TableEnvironment tableEnv = createTableEnvironment(jobSubmitter);
            tableEnv.executeSql(CREATE_MATERIALIZED_TABLE);

            assertThatThrownBy(() -> tableEnv.executeSql("ALTER MATERIALIZED TABLE my_mt RESUME"))
                    .isInstanceOf(TableException.class)
                    .hasMessageContaining(
                            "continuous refresh job has been resumed, jobId is "
                                    + suspendedJob.getJobID());
            assertThat(jobSubmitter.submissions).isEqualTo(1);
        }

        @Test
        void resumeCancelsARefreshJobItCouldNotRecord() throws Exception {
            final JobClientMock resumedJob = new JobClientMock(new JobID(), JobStatus.RUNNING);
            final TableEnvironment tableEnv =
                    createTableEnvironment(
                            new ScriptedJobSubmitter(
                                    new JobClientMock(new JobID(), JobStatus.RUNNING), resumedJob));
            tableEnv.executeSql(CREATE_MATERIALIZED_TABLE);
            tableEnv.executeSql("ALTER MATERIALIZED TABLE my_mt SUSPEND");
            final String savepoint =
                    getRefreshHandler(catalog, new ObjectPath(DATABASE, "my_mt"))
                            .getRestorePath()
                            .orElseThrow();
            catalog.failNextAlterTable(hasRefreshStatus(RefreshStatus.ACTIVATED));

            assertThatThrownBy(() -> tableEnv.executeSql("ALTER MATERIALIZED TABLE my_mt RESUME"))
                    .isInstanceOf(TableException.class)
                    .hasMessageContaining("Failed to resume the continuous refresh job")
                    .cause()
                    .hasMessageContaining("The job was cancelled.")
                    .hasMessageContaining("To restore savepoint " + savepoint);
            assertThat(resumedJob.isCancelRequested()).isTrue();
            assertThat(getMaterializedTable().getRefreshStatus())
                    .isEqualTo(RefreshStatus.SUSPENDED);
        }

        @Test
        void resumeNamesARefreshJobItCouldNotRecordAndCancel() {
            final JobClientMock resumedJob = uncancellableJob();
            final TableEnvironment tableEnv =
                    createTableEnvironment(
                            new ScriptedJobSubmitter(
                                    new JobClientMock(new JobID(), JobStatus.RUNNING), resumedJob));
            tableEnv.executeSql(CREATE_MATERIALIZED_TABLE);
            tableEnv.executeSql("ALTER MATERIALIZED TABLE my_mt SUSPEND");
            catalog.failNextAlterTable(hasRefreshStatus(RefreshStatus.ACTIVATED));

            assertThatThrownBy(() -> tableEnv.executeSql("ALTER MATERIALIZED TABLE my_mt RESUME"))
                    .isInstanceOf(TableException.class)
                    .hasMessageContaining("Failed to resume the continuous refresh job")
                    .hasMessageContaining(uncancelledJobHint(resumedJob));
        }
    }

    private static String keyedQueryAppending(String appendedColumns) {
        return "SELECT k, SUM(v) AS v, MAX(ts) AS ts, CAST('M' AS STRING) AS m, "
                + appendedColumns
                + " FROM ts_source GROUP BY k";
    }

    private static LogicalType storedLogicalType(TableEnvironment tableEnv, String columnName) {
        return getResolvedMaterializedTable(tableEnv)
                .getResolvedSchema()
                .getColumn(columnName)
                .orElseThrow()
                .getDataType()
                .getLogicalType();
    }

    private TableEnvironment createTableEnvironment(ScriptedJobSubmitter jobSubmitter) {
        final Configuration rootConfiguration = new Configuration();
        rootConfiguration.set(DeploymentOptions.TARGET, "remote");
        rootConfiguration.set(CheckpointingOptions.SAVEPOINT_DIRECTORY, SAVEPOINT_DIRECTORY);
        rootConfiguration.set(
                TableConfigOptions.MATERIALIZED_TABLE_CONVERSION_FROM_TABLE_ENABLED, true);

        final StreamExecutionEnvironment executionEnvironment =
                new StreamExecutionEnvironment(rootConfiguration);
        final ResourceManager resourceManager =
                ResourceManager.createResourceManager(
                        new URL[0], getClass().getClassLoader(), rootConfiguration);
        final ClassLoader userClassLoader = resourceManager.getUserClassLoader();
        final Executor executor =
                AbstractStreamTableEnvironmentImpl.lookupExecutor(
                        userClassLoader, executionEnvironment);

        final TableConfig tableConfig = TableConfig.getDefault();
        tableConfig.setRootConfiguration(executor.getConfiguration());
        jobSubmitter.tableConfig = tableConfig;

        final ModuleManager moduleManager = new ModuleManager();
        final CatalogManager catalogManager =
                CatalogManagerMocks.preparedCatalogManager()
                        .classLoader(userClassLoader)
                        .config(tableConfig)
                        .defaultCatalog(CATALOG, catalog)
                        .executionConfig(executionEnvironment.getConfig())
                        .build();
        final FunctionCatalog functionCatalog =
                new FunctionCatalog(tableConfig, resourceManager, catalogManager, moduleManager);
        final Planner planner =
                PlannerFactoryUtil.createPlanner(
                        executor,
                        tableConfig,
                        userClassLoader,
                        moduleManager,
                        catalogManager,
                        functionCatalog);

        final TableEnvironment tableEnv =
                new StreamTableEnvironmentImpl(
                        catalogManager,
                        moduleManager,
                        resourceManager,
                        functionCatalog,
                        tableConfig,
                        executionEnvironment,
                        planner,
                        executor,
                        true,
                        new DefaultMaterializedTableExecutorFactory(),
                        jobSubmitter);
        tableEnv.executeSql(
                "CREATE TABLE datagen_source (k INT, v BIGINT) WITH ('connector' = 'datagen')");
        tableEnv.executeSql(
                "CREATE TABLE ts_source (k INT NOT NULL, v BIGINT, ts TIMESTAMP(3),"
                        + " WATERMARK FOR ts AS ts - INTERVAL '1' SECOND)"
                        + " WITH ('connector' = 'datagen')");
        return tableEnv;
    }

    private static ContinuousRefreshHandler getRefreshHandler(Catalog catalog, ObjectPath tablePath)
            throws Exception {
        return ContinuousRefreshHandlerSerializer.INSTANCE.deserialize(
                ((CatalogMaterializedTable) catalog.getTable(tablePath))
                        .getSerializedRefreshHandler(),
                DefaultMaterializedTableExecutorTest.class.getClassLoader());
    }

    private CatalogMaterializedTable getMaterializedTable() throws Exception {
        return (CatalogMaterializedTable) catalog.getTable(new ObjectPath(DATABASE, "my_mt"));
    }

    private static ResolvedCatalogMaterializedTable getResolvedMaterializedTable(
            TableEnvironment tableEnv) {
        return (ResolvedCatalogMaterializedTable)
                ((TableEnvironmentInternal) tableEnv)
                        .getCatalogManager()
                        .getTableOrError(ObjectIdentifier.of(CATALOG, DATABASE, "my_mt"))
                        .getResolvedTable();
    }

    private static JobClientMock uncancellableJob() {
        return new JobClientMock(new JobID(), JobStatus.RUNNING)
                .withCancelRequest(
                        () ->
                                FutureUtils.completedExceptionally(
                                        new RuntimeException("injected cancel failure")));
    }

    private static String uncancelledJobHint(JobClient job) {
        return "The refresh job "
                + job.getJobID().toHexString()
                + " could not be cancelled and may still be running.";
    }

    private static Predicate<CatalogBaseTable> hasRefreshStatus(RefreshStatus refreshStatus) {
        return table ->
                table instanceof CatalogMaterializedTable
                        && ((CatalogMaterializedTable) table).getRefreshStatus() == refreshStatus;
    }

    /** Fails selected catalog writes once each, so tests can observe rejected catalog writes. */
    private static final class FailingCatalog extends GenericInMemoryCatalog {

        private final Deque<Predicate<CatalogBaseTable>> failingAlterMatchers = new ArrayDeque<>();
        private boolean failNextDrop;

        private FailingCatalog(String name, String defaultDatabase) {
            super(name, defaultDatabase);
        }

        private void failNextAlterTable(Predicate<CatalogBaseTable> newTableMatches) {
            failingAlterMatchers.add(newTableMatches);
        }

        private void failNextDropTable() {
            this.failNextDrop = true;
        }

        @Override
        public void dropTable(ObjectPath tablePath, boolean ignoreIfNotExists)
                throws TableNotExistException {
            if (failNextDrop) {
                failNextDrop = false;
                throw new CatalogException("injected drop failure");
            }
            super.dropTable(tablePath, ignoreIfNotExists);
        }

        @Override
        public void alterTable(
                ObjectPath tablePath, CatalogBaseTable newTable, boolean ignoreIfNotExists)
                throws TableNotExistException {
            if (!failingAlterMatchers.isEmpty() && failingAlterMatchers.peek().test(newTable)) {
                failingAlterMatchers.poll();
                throw new CatalogException("injected alter failure");
            }
            super.alterTable(tablePath, newTable, ignoreIfNotExists);
        }
    }

    private static final class ScriptedJobSubmitter implements MaterializedTableJobSubmitter {

        private final Deque<JobClient> jobClients;
        private int submissions;
        private Configuration lastExecutionConfig;
        private TableConfig tableConfig;

        private ScriptedJobSubmitter(JobClient... jobClients) {
            this.jobClients = new ArrayDeque<>(Arrays.asList(jobClients));
        }

        @Override
        public RefreshJobResult submitRefreshJob(
                Configuration executionConfig, String insertStatement) {
            submissions++;
            lastExecutionConfig = executionConfig;
            final JobClient jobClient = jobClients.poll();
            if (jobClient == null) {
                throw new IllegalStateException(
                        "Unexpected refresh job submission: " + insertStatement);
            }
            return new RefreshJobResult(
                    RefreshJobTarget.forNewJob(tableConfig),
                    jobClient.getJobID().toHexString(),
                    jobClient);
        }

        @Override
        public boolean supportsApplicationTargets() {
            return false;
        }

        @Override
        public Optional<RefreshWorkflowContext> getRefreshWorkflowContext() {
            return Optional.empty();
        }
    }

    private static class TestSpec {
        private String schedulerTime;
        private IntervalFreshness freshness;
        private final Map<String, String> tableOptions;
        private final Map<String, String> expectedRefreshPartition;

        private @Nullable String errorMessage;

        private TestSpec() {
            this.tableOptions = new HashMap<>();
            this.expectedRefreshPartition = new HashMap<>();
        }

        public static TestSpec create() {
            return new TestSpec();
        }

        public TestSpec schedulerTime(String schedulerTime) {
            this.schedulerTime = schedulerTime;
            return this;
        }

        public TestSpec freshness(IntervalFreshness freshness) {
            this.freshness = freshness;
            return this;
        }

        public TestSpec tableOptions(String key, String value) {
            this.tableOptions.put(key, value);
            return this;
        }

        public TestSpec expectedRefreshPartition(String key, String value) {
            this.expectedRefreshPartition.put(key, value);
            return this;
        }

        public TestSpec errorMessage(String errorMessage) {
            this.errorMessage = errorMessage;
            return this;
        }

        @Override
        public String toString() {
            return "TestSpec{"
                    + "schedulerTime="
                    + schedulerTime
                    + ", freshness="
                    + freshness
                    + ", tableOptions="
                    + tableOptions
                    + ", expectedRefreshPartition="
                    + expectedRefreshPartition
                    + '}';
        }
    }
}
