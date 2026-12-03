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

package org.apache.flink.table.api.internal.materializedtable;

import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.MaterializedTableEvolution;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.catalog.Catalog;
import org.apache.flink.table.catalog.CatalogMaterializedTable;
import org.apache.flink.table.catalog.CatalogMaterializedTable.LogicalRefreshMode;
import org.apache.flink.table.catalog.CatalogMaterializedTable.RefreshMode;
import org.apache.flink.table.catalog.CatalogMaterializedTable.RefreshStatus;
import org.apache.flink.table.catalog.IntervalFreshness;
import org.apache.flink.table.catalog.ObjectPath;
import org.apache.flink.table.catalog.StartMode;
import org.apache.flink.table.catalog.TableChange;
import org.apache.flink.table.catalog.TableDistribution;
import org.apache.flink.table.utils.TableEnvironmentMock;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.apache.flink.table.api.Expressions.$;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link MaterializedTableEvolutionImpl}. */
class MaterializedTableEvolutionImplTest {

    private TableEnvironmentMock tEnv;
    private Catalog catalog;
    private ObjectPath path;
    private CatalogMaterializedTable.Builder storedTable;

    @BeforeEach
    void setUp() throws Exception {
        tEnv = TableEnvironmentMock.getStreamingInstance();
        catalog = tEnv.getCatalog(tEnv.getCurrentCatalog()).orElseThrow(AssertionError::new);
        path = new ObjectPath(tEnv.getCurrentDatabase(), "mt");
        storedTable =
                CatalogMaterializedTable.newBuilder()
                        .schema(
                                Schema.newBuilder()
                                        .column("k", DataTypes.INT().notNull())
                                        .column("v", DataTypes.BIGINT())
                                        .column("ts", DataTypes.TIMESTAMP(3))
                                        .columnByMetadata("m", DataTypes.STRING())
                                        .columnByExpression("v_plus_one", $("v").plus(1))
                                        .watermark("ts", $("ts"))
                                        .primaryKey("k")
                                        .build())
                        .distribution(TableDistribution.ofHash(List.of("k"), 4))
                        .options(Map.of("connector", "fake", "a", "1", "b", "1"))
                        .originalQuery("SELECT k, v, ts FROM source")
                        .expandedQuery("SELECT k, v, ts FROM source")
                        .freshness(IntervalFreshness.ofSecond(30))
                        .logicalRefreshMode(LogicalRefreshMode.CONTINUOUS)
                        .refreshMode(RefreshMode.CONTINUOUS)
                        .refreshStatus(RefreshStatus.ACTIVATED)
                        .startMode(StartMode.resumeOrFromNow());
        catalog.createTable(path, storedTable.build(), false);
    }

    @Nested
    class Query {

        @Test
        void rejectsATableOfAnotherTableEnvironment() {
            final Table otherQuery = TableEnvironmentMock.getStreamingInstance().fromValues(1);

            assertThatThrownBy(() -> tEnv.fromMaterializedTable("mt").alter().query(otherQuery))
                    .isInstanceOf(ValidationException.class)
                    .hasMessage(
                            "Only tables from the same TableEnvironment can be used as the query of a materialized table.");
        }
    }

    @Nested
    class Options {

        @Test
        void resetRejectsTheConnector() {
            assertThatThrownBy(
                            () -> tEnv.fromMaterializedTable("mt").alter().resetOption("connector"))
                    .isInstanceOf(ValidationException.class)
                    .hasMessage("The option 'connector' of a materialized table cannot be reset.");
        }

        @Test
        void changesApplyInCallOrderToTheStoredOptions() {
            final MaterializedTableEvolution evolution =
                    tEnv.fromMaterializedTable("mt")
                            .alter()
                            .option("a", "2")
                            .resetOption("a")
                            .resetOption("b")
                            .option("b", "2")
                            .option("c", "1")
                            .resetOption("c")
                            .option(ConfigOptions.key("d").intType().noDefaultValue(), 1);

            assertThat(
                            ((MaterializedTableEvolutionImpl) evolution)
                                    .buildOperation()
                                    .getTableChanges())
                    .containsExactlyInAnyOrder(
                            TableChange.reset("a"),
                            TableChange.set("b", "2"),
                            TableChange.set("d", "1"));
        }
    }

    @Nested
    class Execute {

        @Test
        void derivesTheChangesFromTheDefinitionStoredWhenItRuns() throws Exception {
            final MaterializedTableEvolution evolution =
                    tEnv.fromMaterializedTable("mt").alter().option("a", "2");

            storeOptions(Map.of("connector", "fake", "a", "2", "b", "1"));

            assertThat(
                            ((MaterializedTableEvolutionImpl) evolution)
                                    .buildOperation()
                                    .getTableChanges())
                    .isEmpty();
        }

        @Test
        void skipsTheExecutorWhenNothingChanges() {
            assertThatNoException()
                    .isThrownBy(
                            () ->
                                    tEnv.fromMaterializedTable("mt")
                                            .alter()
                                            .option("a", "1")
                                            .resetOption("unknown")
                                            .execute());
            assertThatThrownBy(
                            () ->
                                    tEnv.fromMaterializedTable("mt")
                                            .alter()
                                            .option("a", "2")
                                            .execute())
                    .isInstanceOf(UnsupportedOperationException.class);
        }
    }

    @Nested
    class Distribution {

        @Test
        void aDistributionSetOnATableWithoutOneIsAddedInTheSameAlter() throws Exception {
            catalog.alterTable(path, storedTable.distribution(null).build(), false);
            final MaterializedTableEvolution evolution =
                    tEnv.fromMaterializedTable("mt")
                            .alter()
                            .option("a", "2")
                            .distributedByHash(4, "k");

            assertThat(
                            ((MaterializedTableEvolutionImpl) evolution)
                                    .buildOperation()
                                    .getTableChanges())
                    .containsExactlyInAnyOrder(
                            TableChange.set("a", "2"),
                            TableChange.add(TableDistribution.ofHash(List.of("k"), 4)));
        }

        @Test
        void aDistributionSetOnATableWithOneReplacesItWithTheLastSetDistribution() {
            final MaterializedTableEvolution evolution =
                    tEnv.fromMaterializedTable("mt")
                            .alter()
                            .distributedByHash(2, "k")
                            .distributedInto(8);

            assertThat(
                            ((MaterializedTableEvolutionImpl) evolution)
                                    .buildOperation()
                                    .getTableChanges())
                    .containsExactly(TableChange.modify(TableDistribution.ofUnknown(8)));
        }

        @Test
        void dropDistributionDropsTheStoredDistribution() {
            final MaterializedTableEvolution evolution =
                    tEnv.fromMaterializedTable("mt").alter().dropDistribution();

            assertThat(
                            ((MaterializedTableEvolutionImpl) evolution)
                                    .buildOperation()
                                    .getTableChanges())
                    .containsExactly(TableChange.dropDistribution());
        }

        @Test
        void dropDistributionFailsIfNoDistributionIsLeft() throws Exception {
            catalog.alterTable(path, storedTable.distribution(null).build(), false);
            final MaterializedTableEvolution evolution =
                    tEnv.fromMaterializedTable("mt").alter().dropDistribution().distributedBy("k");

            assertThatThrownBy(() -> ((MaterializedTableEvolutionImpl) evolution).buildOperation())
                    .isInstanceOf(ValidationException.class)
                    .hasMessage(
                            "Materialized table `default_catalog`.`default_database`.`mt` does not have a distribution to drop.");
        }

        @Test
        void dropDistributionDropsTheDistributionAnEarlierChangeSet() throws Exception {
            catalog.alterTable(path, storedTable.distribution(null).build(), false);
            final MaterializedTableEvolution evolution =
                    tEnv.fromMaterializedTable("mt").alter().distributedBy("k").dropDistribution();

            assertThat(
                            ((MaterializedTableEvolutionImpl) evolution)
                                    .buildOperation()
                                    .getTableChanges())
                    .isEmpty();
        }

        @Test
        void redeclaringTheStoredDistributionDerivesNoChange() {
            final MaterializedTableEvolution evolution =
                    tEnv.fromMaterializedTable("mt").alter().distributedByHash(4, "k");

            assertThat(
                            ((MaterializedTableEvolutionImpl) evolution)
                                    .buildOperation()
                                    .getTableChanges())
                    .isEmpty();
        }

        @Test
        void eachSetterSetsTheDistributionItNames() {
            assertThat(
                            ((MaterializedTableEvolutionImpl)
                                            tEnv.fromMaterializedTable("mt")
                                                    .alter()
                                                    .distributedBy("k"))
                                    .buildOperation()
                                    .getTableChanges())
                    .containsExactly(
                            TableChange.modify(TableDistribution.ofUnknown(List.of("k"), null)));
            assertThat(
                            ((MaterializedTableEvolutionImpl)
                                            tEnv.fromMaterializedTable("mt")
                                                    .alter()
                                                    .distributedBy(3, "k"))
                                    .buildOperation()
                                    .getTableChanges())
                    .containsExactly(
                            TableChange.modify(TableDistribution.ofUnknown(List.of("k"), 3)));
            assertThat(
                            ((MaterializedTableEvolutionImpl)
                                            tEnv.fromMaterializedTable("mt")
                                                    .alter()
                                                    .distributedByHash("k"))
                                    .buildOperation()
                                    .getTableChanges())
                    .containsExactly(
                            TableChange.modify(TableDistribution.ofHash(List.of("k"), null)));
            assertThat(
                            ((MaterializedTableEvolutionImpl)
                                            tEnv.fromMaterializedTable("mt")
                                                    .alter()
                                                    .distributedByHash(3, "k"))
                                    .buildOperation()
                                    .getTableChanges())
                    .containsExactly(TableChange.modify(TableDistribution.ofHash(List.of("k"), 3)));
            assertThat(
                            ((MaterializedTableEvolutionImpl)
                                            tEnv.fromMaterializedTable("mt")
                                                    .alter()
                                                    .distributedByRange("k"))
                                    .buildOperation()
                                    .getTableChanges())
                    .containsExactly(
                            TableChange.modify(TableDistribution.ofRange(List.of("k"), null)));
            assertThat(
                            ((MaterializedTableEvolutionImpl)
                                            tEnv.fromMaterializedTable("mt")
                                                    .alter()
                                                    .distributedByRange(3, "k"))
                                    .buildOperation()
                                    .getTableChanges())
                    .containsExactly(
                            TableChange.modify(TableDistribution.ofRange(List.of("k"), 3)));
            assertThat(
                            ((MaterializedTableEvolutionImpl)
                                            tEnv.fromMaterializedTable("mt")
                                                    .alter()
                                                    .distributedInto(3))
                                    .buildOperation()
                                    .getTableChanges())
                    .containsExactly(TableChange.modify(TableDistribution.ofUnknown(3)));
        }

        // The descriptor builder owns the bucket-key check. This only checks that a setter
        // surfaces it, when the setter is called.
        @Test
        void aSetterWithoutBucketKeysIsRejected() {
            assertThatThrownBy(() -> tEnv.fromMaterializedTable("mt").alter().distributedByHash(2))
                    .isInstanceOf(ValidationException.class)
                    .hasMessage("At least one bucket key must be defined for a distribution.");
        }
    }

    private void storeOptions(Map<String, String> options) throws Exception {
        catalog.alterTable(
                path, ((CatalogMaterializedTable) catalog.getTable(path)).copy(options), false);
    }
}
