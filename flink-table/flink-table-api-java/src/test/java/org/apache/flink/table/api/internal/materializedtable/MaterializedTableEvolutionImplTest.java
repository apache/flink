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
import org.apache.flink.table.catalog.UniqueConstraint;
import org.apache.flink.table.expressions.Expression;
import org.apache.flink.table.operations.materializedtable.AlterMaterializedTableChangeOperation;
import org.apache.flink.table.utils.TableEnvironmentMock;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.Map;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;

import static org.apache.flink.table.api.Expressions.$;
import static org.apache.flink.table.api.Expressions.lit;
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
                                        .withComment("key")
                                        .column("v", DataTypes.BIGINT())
                                        .column("ts", DataTypes.TIMESTAMP(3))
                                        .columnByMetadata("m", DataTypes.STRING())
                                        .columnByExpression("v_plus_one", $("v").plus(1))
                                        .withComment("plus one")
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
    class SchemaEdits {

        @ParameterizedTest(name = "{0}")
        @MethodSource(
                "org.apache.flink.table.api.internal.materializedtable.MaterializedTableEvolutionImplTest#invalidArguments")
        void rejectInvalidArgumentsWhenCalled(
                String name, UnaryOperator<MaterializedTableEvolution> edit, String message) {
            assertThatThrownBy(() -> edit.apply(tEnv.fromMaterializedTable("mt").alter()))
                    .isInstanceOf(ValidationException.class)
                    .hasMessage(message);
        }

        @Test
        void applyToTheSchemaEarlierEditsLeft() {
            final MaterializedTableEvolution evolution =
                    tEnv.fromMaterializedTable("mt")
                            .alter()
                            .addSchema(
                                    Schema.newBuilder()
                                            .columnByExpression("v_plus_two", $("v").plus(2))
                                            .build())
                            .dropColumns("v_plus_two");

            assertThat(
                            ((MaterializedTableEvolutionImpl) evolution)
                                    .buildOperation()
                                    .getTableChanges())
                    .isEmpty();
        }

        @ParameterizedTest(name = "{0}")
        @MethodSource(
                "org.apache.flink.table.api.internal.materializedtable.MaterializedTableEvolutionImplTest#editsThatDoNotFit")
        void rejectEditsThatDoNotFitTheSchemaEarlierEditsLeft(
                String name, UnaryOperator<MaterializedTableEvolution> edit, String message) {
            final MaterializedTableEvolution evolution =
                    edit.apply(tEnv.fromMaterializedTable("mt").alter());

            assertThatThrownBy(() -> ((MaterializedTableEvolutionImpl) evolution).buildOperation())
                    .isInstanceOf(ValidationException.class)
                    .hasMessage(message);
        }
    }

    @Nested
    class Columns {

        @Test
        void addSchemaAppendsTheColumns() {
            final MaterializedTableEvolution evolution =
                    tEnv.fromMaterializedTable("mt")
                            .alter()
                            .addSchema(
                                    Schema.newBuilder()
                                            .columnByExpression("k_plus_one", $("k").plus(1))
                                            .build());
            final AlterMaterializedTableChangeOperation operation =
                    ((MaterializedTableEvolutionImpl) evolution).buildOperation();

            assertThat(operation.getNewTable().getUnresolvedSchema().getColumns())
                    .extracting(Schema.UnresolvedColumn::getName)
                    .containsExactly("k", "v", "ts", "m", "v_plus_one", "k_plus_one");
            assertThatNoException().isThrownBy(operation::validateChanges);
        }

        @Test
        void modifySchemaReplacesAColumnInPlaceAndKeepsItsComment() {
            final MaterializedTableEvolution evolution =
                    tEnv.fromMaterializedTable("mt")
                            .alter()
                            .modifySchema(
                                    Schema.newBuilder()
                                            .columnByExpression("v_plus_one", $("v").plus(2))
                                            .build());
            final AlterMaterializedTableChangeOperation operation =
                    ((MaterializedTableEvolutionImpl) evolution).buildOperation();
            final List<Schema.UnresolvedColumn> columns =
                    operation.getNewTable().getUnresolvedSchema().getColumns();

            assertThat(columns)
                    .extracting(Schema.UnresolvedColumn::getName)
                    .containsExactly("k", "v", "ts", "m", "v_plus_one");
            assertThat(columns.get(4))
                    .isInstanceOfSatisfying(
                            Schema.UnresolvedComputedColumn.class,
                            column ->
                                    assertThat(column.getExpression().asSummaryString())
                                            .isEqualTo("plus(v, 2)"));
            assertThat(columns.get(4).getComment()).contains("plus one");
            assertThat(operation.getTableChanges())
                    .extracting(TableChange::toString)
                    .containsExactly(
                            "ModifyColumn{oldColumn=`v_plus_one` BIGINT AS plus(v, 1) COMMENT 'plus one', newColumn=`v_plus_one` BIGINT AS plus(v, 2) COMMENT 'plus one', newPosition=null}");
        }

        @Test
        void modifySchemaTakesTheNewColumnsComment() {
            final MaterializedTableEvolution evolution =
                    tEnv.fromMaterializedTable("mt")
                            .alter()
                            .modifySchema(
                                    Schema.newBuilder()
                                            .columnByExpression("v_plus_one", $("v").plus(2))
                                            .withComment("plus two")
                                            .build());
            final List<Schema.UnresolvedColumn> columns =
                    ((MaterializedTableEvolutionImpl) evolution)
                            .buildOperation()
                            .getNewTable()
                            .getUnresolvedSchema()
                            .getColumns();

            assertThat(columns.get(4).getComment()).contains("plus two");
        }
    }

    @Nested
    class Watermark {

        @Test
        void modifySchemaReplacesTheWatermark() {
            final MaterializedTableEvolution evolution =
                    tEnv.fromMaterializedTable("mt")
                            .alter()
                            .modifySchema(
                                    Schema.newBuilder()
                                            .watermark("ts", $("ts").minus(lit(1).seconds()))
                                            .build());
            final AlterMaterializedTableChangeOperation operation =
                    ((MaterializedTableEvolutionImpl) evolution).buildOperation();
            final Schema stored = operation.getNewTable().getUnresolvedSchema();

            assertThat(stored.getWatermarkSpecs())
                    .singleElement()
                    .extracting(Schema.UnresolvedWatermarkSpec::getWatermarkExpression)
                    .extracting(Expression::asSummaryString)
                    .isEqualTo("minus(ts, 1000)");
            assertThat(operation.getTableChanges())
                    .extracting(TableChange::toString)
                    .containsExactly(
                            "ModifyWatermark{newWatermark=WATERMARK FOR `ts`: TIMESTAMP(3) *ROWTIME* AS minus(ts, 1000)}");
        }

        @Test
        void addSchemaAddsAWatermark() {
            final MaterializedTableEvolution evolution =
                    tEnv.fromMaterializedTable("mt")
                            .alter()
                            .dropWatermark()
                            .addSchema(
                                    Schema.newBuilder()
                                            .watermark("ts", $("ts").minus(lit(1).seconds()))
                                            .build());
            final AlterMaterializedTableChangeOperation operation =
                    ((MaterializedTableEvolutionImpl) evolution).buildOperation();
            final Schema stored = operation.getNewTable().getUnresolvedSchema();

            assertThat(stored.getWatermarkSpecs())
                    .singleElement()
                    .extracting(Schema.UnresolvedWatermarkSpec::getWatermarkExpression)
                    .extracting(Expression::asSummaryString)
                    .isEqualTo("minus(ts, 1000)");
            assertThat(operation.getTableChanges())
                    .extracting(TableChange::toString)
                    .containsExactly(
                            "ModifyWatermark{newWatermark=WATERMARK FOR `ts`: TIMESTAMP(3) *ROWTIME* AS minus(ts, 1000)}");
        }
    }

    @Nested
    class PrimaryKey {

        @Test
        void modifySchemaReplacesThePrimaryKey() {
            final MaterializedTableEvolution evolution =
                    tEnv.fromMaterializedTable("mt")
                            .alter()
                            .modifySchema(Schema.newBuilder().primaryKeyNamed("pk", "k").build());
            final AlterMaterializedTableChangeOperation operation =
                    ((MaterializedTableEvolutionImpl) evolution).buildOperation();

            assertThat(operation.getNewTable().getUnresolvedSchema().getPrimaryKey())
                    .hasValueSatisfying(
                            key -> {
                                assertThat(key.getConstraintName()).isEqualTo("pk");
                                assertThat(key.getColumnNames()).containsExactly("k");
                            });
            assertThat(operation.getTableChanges())
                    .containsExactly(
                            TableChange.modify(UniqueConstraint.primaryKey("pk", List.of("k"))));
        }

        @Test
        void dropConstraintDropsThePrimaryKeyOfThatName() {
            final MaterializedTableEvolution evolution =
                    tEnv.fromMaterializedTable("mt").alter().dropConstraint("PK_k");
            final AlterMaterializedTableChangeOperation operation =
                    ((MaterializedTableEvolutionImpl) evolution).buildOperation();

            assertThat(operation.getNewTable().getUnresolvedSchema().getPrimaryKey()).isEmpty();
            assertThat(operation.getTableChanges())
                    .containsExactly(TableChange.dropConstraint("PK_k"));
        }

        @Test
        void rejectsAPrimaryKeyOnANullableColumn() {
            final MaterializedTableEvolution evolution =
                    tEnv.fromMaterializedTable("mt")
                            .alter()
                            .dropPrimaryKey()
                            .addSchema(Schema.newBuilder().primaryKey("v").build());

            assertThatThrownBy(
                            () ->
                                    ((MaterializedTableEvolutionImpl) evolution)
                                            .buildOperation()
                                            .getTableChanges())
                    .isInstanceOf(ValidationException.class)
                    .hasMessage("Invalid primary key 'PK_v'. Column 'v' is nullable.");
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

    static Stream<Arguments> invalidArguments() {
        return Stream.of(
                Arguments.of(
                        "addSchema of an empty schema",
                        (UnaryOperator<MaterializedTableEvolution>)
                                evolution -> evolution.addSchema(Schema.newBuilder().build()),
                        "addSchema(...) and modifySchema(...) must declare at least one column, a watermark or a primary key."),
                Arguments.of(
                        "modifySchema of a repeated column",
                        (UnaryOperator<MaterializedTableEvolution>)
                                evolution ->
                                        evolution.modifySchema(
                                                Schema.newBuilder()
                                                        .column("k", DataTypes.INT())
                                                        .column("k", DataTypes.BIGINT())
                                                        .build()),
                        "addSchema(...) and modifySchema(...) declare column `k` more than once."),
                Arguments.of(
                        "addSchema of an index",
                        (UnaryOperator<MaterializedTableEvolution>)
                                evolution ->
                                        evolution.addSchema(
                                                Schema.newBuilder()
                                                        .columnByExpression(
                                                                "k_plus_one", $("k").plus(1))
                                                        .index("k")
                                                        .build()),
                        "Indexes are not supported for materialized tables."),
                Arguments.of(
                        "dropColumns without a name",
                        (UnaryOperator<MaterializedTableEvolution>)
                                evolution -> evolution.dropColumns(),
                        "dropColumns(...) must name at least one column."),
                Arguments.of(
                        "dropColumns of a repeated name",
                        (UnaryOperator<MaterializedTableEvolution>)
                                evolution -> evolution.dropColumns("v", "v"),
                        "dropColumns(...) names column `v` more than once."));
    }

    static Stream<Arguments> editsThatDoNotFit() {
        return Stream.of(
                Arguments.of(
                        "addSchema of an existing column",
                        (UnaryOperator<MaterializedTableEvolution>)
                                evolution ->
                                        evolution.addSchema(
                                                Schema.newBuilder()
                                                        .columnByExpression("v", $("k").plus(1))
                                                        .build()),
                        "Column `v` already exists in the materialized table."),
                Arguments.of(
                        "addSchema of a second watermark",
                        (UnaryOperator<MaterializedTableEvolution>)
                                evolution ->
                                        evolution.addSchema(
                                                Schema.newBuilder()
                                                        .watermark("ts", $("ts"))
                                                        .build()),
                        "The materialized table already defines a watermark."),
                Arguments.of(
                        "addSchema of a second primary key",
                        (UnaryOperator<MaterializedTableEvolution>)
                                evolution ->
                                        evolution.addSchema(
                                                Schema.newBuilder().primaryKey("v").build()),
                        "The materialized table already defines a primary key."),
                Arguments.of(
                        "modifySchema of a missing column",
                        (UnaryOperator<MaterializedTableEvolution>)
                                evolution ->
                                        evolution.modifySchema(
                                                Schema.newBuilder()
                                                        .column("missing", DataTypes.INT())
                                                        .build()),
                        "Column `missing` does not exist in the materialized table."),
                Arguments.of(
                        "modifySchema of the column kind",
                        (UnaryOperator<MaterializedTableEvolution>)
                                evolution ->
                                        evolution.modifySchema(
                                                Schema.newBuilder()
                                                        .columnByExpression("v", $("k").plus(1))
                                                        .build()),
                        "Changing of physical column `v` to computed column is not supported."),
                Arguments.of(
                        "modifySchema of the column kind to metadata",
                        (UnaryOperator<MaterializedTableEvolution>)
                                evolution ->
                                        evolution.modifySchema(
                                                Schema.newBuilder()
                                                        .columnByMetadata("v", DataTypes.BIGINT())
                                                        .build()),
                        "Changing of physical column `v` to metadata column is not supported."),
                Arguments.of(
                        "modifySchema of a dropped watermark",
                        (UnaryOperator<MaterializedTableEvolution>)
                                evolution ->
                                        evolution
                                                .dropWatermark()
                                                .modifySchema(
                                                        Schema.newBuilder()
                                                                .watermark("ts", $("ts"))
                                                                .build()),
                        "The materialized table does not define a watermark."),
                Arguments.of(
                        "modifySchema of a dropped primary key",
                        (UnaryOperator<MaterializedTableEvolution>)
                                evolution ->
                                        evolution
                                                .dropPrimaryKey()
                                                .modifySchema(
                                                        Schema.newBuilder()
                                                                .primaryKey("k")
                                                                .build()),
                        "The materialized table does not define a primary key."),
                Arguments.of(
                        "dropColumns twice",
                        (UnaryOperator<MaterializedTableEvolution>)
                                evolution ->
                                        evolution
                                                .dropColumns("v_plus_one")
                                                .dropColumns("v_plus_one"),
                        "Column `v_plus_one` does not exist in the materialized table."),
                Arguments.of(
                        "dropWatermark twice",
                        (UnaryOperator<MaterializedTableEvolution>)
                                evolution -> evolution.dropWatermark().dropWatermark(),
                        "The materialized table does not define a watermark."),
                Arguments.of(
                        "dropPrimaryKey twice",
                        (UnaryOperator<MaterializedTableEvolution>)
                                evolution -> evolution.dropPrimaryKey().dropPrimaryKey(),
                        "The materialized table does not define a primary key."),
                Arguments.of(
                        "dropConstraint of an unknown name",
                        (UnaryOperator<MaterializedTableEvolution>)
                                evolution -> evolution.dropConstraint("pk"),
                        "The materialized table does not define a constraint named `pk`."),
                Arguments.of(
                        "dropColumns of a column the query produces",
                        (UnaryOperator<MaterializedTableEvolution>)
                                evolution -> evolution.dropColumns("v"),
                        "Column `v` cannot be dropped: the defining query produces it."));
    }

    private void storeOptions(Map<String, String> options) throws Exception {
        catalog.alterTable(
                path, ((CatalogMaterializedTable) catalog.getTable(path)).copy(options), false);
    }
}
