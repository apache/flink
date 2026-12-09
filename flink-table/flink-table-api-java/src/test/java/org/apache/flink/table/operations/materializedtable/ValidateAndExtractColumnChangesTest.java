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

package org.apache.flink.table.operations.materializedtable;

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema.UnresolvedColumn;
import org.apache.flink.table.api.Schema.UnresolvedMetadataColumn;
import org.apache.flink.table.api.Schema.UnresolvedPhysicalColumn;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.catalog.TableChange;
import org.apache.flink.table.catalog.TableChange.ColumnPosition;
import org.apache.flink.table.expressions.ResolvedExpression;
import org.apache.flink.table.expressions.utils.ResolvedExpressionMock;
import org.apache.flink.table.types.DataType;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.Collection;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.flink.table.catalog.Column.computed;
import static org.apache.flink.table.catalog.Column.metadata;
import static org.apache.flink.table.catalog.Column.physical;
import static org.apache.flink.table.operations.materializedtable.AlterMaterializedTableChangeOperationValidationTest.resolvedTable;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link MaterializedTableDefinitionUtils#validateAndExtractColumnChanges}. */
class ValidateAndExtractColumnChangesTest {

    @ParameterizedTest(name = "{0}")
    @MethodSource("input")
    void test(TestSpec spec) {
        assertThat(
                        MaterializedTableDefinitionUtils.validateAndExtractColumnChanges(
                                spec.oldSchema, spec.newSchema, spec.schemaDeclared))
                .containsExactlyInAnyOrderElementsOf(spec.expected);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("orderCases")
    void changesReproduceTargetPersistedOrder(
            String name,
            ResolvedSchema oldSchema,
            ResolvedSchema newSchema,
            boolean schemaDeclared,
            List<String> expectedPersistedOrder) {
        final List<TableChange> changes =
                MaterializedTableDefinitionUtils.validateAndExtractColumnChanges(
                        oldSchema, newSchema, schemaDeclared);
        assertThat(persistedColumnsAfter(oldSchema, changes))
                .containsExactlyElementsOf(expectedPersistedOrder);
    }

    private static Stream<Arguments> orderCases() {
        return Stream.of(
                Arguments.of(
                        "insert plus reorder",
                        schema(
                                physical("a", DataTypes.INT()),
                                physical("b", DataTypes.STRING()),
                                physical("c", DataTypes.BIGINT())),
                        schema(
                                physical("a", DataTypes.INT()),
                                physical("x", DataTypes.STRING()),
                                physical("c", DataTypes.BIGINT()),
                                physical("b", DataTypes.STRING())),
                        false,
                        List.of("a", "x", "c", "b")),
                Arguments.of(
                        "typed list reorder",
                        schema(
                                physical("a", DataTypes.BIGINT()),
                                physical("b", DataTypes.BIGINT())),
                        schema(
                                physical("x", DataTypes.BIGINT()),
                                physical("b", DataTypes.BIGINT()),
                                physical("y", DataTypes.BIGINT()),
                                physical("a", DataTypes.BIGINT())),
                        true,
                        List.of("x", "b", "y", "a")),
                Arguments.of(
                        "reorder around a retained computed column",
                        schema(
                                physical("a", DataTypes.INT()),
                                computed("comp", expr(DataTypes.INT())),
                                physical("b", DataTypes.STRING())),
                        schema(physical("b", DataTypes.STRING()), physical("a", DataTypes.INT())),
                        false,
                        List.of("b", "a")),
                Arguments.of(
                        "drop plus reorder",
                        schema(
                                physical("a", DataTypes.INT()),
                                physical("b", DataTypes.STRING()),
                                physical("c", DataTypes.BIGINT())),
                        schema(physical("c", DataTypes.BIGINT()), physical("a", DataTypes.INT())),
                        true,
                        List.of("c", "a")),
                Arguments.of(
                        "column list starting with a computed column only appends",
                        schema(physical("a", DataTypes.INT()), physical("b", DataTypes.STRING())),
                        schema(
                                computed("comp", expr(DataTypes.INT())),
                                physical("a", DataTypes.INT()),
                                physical("b", DataTypes.STRING()),
                                physical("x", DataTypes.STRING())),
                        false,
                        List.of("a", "b", "x")));
    }

    private static Collection<TestSpec> input() {
        return List.of(
                TestSpec.of(
                        "identical schemas",
                        schema(physical("a", DataTypes.INT())),
                        schema(physical("a", DataTypes.INT())),
                        true,
                        List.of()),
                TestSpec.of(
                        "comment added",
                        schema(physical("a", DataTypes.INT())),
                        schema(physical("a", DataTypes.INT()).withComment("hello")),
                        true,
                        List.of(
                                TableChange.modifyColumnComment(
                                        physical("a", DataTypes.INT()), "hello"))),
                TestSpec.of(
                        "comment removed",
                        schema(physical("a", DataTypes.INT()).withComment("hello")),
                        schema(physical("a", DataTypes.INT())),
                        true,
                        List.of(
                                TableChange.modifyColumnComment(
                                        physical("a", DataTypes.INT()).withComment("hello"),
                                        null))),
                TestSpec.of(
                        "comment changed",
                        schema(physical("a", DataTypes.INT()).withComment("old")),
                        schema(physical("a", DataTypes.INT()).withComment("new")),
                        true,
                        List.of(
                                TableChange.modifyColumnComment(
                                        physical("a", DataTypes.INT()).withComment("old"), "new"))),
                TestSpec.of(
                        "single column appended",
                        schema(physical("a", DataTypes.INT())),
                        schema(physical("a", DataTypes.INT()), physical("b", DataTypes.STRING())),
                        true,
                        List.of(TableChange.add(physical("b", DataTypes.STRING())))),
                TestSpec.of(
                        "multiple columns appended",
                        schema(physical("a", DataTypes.INT())),
                        schema(
                                physical("a", DataTypes.INT()),
                                physical("b", DataTypes.STRING()),
                                physical("c", DataTypes.BOOLEAN())),
                        true,
                        List.of(
                                TableChange.add(physical("b", DataTypes.STRING())),
                                TableChange.add(physical("c", DataTypes.BOOLEAN())))),
                TestSpec.of(
                        "loosening nullability of a query-defined column emits modifyPhysicalColumnType",
                        schema(physical("a", DataTypes.INT().notNull())),
                        schema(physical("a", DataTypes.INT())),
                        false,
                        List.of(
                                TableChange.modifyPhysicalColumnType(
                                        physical("a", DataTypes.INT().notNull()),
                                        DataTypes.INT()))),
                TestSpec.of(
                        "tightening nullability inferred from a query is tolerated",
                        schema(physical("a", DataTypes.INT())),
                        schema(physical("a", DataTypes.INT().notNull())),
                        false,
                        List.of()),
                TestSpec.of(
                        "computed columns are ignored in persisted comparison",
                        schema(
                                physical("a", DataTypes.INT()),
                                computed("comp", expr(DataTypes.INT()))),
                        schema(
                                physical("a", DataTypes.INT()),
                                physical("b", DataTypes.STRING()),
                                computed("comp", expr(DataTypes.INT()))),
                        true,
                        List.of(TableChange.add(physical("b", DataTypes.STRING())))),
                TestSpec.of(
                        "virtual metadata column drop emits dropColumn",
                        schema(
                                physical("a", DataTypes.INT()),
                                metadata("v", DataTypes.INT(), null, true)),
                        schema(physical("a", DataTypes.INT())),
                        true,
                        List.of(TableChange.dropColumn("v"))),
                TestSpec.of(
                        "non-virtual metadata column treated as persisted",
                        schema(physical("a", DataTypes.INT())),
                        schema(
                                physical("a", DataTypes.INT()),
                                metadata("m", DataTypes.STRING(), null, false)),
                        true,
                        List.of(TableChange.add(metadata("m", DataTypes.STRING(), null, false)))),
                TestSpec.of(
                        "schemaDeclared=false makes added column nullable",
                        schema(physical("a", DataTypes.INT())),
                        schema(
                                physical("a", DataTypes.INT()),
                                physical("b", DataTypes.STRING().notNull())),
                        false,
                        List.of(TableChange.add(physical("b", DataTypes.STRING())))),
                TestSpec.of(
                        "drop persisted column emits dropColumn",
                        schema(physical("a", DataTypes.INT()), physical("b", DataTypes.STRING())),
                        schema(physical("a", DataTypes.INT())),
                        true,
                        List.of(TableChange.dropColumn("b"))),
                TestSpec.of(
                        "rename persisted column emits drop + add",
                        schema(physical("a", DataTypes.INT())),
                        schema(physical("b", DataTypes.INT())),
                        true,
                        List.of(
                                TableChange.dropColumn("a"),
                                TableChange.add(physical("b", DataTypes.INT())))),
                TestSpec.of(
                        "persisted type change emits modifyPhysicalColumnType",
                        schema(physical("a", DataTypes.INT())),
                        schema(physical("a", DataTypes.STRING())),
                        true,
                        List.of(
                                TableChange.modifyPhysicalColumnType(
                                        physical("a", DataTypes.INT()), DataTypes.STRING()))),
                TestSpec.of(
                        "nullability change with schemaDeclared=true emits modifyPhysicalColumnType",
                        schema(physical("a", DataTypes.INT().notNull())),
                        schema(physical("a", DataTypes.INT())),
                        true,
                        List.of(
                                TableChange.modifyPhysicalColumnType(
                                        physical("a", DataTypes.INT().notNull()),
                                        DataTypes.INT()))),
                TestSpec.of(
                        "type change + comment change both emitted",
                        schema(physical("a", DataTypes.INT()).withComment("old")),
                        schema(physical("a", DataTypes.STRING()).withComment("new")),
                        true,
                        List.of(
                                TableChange.modifyPhysicalColumnType(
                                        physical("a", DataTypes.INT()).withComment("old"),
                                        DataTypes.STRING()),
                                TableChange.modifyColumnComment(
                                        physical("a", DataTypes.INT()).withComment("old"), "new"))),
                TestSpec.of(
                        "declared reorder emits a position change",
                        schema(physical("a", DataTypes.INT()), physical("b", DataTypes.STRING())),
                        schema(physical("b", DataTypes.STRING()), physical("a", DataTypes.INT())),
                        true,
                        List.of(
                                TableChange.modifyColumnPosition(
                                        physical("b", DataTypes.STRING()),
                                        ColumnPosition.first()))),
                TestSpec.of(
                        "add computed column",
                        schema(physical("a", DataTypes.INT())),
                        schema(
                                physical("a", DataTypes.INT()),
                                computed("comp", expr(DataTypes.INT()))),
                        true,
                        List.of(TableChange.add(computed("comp", expr(DataTypes.INT()))))),
                TestSpec.of(
                        "add virtual metadata column",
                        schema(physical("a", DataTypes.INT())),
                        schema(
                                physical("a", DataTypes.INT()),
                                metadata("v", DataTypes.STRING(), null, true)),
                        true,
                        List.of(TableChange.add(metadata("v", DataTypes.STRING(), null, true)))),
                TestSpec.of(
                        "drop computed column",
                        schema(
                                physical("a", DataTypes.INT()),
                                computed("comp", expr(DataTypes.INT()))),
                        schema(physical("a", DataTypes.INT())),
                        true,
                        List.of(TableChange.dropColumn("comp"))),
                TestSpec.of(
                        "drop virtual metadata column",
                        schema(
                                physical("a", DataTypes.INT()),
                                metadata("v", DataTypes.STRING(), null, true)),
                        schema(physical("a", DataTypes.INT())),
                        true,
                        List.of(TableChange.dropColumn("v"))),
                TestSpec.of(
                        "modify computed column expression emits modifyColumn",
                        schema(
                                physical("a", DataTypes.INT()),
                                computed("comp", expr(DataTypes.INT()))),
                        schema(
                                physical("a", DataTypes.INT()),
                                computed("comp", expr(DataTypes.BIGINT()))),
                        true,
                        List.of(
                                new TableChange.ModifyColumn(
                                        computed("comp", expr(DataTypes.INT())),
                                        computed("comp", expr(DataTypes.BIGINT())),
                                        null))),
                TestSpec.of(
                        "query inserts a column mid-projection, repositioning the trailing column",
                        schema(
                                physical("city", DataTypes.STRING()),
                                physical("user_count", DataTypes.BIGINT())),
                        schema(
                                physical("city", DataTypes.STRING()),
                                physical("name_initial", DataTypes.STRING()),
                                physical("user_count", DataTypes.BIGINT())),
                        false,
                        List.of(
                                TableChange.add(physical("name_initial", DataTypes.STRING())),
                                TableChange.modifyColumnPosition(
                                        physical("user_count", DataTypes.BIGINT()),
                                        ColumnPosition.after("name_initial")))),
                TestSpec.of(
                        "non-persisted column between physicals does not skew the position diff",
                        schema(
                                physical("city", DataTypes.STRING()),
                                metadata(
                                        "ingest_time",
                                        DataTypes.TIMESTAMP_LTZ(3),
                                        "timestamp",
                                        true),
                                physical("user_count", DataTypes.BIGINT())),
                        schema(
                                physical("city", DataTypes.STRING()),
                                physical("name_initial", DataTypes.STRING()),
                                physical("user_count", DataTypes.BIGINT())),
                        false,
                        List.of(
                                TableChange.add(physical("name_initial", DataTypes.STRING())),
                                TableChange.modifyColumnPosition(
                                        physical("user_count", DataTypes.BIGINT()),
                                        ColumnPosition.after("name_initial")))),
                TestSpec.of(
                        "query reorders existing columns, positions emitted",
                        schema(physical("a", DataTypes.INT()), physical("b", DataTypes.STRING())),
                        schema(physical("b", DataTypes.STRING()), physical("a", DataTypes.INT())),
                        false,
                        List.of(
                                TableChange.modifyColumnPosition(
                                        physical("b", DataTypes.STRING()),
                                        ColumnPosition.first()))),
                TestSpec.of(
                        "insert plus reorder moves the shifted columns",
                        schema(
                                physical("a", DataTypes.INT()),
                                physical("b", DataTypes.STRING()),
                                physical("c", DataTypes.BIGINT())),
                        schema(
                                physical("a", DataTypes.INT()),
                                physical("x", DataTypes.STRING()),
                                physical("c", DataTypes.BIGINT()),
                                physical("b", DataTypes.STRING())),
                        false,
                        List.of(
                                TableChange.add(physical("x", DataTypes.STRING())),
                                TableChange.modifyColumnPosition(
                                        physical("c", DataTypes.BIGINT()),
                                        ColumnPosition.after("x")),
                                TableChange.modifyColumnPosition(
                                        physical("b", DataTypes.STRING()),
                                        ColumnPosition.after("c")))),
                TestSpec.of(
                        "column list starting with a computed column only appends",
                        schema(physical("a", DataTypes.INT()), physical("b", DataTypes.STRING())),
                        schema(
                                computed("comp", expr(DataTypes.INT())),
                                physical("a", DataTypes.INT()),
                                physical("b", DataTypes.STRING()),
                                physical("x", DataTypes.STRING())),
                        false,
                        List.of(
                                TableChange.add(computed("comp", expr(DataTypes.INT()))),
                                TableChange.add(physical("x", DataTypes.STRING())))));
    }

    /** Applies the changes to the old schema and returns the persisted column names, in order. */
    private static List<String> persistedColumnsAfter(
            ResolvedSchema oldSchema, List<TableChange> changes) {
        return MaterializedTableChangeHandler.getHandlerWithChanges(
                        resolvedTable(oldSchema), changes)
                .retrieveSchema()
                .getColumns()
                .stream()
                .filter(ValidateAndExtractColumnChangesTest::isPersisted)
                .map(UnresolvedColumn::getName)
                .collect(Collectors.toList());
    }

    private static boolean isPersisted(UnresolvedColumn column) {
        if (column instanceof UnresolvedMetadataColumn) {
            return !((UnresolvedMetadataColumn) column).isVirtual();
        }
        return column instanceof UnresolvedPhysicalColumn;
    }

    private static ResolvedSchema schema(Column... columns) {
        return ResolvedSchema.of(columns);
    }

    private static ResolvedExpression expr(DataType type) {
        return new ResolvedExpressionMock(type, () -> "1");
    }

    private static class TestSpec {
        private final String name;
        private final ResolvedSchema oldSchema;
        private final ResolvedSchema newSchema;
        private final boolean schemaDeclared;
        private final List<TableChange> expected;

        TestSpec(
                String name,
                ResolvedSchema oldSchema,
                ResolvedSchema newSchema,
                boolean schemaDeclared,
                List<TableChange> expected) {
            this.name = name;
            this.oldSchema = oldSchema;
            this.newSchema = newSchema;
            this.schemaDeclared = schemaDeclared;
            this.expected = expected;
        }

        static TestSpec of(
                String name,
                ResolvedSchema oldSchema,
                ResolvedSchema newSchema,
                boolean schemaDeclared,
                List<TableChange> expected) {
            return new TestSpec(name, oldSchema, newSchema, schemaDeclared, expected);
        }

        @Override
        public String toString() {
            return name;
        }
    }
}
