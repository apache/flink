/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.table.planner.operations.converters;

import org.apache.flink.sql.parser.ddl.SqlTableColumn.SqlComputedColumn;
import org.apache.flink.sql.parser.ddl.SqlTableColumn.SqlMetadataColumn;
import org.apache.flink.sql.parser.ddl.SqlTableColumn.SqlRegularColumn;
import org.apache.flink.sql.parser.ddl.SqlWatermark;
import org.apache.flink.sql.parser.ddl.constraint.SqlConstraintEnforcement;
import org.apache.flink.sql.parser.ddl.constraint.SqlTableConstraint;
import org.apache.flink.sql.parser.ddl.constraint.SqlUniqueSpec;
import org.apache.flink.sql.parser.ddl.table.SqlTableLike.FeatureOption;
import org.apache.flink.sql.parser.ddl.table.SqlTableLike.MergingStrategy;
import org.apache.flink.sql.parser.ddl.table.SqlTableLike.SqlTableLikeOption;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.Schema.UnresolvedComputedColumn;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.DataTypeFactory;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.catalog.TableDistribution;
import org.apache.flink.table.expressions.utils.ResolvedExpressionMock;
import org.apache.flink.table.planner.calcite.FlinkTypeFactory;
import org.apache.flink.table.planner.calcite.FlinkTypeSystem;
import org.apache.flink.table.planner.utils.PlannerMocks;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.utils.DataTypeFactoryMock;

import org.apache.calcite.avatica.util.TimeUnit;
import org.apache.calcite.sql.SqlBasicCall;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlIntervalQualifier;
import org.apache.calcite.sql.SqlLiteral;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlNodeList;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.type.SqlTypeUtil;
import org.apache.calcite.sql.validate.SqlValidator;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link MergeTableLikeUtil}. */
class MergeTableLikeUtilTest {

    private final FlinkTypeFactory typeFactory =
            new FlinkTypeFactory(
                    Thread.currentThread().getContextClassLoader(), FlinkTypeSystem.INSTANCE);
    private final PlannerMocks plannerMocks = PlannerMocks.create();
    private final SqlValidator sqlValidator = plannerMocks.getPlanner().getOrCreateSqlValidator();
    private final DataTypeFactory dataTypeFactory = new DataTypeFactoryMock();
    private final MergeTableLikeUtil util =
            new MergeTableLikeUtil(sqlValidator, SqlNode::toString, dataTypeFactory);

    @Test
    void mergePhysicalColumns() {
        Schema sourceSchema =
                Schema.newBuilder()
                        .column("one", DataTypes.INT())
                        .column("two", DataTypes.STRING())
                        .build();

        List<SqlNode> derivedColumns =
                List.of(
                        regularColumn("three", DataTypes.INT()),
                        regularColumn("four", DataTypes.STRING()));

        Schema mergedSchema =
                mergeTables(
                        getDefaultMergingStrategies(),
                        sourceSchema,
                        derivedColumns,
                        List.of(),
                        null);

        Schema expectedSchema =
                Schema.newBuilder()
                        .column("one", DataTypes.INT())
                        .column("two", DataTypes.STRING())
                        .column("three", DataTypes.INT())
                        .column("four", DataTypes.STRING())
                        .build();

        assertThat(mergedSchema).isEqualTo(expectedSchema);
    }

    @Test
    void mergeWithIncludeFailsOnDuplicateColumn() {
        Schema sourceSchema = Schema.newBuilder().column("one", DataTypes.INT()).build();

        List<SqlNode> derivedColumns =
                List.of(
                        regularColumn("one", DataTypes.INT()),
                        regularColumn("four", DataTypes.STRING()));

        assertThatThrownBy(
                        () ->
                                mergeTables(
                                        getDefaultMergingStrategies(),
                                        sourceSchema,
                                        derivedColumns,
                                        List.of(),
                                        null))
                .isInstanceOf(ValidationException.class)
                .hasMessage("A column named 'one' already exists in the base table.");
    }

    @Test
    void mergeWithIncludeFailsOnDuplicateRegularColumn() {
        Schema sourceSchema = Schema.newBuilder().column("one", DataTypes.INT()).build();

        List<SqlNode> derivedColumns =
                List.of(
                        regularColumn("two", DataTypes.INT()),
                        regularColumn("two", DataTypes.INT()),
                        regularColumn("four", DataTypes.STRING()));

        assertThatThrownBy(
                        () ->
                                mergeTables(
                                        getDefaultMergingStrategies(),
                                        sourceSchema,
                                        derivedColumns,
                                        List.of(),
                                        null))
                .isInstanceOf(ValidationException.class)
                .hasMessage("A regular Column named 'two' already exists in the table.");
    }

    @Test
    void mergeWithIncludeFailsOnDuplicateRegularColumnAndComputeColumn() {
        Schema sourceSchema = Schema.newBuilder().column("one", DataTypes.INT()).build();

        List<SqlNode> derivedColumns =
                List.of(
                        regularColumn("two", DataTypes.INT()),
                        computedColumn("three", plus("two", "3")),
                        regularColumn("three", DataTypes.INT()),
                        regularColumn("four", DataTypes.STRING()));

        assertThatThrownBy(
                        () ->
                                mergeTables(
                                        getDefaultMergingStrategies(),
                                        sourceSchema,
                                        derivedColumns,
                                        List.of(),
                                        null))
                .isInstanceOf(ValidationException.class)
                .hasMessage(
                        "A column named 'three' already exists in the table. Duplicate columns "
                                + "exist in the compute column and regular column. ");
    }

    @Test
    void mergeWithIncludeFailsOnDuplicateRegularColumnAndMetadataColumn() {
        Schema sourceSchema = Schema.newBuilder().column("one", DataTypes.INT()).build();

        List<SqlNode> derivedColumns =
                List.of(
                        metadataColumn("two", DataTypes.INT(), true),
                        computedColumn("three", plus("two", "3")),
                        regularColumn("two", DataTypes.INT()),
                        regularColumn("four", DataTypes.STRING()));

        assertThatThrownBy(
                        () ->
                                mergeTables(
                                        getDefaultMergingStrategies(),
                                        sourceSchema,
                                        derivedColumns,
                                        List.of(),
                                        null))
                .isInstanceOf(ValidationException.class)
                .hasMessage(
                        "A column named 'two' already exists in the table. Duplicate columns "
                                + "exist in the metadata column and regular column. ");
    }

    @Test
    void mergeGeneratedColumns() {
        Schema sourceSchema =
                Schema.newBuilder()
                        .column("one", DataTypes.INT())
                        .columnByExpression("two", "one + 1")
                        .build();

        List<SqlNode> derivedColumns =
                List.of(
                        regularColumn("three", DataTypes.INT()),
                        computedColumn("four", plus("one", "3")));

        Schema mergedSchema =
                mergeTables(
                        getDefaultMergingStrategies(),
                        sourceSchema,
                        derivedColumns,
                        List.of(),
                        null);

        Schema expectedSchema =
                Schema.newBuilder()
                        .column("one", DataTypes.INT())
                        .columnByExpression("two", "one + 1")
                        .column("three", DataTypes.INT())
                        .columnByExpression("four", "`one` + 3")
                        .build();

        assertThat(mergedSchema).isEqualTo(expectedSchema);
    }

    @Test
    void mergeMetadataColumns() {
        Schema sourceSchema =
                Schema.newBuilder()
                        .column("one", DataTypes.INT())
                        .columnByMetadata("two", DataTypes.INT(), false)
                        .columnByExpression("c", "ABS(two)")
                        .build();

        List<SqlNode> derivedColumns =
                List.of(
                        regularColumn("three", DataTypes.INT()),
                        metadataColumn("four", DataTypes.INT(), true));

        Schema mergedSchema =
                mergeTables(
                        getDefaultMergingStrategies(),
                        sourceSchema,
                        derivedColumns,
                        List.of(),
                        null);

        Schema expectedSchema =
                Schema.newBuilder()
                        .column("one", DataTypes.INT())
                        .columnByMetadata("two", DataTypes.INT(), false)
                        .columnByExpression("c", "ABS(two)")
                        .column("three", DataTypes.INT())
                        .columnByMetadata("four", DataTypes.INT(), true)
                        .build();

        assertThat(mergedSchema).isEqualTo(expectedSchema);
    }

    @Test
    void mergeIncludingGeneratedColumnsFailsOnDuplicate() {
        Schema sourceSchema =
                Schema.newBuilder()
                        .column("one", DataTypes.INT())
                        .columnByExpression("two", "one + 1")
                        .build();

        List<SqlNode> derivedColumns = List.of(computedColumn("two", plus("one", "3")));

        assertThatThrownBy(
                        () ->
                                mergeTables(
                                        getDefaultMergingStrategies(),
                                        sourceSchema,
                                        derivedColumns,
                                        List.of(),
                                        null))
                .isInstanceOf(ValidationException.class)
                .hasMessage(
                        "A generated column named 'two' already exists in the base table. You "
                                + "might want to specify EXCLUDING GENERATED or "
                                + "OVERWRITING GENERATED.");
    }

    @Test
    void mergeIncludingMetadataColumnsFailsOnDuplicate() {
        Schema sourceSchema =
                Schema.newBuilder()
                        .column("one", DataTypes.INT())
                        .columnByMetadata("two", DataTypes.INT())
                        .build();

        List<SqlNode> derivedColumns = List.of(metadataColumn("two", DataTypes.INT(), false));

        assertThatThrownBy(
                        () ->
                                mergeTables(
                                        getDefaultMergingStrategies(),
                                        sourceSchema,
                                        derivedColumns,
                                        List.of(),
                                        null))
                .isInstanceOf(ValidationException.class)
                .hasMessage(
                        "A metadata column named 'two' already exists in the base table. You "
                                + "might want to specify EXCLUDING METADATA or "
                                + "OVERWRITING METADATA.");
    }

    @Test
    void mergeExcludingGeneratedColumnsDuplicate() {
        Schema sourceSchema =
                Schema.newBuilder()
                        .column("one", DataTypes.INT())
                        .columnByExpression("two", "one + 1")
                        .build();

        List<SqlNode> derivedColumns = List.of(computedColumn("two", plus("one", "3")));

        Map<FeatureOption, MergingStrategy> mergingStrategies = getDefaultMergingStrategies();
        mergingStrategies.put(FeatureOption.GENERATED, MergingStrategy.EXCLUDING);

        Schema mergedSchema =
                mergeTables(mergingStrategies, sourceSchema, derivedColumns, List.of(), null);

        Schema expectedSchema =
                Schema.newBuilder()
                        .column("one", DataTypes.INT())
                        .columnByExpression("two", "`one` + 3")
                        .build();

        assertThat(mergedSchema).isEqualTo(expectedSchema);
    }

    @Test
    void mergeExcludingMetadataColumnsDuplicate() {
        Schema sourceSchema =
                Schema.newBuilder()
                        .column("one", DataTypes.INT())
                        .columnByMetadata("two", DataTypes.INT())
                        .build();

        List<SqlNode> derivedColumns = List.of(metadataColumn("two", DataTypes.BOOLEAN(), false));

        Map<FeatureOption, MergingStrategy> mergingStrategies = getDefaultMergingStrategies();
        mergingStrategies.put(FeatureOption.METADATA, MergingStrategy.EXCLUDING);

        Schema mergedSchema =
                mergeTables(mergingStrategies, sourceSchema, derivedColumns, List.of(), null);

        Schema expectedSchema =
                Schema.newBuilder()
                        .column("one", DataTypes.INT())
                        .columnByMetadata("two", DataTypes.BOOLEAN())
                        .build();

        assertThat(mergedSchema).isEqualTo(expectedSchema);
    }

    @Test
    void mergeOverwritingGeneratedColumnsDuplicate() {
        Schema sourceSchema =
                Schema.newBuilder()
                        .column("one", DataTypes.INT())
                        .columnByExpression("two", "one + 1")
                        .build();

        List<SqlNode> derivedColumns = List.of(computedColumn("two", plus("one", "3")));

        Map<FeatureOption, MergingStrategy> mergingStrategies = getDefaultMergingStrategies();
        mergingStrategies.put(FeatureOption.GENERATED, MergingStrategy.OVERWRITING);

        Schema mergedSchema =
                mergeTables(mergingStrategies, sourceSchema, derivedColumns, List.of(), null);

        Schema expectedSchema =
                Schema.newBuilder()
                        .column("one", DataTypes.INT())
                        .columnByExpression("two", "`one` + 3")
                        .build();

        assertThat(mergedSchema).isEqualTo(expectedSchema);
    }

    @Test
    void mergeOverwritingMetadataColumnsDuplicate() {
        Schema sourceSchema =
                Schema.newBuilder()
                        .column("one", DataTypes.INT())
                        .columnByMetadata("two", DataTypes.INT())
                        .build();

        List<SqlNode> derivedColumns = List.of(metadataColumn("two", DataTypes.BOOLEAN(), true));

        Map<FeatureOption, MergingStrategy> mergingStrategies = getDefaultMergingStrategies();
        mergingStrategies.put(FeatureOption.METADATA, MergingStrategy.OVERWRITING);

        Schema mergedSchema =
                mergeTables(mergingStrategies, sourceSchema, derivedColumns, List.of(), null);

        Schema expectedSchema =
                Schema.newBuilder()
                        .column("one", DataTypes.INT())
                        .columnByMetadata("two", DataTypes.BOOLEAN(), true)
                        .build();

        assertThat(mergedSchema).isEqualTo(expectedSchema);
    }

    @Test
    void mergeOverwritingPhysicalColumnWithGeneratedColumn() {
        Schema sourceSchema =
                Schema.newBuilder()
                        .column("one", DataTypes.INT())
                        .column("two", DataTypes.INT())
                        .build();

        List<SqlNode> derivedColumns = List.of(computedColumn("two", plus("one", "3")));

        Map<FeatureOption, MergingStrategy> mergingStrategies = getDefaultMergingStrategies();
        mergingStrategies.put(FeatureOption.GENERATED, MergingStrategy.OVERWRITING);

        assertThatThrownBy(
                        () ->
                                mergeTables(
                                        mergingStrategies,
                                        sourceSchema,
                                        derivedColumns,
                                        List.of(),
                                        null))
                .isInstanceOf(ValidationException.class)
                .hasMessage(
                        "A column named 'two' already exists in the table. "
                                + "Duplicate columns exist in the compute column "
                                + "and regular column. ");
    }

    @Test
    void mergeOverwritingComputedColumnWithMetadataColumn() {
        Schema sourceSchema =
                Schema.newBuilder()
                        .column("one", DataTypes.INT())
                        .columnByExpression("two", "one + 3")
                        .build();

        List<SqlNode> derivedColumns = List.of(metadataColumn("two", DataTypes.BOOLEAN(), false));

        Map<FeatureOption, MergingStrategy> mergingStrategies = getDefaultMergingStrategies();
        mergingStrategies.put(FeatureOption.METADATA, MergingStrategy.OVERWRITING);

        assertThatThrownBy(
                        () ->
                                mergeTables(
                                        mergingStrategies,
                                        sourceSchema,
                                        derivedColumns,
                                        List.of(),
                                        null))
                .isInstanceOf(ValidationException.class)
                .hasMessage(
                        "A column named 'two' already exists in the base table."
                                + " Metadata columns can only overwrite other metadata columns.");
    }

    @Test
    void mergeWatermarks() {
        Schema sourceSchema =
                Schema.newBuilder()
                        .column("one", DataTypes.INT())
                        .columnByExpression("two", "one +1")
                        .column("timestamp", DataTypes.TIMESTAMP())
                        .watermark("timestamp", "timestamp - INTERVAL '5' SECOND")
                        .build();

        List<SqlNode> derivedColumns =
                List.of(
                        regularColumn("three", DataTypes.INT()),
                        computedColumn("four", plus("one", "3")));

        Schema mergedSchema =
                mergeTables(
                        getDefaultMergingStrategies(),
                        sourceSchema,
                        derivedColumns,
                        List.of(),
                        null);

        Schema expectedSchema =
                Schema.newBuilder()
                        .column("one", DataTypes.INT())
                        .columnByExpression("two", "one +1")
                        .column("timestamp", DataTypes.TIMESTAMP())
                        .watermark("timestamp", "timestamp - INTERVAL '5' SECOND")
                        .column("three", DataTypes.INT())
                        .columnByExpression("four", "`one` + 3")
                        .build();

        assertThat(mergedSchema).isEqualTo(expectedSchema);
    }

    @Test
    void mergeWatermarkReferencingInheritedMetadataColumn() {
        Schema sourceSchema =
                Schema.newBuilder()
                        .column("timestamp", DataTypes.TIMESTAMP(3))
                        .columnByMetadata("opts", DataTypes.TIMESTAMP(3), true)
                        .watermark("timestamp", "timestamp")
                        .build();

        List<SqlWatermark> derivedWatermarkSpecs =
                List.of(
                        new SqlWatermark(
                                SqlParserPos.ZERO,
                                identifier("opts"),
                                boundedStrategy("opts", "5")));

        Map<FeatureOption, MergingStrategy> mergingStrategies = getDefaultMergingStrategies();
        mergingStrategies.put(FeatureOption.WATERMARKS, MergingStrategy.EXCLUDING);

        Schema mergedSchema =
                mergeTables(
                        mergingStrategies, sourceSchema, List.of(), derivedWatermarkSpecs, null);

        Schema expectedSchema =
                Schema.newBuilder()
                        .column("timestamp", DataTypes.TIMESTAMP(3))
                        .columnByMetadata("opts", DataTypes.TIMESTAMP(3), true)
                        .watermark("opts", "`opts` - INTERVAL '5' SECOND")
                        .build();

        assertThat(mergedSchema).isEqualTo(expectedSchema);
    }

    @Test
    void mergeWatermarkReferencingInheritedComputedColumn() {
        Schema sourceSchema =
                Schema.newBuilder()
                        .column("ts_string", DataTypes.STRING())
                        .columnByExpression("ts", "TO_TIMESTAMP(`ts_string`)")
                        .watermark("ts", "`ts`")
                        .build();

        List<SqlWatermark> derivedWatermarkSpecs =
                List.of(
                        new SqlWatermark(
                                SqlParserPos.ZERO, identifier("ts"), boundedStrategy("ts", "5")));

        Map<FeatureOption, MergingStrategy> mergingStrategies = getDefaultMergingStrategies();
        mergingStrategies.put(FeatureOption.WATERMARKS, MergingStrategy.EXCLUDING);

        Schema mergedSchema =
                util.mergeTables(
                        mergingStrategies,
                        sourceSchema,
                        resolve(sourceSchema),
                        List.of(),
                        derivedWatermarkSpecs,
                        null);

        Schema expectedSchema =
                Schema.newBuilder()
                        .column("ts_string", DataTypes.STRING())
                        .columnByExpression("ts", "TO_TIMESTAMP(`ts_string`)")
                        .watermark("ts", "`ts` - INTERVAL '5' SECOND")
                        .build();

        assertThat(mergedSchema).isEqualTo(expectedSchema);
    }

    @Test
    void mergeWatermarkReferencingExcludedComputedColumnFails() {
        Schema sourceSchema =
                Schema.newBuilder()
                        .column("ts_string", DataTypes.STRING())
                        .columnByExpression("ts", "TO_TIMESTAMP(`ts_string`)")
                        .build();

        List<SqlWatermark> derivedWatermarkSpecs =
                List.of(
                        new SqlWatermark(
                                SqlParserPos.ZERO, identifier("ts"), boundedStrategy("ts", "5")));

        Map<FeatureOption, MergingStrategy> mergingStrategies = getDefaultMergingStrategies();
        mergingStrategies.put(FeatureOption.GENERATED, MergingStrategy.EXCLUDING);

        assertThatThrownBy(
                        () ->
                                util.mergeTables(
                                        mergingStrategies,
                                        sourceSchema,
                                        resolve(sourceSchema),
                                        List.of(),
                                        derivedWatermarkSpecs,
                                        null))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining(
                        "The rowtime attribute field 'ts' is not defined in the table schema");
    }

    @Test
    void mergeIncludingWatermarksFailsOnDuplicate() {
        Schema sourceSchema =
                Schema.newBuilder()
                        .column("one", DataTypes.INT())
                        .column("timestamp", DataTypes.TIMESTAMP())
                        .watermark("timestamp", "timestamp - INTERVAL '5' SECOND")
                        .build();

        List<SqlWatermark> derivedWatermarkSpecs =
                List.of(
                        new SqlWatermark(
                                SqlParserPos.ZERO,
                                identifier("timestamp"),
                                boundedStrategy("timestamp", "10")));

        assertThatThrownBy(
                        () ->
                                mergeTables(
                                        getDefaultMergingStrategies(),
                                        sourceSchema,
                                        List.of(),
                                        derivedWatermarkSpecs,
                                        null))
                .isInstanceOf(ValidationException.class)
                .hasMessage(
                        "There already exists a watermark spec for column 'timestamp' in the "
                                + "base table. You might want to specify EXCLUDING WATERMARKS "
                                + "or OVERWRITING WATERMARKS.");
    }

    @Test
    void mergeExcludingWatermarksDuplicate() {
        Schema sourceSchema =
                Schema.newBuilder()
                        .column("one", DataTypes.INT())
                        .column("timestamp", DataTypes.TIMESTAMP())
                        .watermark("timestamp", "timestamp - INTERVAL '5' SECOND")
                        .build();

        List<SqlWatermark> derivedWatermarkSpecs =
                List.of(
                        new SqlWatermark(
                                SqlParserPos.ZERO,
                                identifier("timestamp"),
                                boundedStrategy("timestamp", "10")));

        Map<FeatureOption, MergingStrategy> mergingStrategies = getDefaultMergingStrategies();
        mergingStrategies.put(FeatureOption.WATERMARKS, MergingStrategy.EXCLUDING);

        Schema mergedSchema =
                mergeTables(
                        mergingStrategies, sourceSchema, List.of(), derivedWatermarkSpecs, null);

        Schema expectedSchema =
                Schema.newBuilder()
                        .column("one", DataTypes.INT())
                        .column("timestamp", DataTypes.TIMESTAMP())
                        .watermark("timestamp", "`timestamp` - INTERVAL '10' SECOND")
                        .build();

        assertThat(mergedSchema).isEqualTo(expectedSchema);
    }

    @Test
    void mergeOverwritingWatermarksDuplicate() {
        Schema sourceSchema =
                Schema.newBuilder()
                        .column("one", DataTypes.INT())
                        .column("timestamp", DataTypes.TIMESTAMP())
                        .watermark("timestamp", "timestamp - INTERVAL '5' SECOND")
                        .build();

        List<SqlWatermark> derivedWatermarkSpecs =
                List.of(
                        new SqlWatermark(
                                SqlParserPos.ZERO,
                                identifier("timestamp"),
                                boundedStrategy("timestamp", "10")));

        Map<FeatureOption, MergingStrategy> mergingStrategies = getDefaultMergingStrategies();
        mergingStrategies.put(FeatureOption.WATERMARKS, MergingStrategy.OVERWRITING);

        Schema mergedSchema =
                mergeTables(
                        mergingStrategies, sourceSchema, List.of(), derivedWatermarkSpecs, null);

        Schema expectedSchema =
                Schema.newBuilder()
                        .column("one", DataTypes.INT())
                        .column("timestamp", DataTypes.TIMESTAMP())
                        .watermark("timestamp", "`timestamp` - INTERVAL '10' SECOND")
                        .build();

        assertThat(mergedSchema).isEqualTo(expectedSchema);
    }

    @Test
    void mergeConstraintsFromBaseTable() {
        Schema sourceSchema =
                Schema.newBuilder()
                        .column("one", DataTypes.INT().notNull())
                        .column("two", DataTypes.STRING().notNull())
                        .column("three", DataTypes.FLOAT())
                        .primaryKeyNamed("constraint-42", new String[] {"one", "two"})
                        .build();

        Schema mergedSchema =
                mergeTables(
                        getDefaultMergingStrategies(), sourceSchema, List.of(), List.of(), null);

        Schema expectedSchema =
                Schema.newBuilder()
                        .column("one", DataTypes.INT().notNull())
                        .column("two", DataTypes.STRING().notNull())
                        .column("three", DataTypes.FLOAT())
                        .primaryKeyNamed("constraint-42", new String[] {"one", "two"})
                        .build();

        assertThat(mergedSchema).isEqualTo(expectedSchema);
    }

    @Test
    void mergeConstraintsFromDerivedTable() {
        Schema sourceSchema =
                Schema.newBuilder()
                        .column("one", DataTypes.INT().notNull())
                        .column("two", DataTypes.STRING().notNull())
                        .column("three", DataTypes.FLOAT())
                        .build();

        Schema mergedSchema =
                mergeTables(
                        getDefaultMergingStrategies(),
                        sourceSchema,
                        List.of(),
                        List.of(),
                        primaryKey("one", "two"));

        Schema expectedSchema =
                Schema.newBuilder()
                        .column("one", DataTypes.INT().notNull())
                        .column("two", DataTypes.STRING().notNull())
                        .column("three", DataTypes.FLOAT())
                        .primaryKeyNamed("PK_one_two", new String[] {"one", "two"})
                        .build();

        assertThat(mergedSchema).isEqualTo(expectedSchema);
    }

    @Test
    void mergeIncludingConstraintsFailsOnDuplicate() {
        Schema sourceSchema =
                Schema.newBuilder()
                        .column("one", DataTypes.INT().notNull())
                        .column("two", DataTypes.STRING().notNull())
                        .column("three", DataTypes.FLOAT())
                        .primaryKeyNamed("constraint-42", new String[] {"one", "two"})
                        .build();

        assertThatThrownBy(
                        () ->
                                mergeTables(
                                        getDefaultMergingStrategies(),
                                        sourceSchema,
                                        List.of(),
                                        List.of(),
                                        primaryKey("one", "two")))
                .isInstanceOf(ValidationException.class)
                .hasMessage(
                        "The base table already has a primary key. You might want to specify "
                                + "EXCLUDING CONSTRAINTS.");
    }

    @Test
    void mergeExcludingConstraintsOnDuplicate() {
        Schema sourceSchema =
                Schema.newBuilder()
                        .column("one", DataTypes.INT().notNull())
                        .column("two", DataTypes.STRING().notNull())
                        .column("three", DataTypes.FLOAT())
                        .primaryKeyNamed("constraint-42", new String[] {"one", "two", "three"})
                        .build();

        Map<FeatureOption, MergingStrategy> mergingStrategies = getDefaultMergingStrategies();
        mergingStrategies.put(FeatureOption.CONSTRAINTS, MergingStrategy.EXCLUDING);

        Schema mergedSchema =
                mergeTables(
                        mergingStrategies,
                        sourceSchema,
                        List.of(),
                        List.of(),
                        primaryKey("one", "two"));

        Schema expectedSchema =
                Schema.newBuilder()
                        .column("one", DataTypes.INT().notNull())
                        .column("two", DataTypes.STRING().notNull())
                        .column("three", DataTypes.FLOAT())
                        .primaryKeyNamed("PK_one_two", new String[] {"one", "two"})
                        .build();

        assertThat(mergedSchema).isEqualTo(expectedSchema);
    }

    @Test
    void mergeDistributionFromBaseTable() {
        Optional<TableDistribution> sourceDistribution =
                Optional.of(TableDistribution.ofHash(List.of("a"), 3));
        Optional<TableDistribution> mergePartitions =
                util.mergeDistribution(
                        getDefaultMergingStrategies().get(FeatureOption.DISTRIBUTION),
                        sourceDistribution,
                        Optional.empty());

        assertThat(mergePartitions).isEqualTo(sourceDistribution);
    }

    @Test
    void mergeDistributionFromDerivedTable() {
        Optional<TableDistribution> derivedDistribution =
                Optional.of(TableDistribution.ofHash(List.of("a"), 3));
        Optional<TableDistribution> mergePartitions =
                util.mergeDistribution(
                        getDefaultMergingStrategies().get(FeatureOption.DISTRIBUTION),
                        Optional.empty(),
                        derivedDistribution);

        assertThat(mergePartitions).isEqualTo(derivedDistribution);
    }

    @Test
    void mergeIncludingDistributionFailsOnDuplicate() {
        Optional<TableDistribution> sourceDistribution =
                Optional.of(TableDistribution.ofHash(List.of("a"), 3));
        Optional<TableDistribution> derivedDistribution =
                Optional.of(TableDistribution.ofHash(List.of("b"), 3));

        assertThatThrownBy(
                        () ->
                                util.mergeDistribution(
                                        MergingStrategy.INCLUDING,
                                        sourceDistribution,
                                        derivedDistribution))
                .isInstanceOf(ValidationException.class)
                .hasMessage(
                        "The base table already has a distribution defined. You might want "
                                + "to specify EXCLUDING DISTRIBUTION.");
    }

    @Test
    void mergeExcludingDistributionOnDuplicate() {
        Optional<TableDistribution> sourceDistribution =
                Optional.of(TableDistribution.ofHash(List.of("a"), 3));
        Optional<TableDistribution> derivedDistribution =
                Optional.of(TableDistribution.ofHash(List.of("b"), 3));

        Optional<TableDistribution> mergedPartitions =
                util.mergeDistribution(
                        MergingStrategy.EXCLUDING, sourceDistribution, derivedDistribution);

        assertThat(mergedPartitions).isEqualTo(derivedDistribution);
    }

    @Test
    void mergePartitionsFromBaseTable() {
        List<String> sourcePartitions = List.of("col1", "col2");
        List<String> mergePartitions =
                util.mergePartitions(
                        getDefaultMergingStrategies().get(FeatureOption.PARTITIONS),
                        sourcePartitions,
                        List.of());

        assertThat(mergePartitions).isEqualTo(sourcePartitions);
    }

    @Test
    void mergePartitionsFromDerivedTable() {
        List<String> derivedPartitions = List.of("col1", "col2");
        List<String> mergePartitions =
                util.mergePartitions(
                        getDefaultMergingStrategies().get(FeatureOption.PARTITIONS),
                        List.of(),
                        derivedPartitions);

        assertThat(mergePartitions).isEqualTo(derivedPartitions);
    }

    @Test
    void mergeIncludingPartitionsFailsOnDuplicate() {
        List<String> sourcePartitions = List.of("col3", "col4");
        List<String> derivedPartitions = List.of("col1", "col2");

        assertThatThrownBy(
                        () ->
                                util.mergePartitions(
                                        MergingStrategy.INCLUDING,
                                        sourcePartitions,
                                        derivedPartitions))
                .isInstanceOf(ValidationException.class)
                .hasMessage(
                        "The base table already has partitions defined. You might want "
                                + "to specify EXCLUDING PARTITIONS.");
    }

    @Test
    void mergeExcludingPartitionsOnDuplicate() {
        List<String> sourcePartitions = List.of("col3", "col4");
        List<String> derivedPartitions = List.of("col1", "col2");

        List<String> mergedPartitions =
                util.mergePartitions(
                        MergingStrategy.EXCLUDING, sourcePartitions, derivedPartitions);

        assertThat(mergedPartitions).isEqualTo(derivedPartitions);
    }

    @Test
    void mergeOptions() {
        Map<String, String> sourceOptions = new HashMap<>();
        sourceOptions.put("offset", "1");
        sourceOptions.put("format", "json");

        Map<String, String> derivedOptions = new HashMap<>();
        derivedOptions.put("format.ignore-errors", "true");

        Map<String, String> mergedOptions =
                util.mergeOptions(
                        getDefaultMergingStrategies().get(FeatureOption.OPTIONS),
                        sourceOptions,
                        derivedOptions);

        Map<String, String> expectedOptions = new HashMap<>();
        expectedOptions.put("offset", "1");
        expectedOptions.put("format", "json");
        expectedOptions.put("format.ignore-errors", "true");

        assertThat(mergedOptions).isEqualTo(expectedOptions);
    }

    @Test
    void mergeIncludingOptionsFailsOnDuplicate() {
        Map<String, String> sourceOptions = new HashMap<>();
        sourceOptions.put("offset", "1");

        Map<String, String> derivedOptions = new HashMap<>();
        derivedOptions.put("offset", "2");

        assertThatThrownBy(
                        () ->
                                util.mergeOptions(
                                        MergingStrategy.INCLUDING, sourceOptions, derivedOptions))
                .isInstanceOf(ValidationException.class)
                .hasMessage(
                        "There already exists an option ['offset' -> '1']  in the base table. "
                                + "You might want to specify EXCLUDING OPTIONS or "
                                + "OVERWRITING OPTIONS.");
    }

    @Test
    void mergeExcludingOptionsDuplicate() {
        Map<String, String> sourceOptions = new HashMap<>();
        sourceOptions.put("offset", "1");
        sourceOptions.put("format", "json");

        Map<String, String> derivedOptions = new HashMap<>();
        derivedOptions.put("format", "csv");
        derivedOptions.put("format.ignore-errors", "true");

        Map<String, String> mergedOptions =
                util.mergeOptions(MergingStrategy.EXCLUDING, sourceOptions, derivedOptions);

        Map<String, String> expectedOptions = new HashMap<>();
        expectedOptions.put("format", "csv");
        expectedOptions.put("format.ignore-errors", "true");

        assertThat(mergedOptions).isEqualTo(expectedOptions);
    }

    @Test
    void mergeOverwritingOptionsDuplicate() {
        Map<String, String> sourceOptions = new HashMap<>();
        sourceOptions.put("offset", "1");
        sourceOptions.put("format", "json");

        Map<String, String> derivedOptions = new HashMap<>();
        derivedOptions.put("offset", "2");
        derivedOptions.put("format.ignore-errors", "true");

        Map<String, String> mergedOptions =
                util.mergeOptions(MergingStrategy.OVERWRITING, sourceOptions, derivedOptions);

        Map<String, String> expectedOptions = new HashMap<>();
        expectedOptions.put("offset", "2");
        expectedOptions.put("format", "json");
        expectedOptions.put("format.ignore-errors", "true");

        assertThat(mergedOptions).isEqualTo(expectedOptions);
    }

    @Test
    void defaultMergeStrategies() {
        Map<FeatureOption, MergingStrategy> mergingStrategies =
                util.computeMergingStrategies(List.of());

        assertThat(mergingStrategies.get(FeatureOption.OPTIONS))
                .isEqualTo(MergingStrategy.OVERWRITING);
        assertThat(mergingStrategies.get(FeatureOption.PARTITIONS))
                .isEqualTo(MergingStrategy.INCLUDING);
        assertThat(mergingStrategies.get(FeatureOption.CONSTRAINTS))
                .isEqualTo(MergingStrategy.INCLUDING);
        assertThat(mergingStrategies.get(FeatureOption.GENERATED))
                .isEqualTo(MergingStrategy.INCLUDING);
        assertThat(mergingStrategies.get(FeatureOption.WATERMARKS))
                .isEqualTo(MergingStrategy.INCLUDING);
    }

    @Test
    void includingAllMergeStrategyExpansion() {
        List<SqlTableLikeOption> inputOptions =
                List.of(new SqlTableLikeOption(MergingStrategy.INCLUDING, FeatureOption.ALL));

        Map<FeatureOption, MergingStrategy> mergingStrategies =
                util.computeMergingStrategies(inputOptions);

        assertThat(mergingStrategies.get(FeatureOption.OPTIONS))
                .isEqualTo(MergingStrategy.INCLUDING);
        assertThat(mergingStrategies.get(FeatureOption.PARTITIONS))
                .isEqualTo(MergingStrategy.INCLUDING);
        assertThat(mergingStrategies.get(FeatureOption.CONSTRAINTS))
                .isEqualTo(MergingStrategy.INCLUDING);
        assertThat(mergingStrategies.get(FeatureOption.GENERATED))
                .isEqualTo(MergingStrategy.INCLUDING);
        assertThat(mergingStrategies.get(FeatureOption.WATERMARKS))
                .isEqualTo(MergingStrategy.INCLUDING);
    }

    @Test
    void excludingAllMergeStrategyExpansion() {
        List<SqlTableLikeOption> inputOptions =
                List.of(new SqlTableLikeOption(MergingStrategy.EXCLUDING, FeatureOption.ALL));

        Map<FeatureOption, MergingStrategy> mergingStrategies =
                util.computeMergingStrategies(inputOptions);

        assertThat(mergingStrategies.get(FeatureOption.OPTIONS))
                .isEqualTo(MergingStrategy.EXCLUDING);
        assertThat(mergingStrategies.get(FeatureOption.PARTITIONS))
                .isEqualTo(MergingStrategy.EXCLUDING);
        assertThat(mergingStrategies.get(FeatureOption.CONSTRAINTS))
                .isEqualTo(MergingStrategy.EXCLUDING);
        assertThat(mergingStrategies.get(FeatureOption.GENERATED))
                .isEqualTo(MergingStrategy.EXCLUDING);
        assertThat(mergingStrategies.get(FeatureOption.WATERMARKS))
                .isEqualTo(MergingStrategy.EXCLUDING);
    }

    @Test
    void includingAllOverwriteOptionsMergeStrategyExpansion() {
        List<SqlTableLikeOption> inputOptions =
                List.of(
                        new SqlTableLikeOption(MergingStrategy.EXCLUDING, FeatureOption.ALL),
                        new SqlTableLikeOption(
                                MergingStrategy.INCLUDING, FeatureOption.CONSTRAINTS));

        Map<FeatureOption, MergingStrategy> mergingStrategies =
                util.computeMergingStrategies(inputOptions);

        assertThat(mergingStrategies.get(FeatureOption.OPTIONS))
                .isEqualTo(MergingStrategy.EXCLUDING);
        assertThat(mergingStrategies.get(FeatureOption.PARTITIONS))
                .isEqualTo(MergingStrategy.EXCLUDING);
        assertThat(mergingStrategies.get(FeatureOption.CONSTRAINTS))
                .isEqualTo(MergingStrategy.INCLUDING);
        assertThat(mergingStrategies.get(FeatureOption.GENERATED))
                .isEqualTo(MergingStrategy.EXCLUDING);
        assertThat(mergingStrategies.get(FeatureOption.METADATA))
                .isEqualTo(MergingStrategy.EXCLUDING);
        assertThat(mergingStrategies.get(FeatureOption.WATERMARKS))
                .isEqualTo(MergingStrategy.EXCLUDING);
    }

    private ResolvedSchema resolve(Schema schema) {
        return plannerMocks.getCatalogManager().getSchemaResolver().resolve(schema);
    }

    private Schema mergeTables(
            Map<FeatureOption, MergingStrategy> mergingStrategies,
            Schema sourceSchema,
            List<SqlNode> derivedColumns,
            List<SqlWatermark> derivedWatermarkSpecs,
            SqlTableConstraint derivedPrimaryKey) {
        // The source schemas are not necessarily resolvable, use a placeholder type for computed
        // columns.
        final ResolvedSchema resolvedSourceSchema =
                ResolvedSchema.of(
                        sourceSchema.getColumns().stream()
                                .filter(UnresolvedComputedColumn.class::isInstance)
                                .map(
                                        column ->
                                                Column.computed(
                                                        column.getName(),
                                                        ResolvedExpressionMock.of(
                                                                DataTypes.INT(), column.getName())))
                                .collect(Collectors.toList()));
        return util.mergeTables(
                mergingStrategies,
                sourceSchema,
                resolvedSourceSchema,
                derivedColumns,
                derivedWatermarkSpecs,
                derivedPrimaryKey);
    }

    private Map<FeatureOption, MergingStrategy> getDefaultMergingStrategies() {
        return util.computeMergingStrategies(List.of());
    }

    private SqlNode regularColumn(String name, DataType type) {
        LogicalType logicalType = type.getLogicalType();
        return new SqlRegularColumn(
                SqlParserPos.ZERO,
                identifier(name),
                null,
                SqlTypeUtil.convertTypeToSpec(
                                typeFactory.createFieldTypeFromLogicalType(logicalType))
                        .withNullable(logicalType.isNullable()),
                null);
    }

    private SqlNode computedColumn(String name, SqlNode expression) {
        return new SqlComputedColumn(SqlParserPos.ZERO, identifier(name), null, expression);
    }

    private SqlNode metadataColumn(String name, DataType type, boolean isVirtual) {
        final LogicalType logicalType = type.getLogicalType();
        return new SqlMetadataColumn(
                SqlParserPos.ZERO,
                identifier(name),
                null,
                SqlTypeUtil.convertTypeToSpec(
                                typeFactory.createFieldTypeFromLogicalType(logicalType))
                        .withNullable(logicalType.isNullable()),
                null,
                isVirtual);
    }

    private SqlNode plus(String column, String value) {
        return new SqlBasicCall(
                SqlStdOperatorTable.PLUS,
                new SqlNode[] {
                    identifier(column), SqlLiteral.createExactNumeric(value, SqlParserPos.ZERO)
                },
                SqlParserPos.ZERO);
    }

    private SqlNode boundedStrategy(String rowtimeColumn, String delay) {
        return new SqlBasicCall(
                SqlStdOperatorTable.MINUS,
                new SqlNode[] {
                    identifier(rowtimeColumn),
                    SqlLiteral.createInterval(
                            1,
                            delay,
                            new SqlIntervalQualifier(
                                    TimeUnit.SECOND, TimeUnit.SECOND, SqlParserPos.ZERO),
                            SqlParserPos.ZERO)
                },
                SqlParserPos.ZERO);
    }

    private SqlIdentifier identifier(String name) {
        return new SqlIdentifier(name, SqlParserPos.ZERO);
    }

    private SqlTableConstraint primaryKey(String... columns) {
        return new SqlTableConstraint(
                null,
                SqlUniqueSpec.PRIMARY_KEY.symbol(SqlParserPos.ZERO),
                new SqlNodeList(
                        Arrays.stream(columns).map(this::identifier).collect(Collectors.toList()),
                        SqlParserPos.ZERO),
                SqlConstraintEnforcement.ENFORCED.symbol(SqlParserPos.ZERO),
                true,
                SqlParserPos.ZERO);
    }
}
