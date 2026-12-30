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

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.configuration.CoreOptions;
import org.apache.flink.connector.source.TerminatingLogic;
import org.apache.flink.connector.source.ValuesSource;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.SourceProvider;
import org.apache.flink.table.connector.source.abilities.SupportsProjectionPushDown;
import org.apache.flink.table.connector.source.abilities.SupportsWatermarkPushDown;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.planner.factories.TableFactoryHarness;
import org.apache.flink.table.planner.factories.TestValuesTableFactory;
import org.apache.flink.table.planner.runtime.utils.StreamingTestBase;
import org.apache.flink.table.runtime.typeutils.InternalSerializers;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.flink.types.Row;
import org.apache.flink.util.CollectionUtil;

import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/** IT tests for verifying watermarks behaviour. */
class WatermarkITCase extends StreamingTestBase {

    @Test
    void testWatermarkNotMovingBack() {
        List<Row> data =
                Arrays.asList(
                        Row.of(1, LocalDateTime.parse("2024-01-01T00:00:00")),
                        Row.of(3, LocalDateTime.parse("2024-01-03T00:00:00")),
                        Row.of(2, LocalDateTime.parse("2024-01-02T00:00:00")));

        String dataId = TestValuesTableFactory.registerData(data);

        final String ddl =
                String.format(
                        "CREATE Table VirtualTable (\n"
                                + "  a INT,\n"
                                + "  c TIMESTAMP(3),\n"
                                + "  WATERMARK FOR c as c\n"
                                + ") with (\n"
                                + "  'connector' = 'values',\n"
                                + "  'bounded' = 'false',\n"
                                + "  'scan.watermark.emit.strategy' = 'on-periodic',\n"
                                + "  'enable-watermark-push-down' = 'true',\n"
                                + "  'disable-lookup' = 'true',\n"
                                + "  'data-id' = '%s'\n"
                                + ")\n",
                        dataId);

        tEnv().executeSql(ddl);
        tEnv().getConfig().set(CoreOptions.DEFAULT_PARALLELISM, 1);
        String query = "SELECT a, c, CURRENT_WATERMARK(c) FROM VirtualTable ORDER BY c";

        final List<Row> result = CollectionUtil.iteratorToList(tEnv().executeSql(query).collect());
        final List<String> actualWatermarks =
                TestValuesTableFactory.getWatermarkOutput("VirtualTable").stream()
                        .map(
                                x ->
                                        TimestampData.fromEpochMillis(x.getTimestamp())
                                                .toLocalDateTime()
                                                .toString())
                        .collect(Collectors.toList());

        // Underneath, we use FromElementSourceFunctionWithWatermark which is a SourceFunction.
        // SourceFunction does not support watermark moving back. SourceStreamTask does not support
        // WatermarkGenerator natively.
        //
        // The test implementation calls WatermarkGenerator#onPeriodicEmit after each record, which
        // makes the test deterministic.
        //
        // Additionally, the GeneratedWatermarkGeneratorSupplier does not deduplicate already
        // emitted watermarks. This is usually handled by the target WatermarkOutput. In this test,
        // we do not deduplicate watermarks because we use TestValuesWatermarkOutput.
        // Given the fact watermarks are generated after every record and we don't deduplicate them,
        // we have "2024-01-03T00:00" twice in the expected watermarks.
        //
        // Since the third row is late, the ORDER BY filters the late event. Thus, the result
        // contains only 2 elements.
        assertThat(actualWatermarks)
                .containsExactly("2024-01-01T00:00", "2024-01-03T00:00", "2024-01-03T00:00");
        assertThat(result)
                .containsExactly(
                        Row.of(1, LocalDateTime.parse("2024-01-01T00:00"), null),
                        Row.of(
                                3,
                                LocalDateTime.parse("2024-01-03T00:00"),
                                LocalDateTime.parse("2024-01-01T00:00")));
    }

    @Test
    void testWatermarkPushedIntoSourceProvider() {
        env().setParallelism(1);
        tEnv().createTable(
                        "SourceProviderTable",
                        TableFactoryHarness.newBuilder()
                                .schema(
                                        Schema.newBuilder()
                                                .column("a", DataTypes.INT())
                                                .column("b", DataTypes.STRING())
                                                .column("c", DataTypes.TIMESTAMP(3))
                                                .columnByExpression("d", "c - INTERVAL '5' SECOND")
                                                .watermark("d", "d - INTERVAL '1' SECOND")
                                                .build())
                                .source(new SourceProviderTableSource(new int[] {0, 1, 2}))
                                .build());

        // Column b is not read, so the watermark expression refers to the projected row type.
        final String query =
                "SELECT a, CURRENT_WATERMARK(d) FROM SourceProviderTable "
                        + "/*+ OPTIONS('scan.watermark.emit.strategy' = 'on-event') */";
        assertThat(tEnv().explainSql(query)).contains("project=[a, c], watermark=[");

        final List<Row> result = CollectionUtil.iteratorToList(tEnv().executeSql(query).collect());

        assertThat(result)
                .containsExactly(
                        Row.of(1, null),
                        Row.of(2, LocalDateTime.parse("2024-01-01T00:00:04")),
                        Row.of(3, LocalDateTime.parse("2024-01-01T00:00:14")));
    }

    /**
     * A table source that returns a {@link SourceProvider} and leaves it to the planner to apply
     * the pushed watermark strategy.
     */
    private static class SourceProviderTableSource extends TableFactoryHarness.ScanSourceBase
            implements SupportsWatermarkPushDown, SupportsProjectionPushDown {

        private static final List<Object[]> DATA =
                Arrays.asList(
                        new Object[] {1, "x", "2024-01-01T00:00:10"},
                        new Object[] {2, "y", "2024-01-01T00:00:20"},
                        new Object[] {3, "z", "2024-01-01T00:00:30"});

        private int[] projection;

        private SourceProviderTableSource(int[] projection) {
            super(false);
            this.projection = projection;
        }

        @Override
        public boolean supportsNestedProjection() {
            return false;
        }

        @Override
        public void applyProjection(int[][] projectedFields, DataType producedDataType) {
            projection = Arrays.stream(projectedFields).mapToInt(path -> path[0]).toArray();
        }

        @Override
        public void applyWatermark(WatermarkStrategy<RowData> watermarkStrategy) {}

        @Override
        public ScanRuntimeProvider getScanRuntimeProvider(ScanContext context) {
            final LogicalType[] types = {new IntType(), new VarCharType(), new TimestampType(3)};
            final RowType producedType =
                    RowType.of(
                            Arrays.stream(projection)
                                    .mapToObj(field -> types[field])
                                    .toArray(LogicalType[]::new));
            final List<RowData> rows =
                    DATA.stream()
                            .map(
                                    row ->
                                            GenericRowData.of(
                                                    row[0],
                                                    StringData.fromString((String) row[1]),
                                                    TimestampData.fromLocalDateTime(
                                                            LocalDateTime.parse((String) row[2]))))
                            .map(
                                    row ->
                                            GenericRowData.of(
                                                    Arrays.stream(projection)
                                                            .mapToObj(row::getField)
                                                            .toArray()))
                            .collect(Collectors.toList());
            return SourceProvider.of(
                    new ValuesSource(
                            TerminatingLogic.FINITE,
                            Boundedness.CONTINUOUS_UNBOUNDED,
                            rows,
                            InternalSerializers.create(producedType)));
        }

        @Override
        public DynamicTableSource copy() {
            return new SourceProviderTableSource(projection);
        }
    }
}
