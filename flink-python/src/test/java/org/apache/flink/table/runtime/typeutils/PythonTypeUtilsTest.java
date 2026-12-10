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

package org.apache.flink.table.runtime.typeutils;

import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.fnexecution.v1.FlinkFnApi;
import org.apache.flink.table.catalog.UnresolvedIdentifier;
import org.apache.flink.table.data.ArrayData;
import org.apache.flink.table.data.GenericArrayData;
import org.apache.flink.table.data.GenericMapData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.MapData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.types.logical.ArrayType;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LocalZonedTimestampType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.MapType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.UnresolvedUserDefinedType;
import org.apache.flink.table.types.logical.VarCharType;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link PythonTypeUtils}. */
class PythonTypeUtilsTest {

    @Test
    void testLogicalTypetoInternalSerializer() {
        List<RowType.RowField> rowFields = new ArrayList<>();
        rowFields.add(new RowType.RowField("f1", new BigIntType()));
        RowType rowType = new RowType(rowFields);
        TypeSerializer baseSerializer = PythonTypeUtils.toInternalSerializer(rowType);
        assertThat(baseSerializer).isInstanceOf(RowDataSerializer.class);

        assertThat(((RowDataSerializer) baseSerializer).getArity()).isEqualTo(1);
    }

    @Test
    void testLogicalTypeToProto() {
        List<RowType.RowField> rowFields = new ArrayList<>();
        rowFields.add(new RowType.RowField("f1", new BigIntType()));
        RowType rowType = new RowType(rowFields);
        FlinkFnApi.Schema.FieldType protoType =
                rowType.accept(new PythonTypeUtils.LogicalTypeToProtoTypeConverter());
        FlinkFnApi.Schema schema = protoType.getRowSchema();
        assertThat(schema.getFieldsCount()).isEqualTo(1);
        assertThat(schema.getFields(0).getName()).isEqualTo("f1");
        assertThat(schema.getFields(0).getType().getTypeName())
                .isEqualTo(FlinkFnApi.Schema.TypeName.BIGINT);
    }

    @Test
    void testLogicalTypeToDataConverter() {
        PythonTypeUtils.DataConverter converter = PythonTypeUtils.toDataConverter(new IntType());

        GenericRowData data = new GenericRowData(1);
        data.setField(0, 10);
        Object externalData = converter.toExternal(data, 0);
        assertThat(externalData).isInstanceOf(Long.class);
        assertThat(externalData).isEqualTo(10L);
    }

    @Test
    void testLocalZonedTimestampDataConverter() {
        // A negative epoch with microseconds checks the floor division in both directions.
        TimestampData timestamp =
                TimestampData.fromInstant(Instant.parse("1969-12-31T23:59:59.123456Z"));
        long micros = -876_544L;
        PythonTypeUtils.DataConverter converter =
                PythonTypeUtils.toDataConverter(new LocalZonedTimestampType(6));

        assertThat(converter.toExternal(GenericRowData.of(timestamp), 0)).isEqualTo(micros);
        assertThat(converter.toInternal(micros)).isEqualTo(timestamp);
        assertThat(converter.toExternal(GenericRowData.of((Object) null), 0)).isNull();
        assertThat(converter.toInternal(null)).isNull();

        // Like the process-mode coder, TIMESTAMP_LTZ(3) drops the sub-millisecond digits of a
        // returned value: 23:59:59.123456 is stored as 23:59:59.123.
        assertThat(
                        PythonTypeUtils.toDataConverter(new LocalZonedTimestampType(3))
                                .toInternal(micros))
                .isEqualTo(TimestampData.fromEpochMillis(-877L));
    }

    @Test
    void testNestedLocalZonedTimestampDataConverter() {
        TimestampData timestamp = TimestampData.fromEpochMillis(1_000L);
        LocalZonedTimestampType elementType = new LocalZonedTimestampType(3);

        PythonTypeUtils.DataConverter arrayConverter =
                PythonTypeUtils.toDataConverter(new ArrayType(elementType));
        assertThat(
                        (Object[])
                                arrayConverter.toExternal(
                                        GenericRowData.of(
                                                new GenericArrayData(
                                                        new Object[] {timestamp, null})),
                                        0))
                .containsExactly(1_000_000L, null);
        ArrayData array = (ArrayData) arrayConverter.toInternal(new Object[] {1_000_000L, null});
        assertThat(array.getTimestamp(0, 3)).isEqualTo(timestamp);
        assertThat(array.isNullAt(1)).isTrue();

        PythonTypeUtils.DataConverter mapConverter =
                PythonTypeUtils.toDataConverter(
                        new MapType(new VarCharType(VarCharType.MAX_LENGTH), elementType));
        assertThat(
                        mapConverter.toExternal(
                                GenericRowData.of(
                                        new GenericMapData(
                                                Collections.singletonMap(
                                                        StringData.fromString("k"), timestamp))),
                                0))
                .isEqualTo(Collections.singletonMap("k", 1_000_000L));
        MapData map = (MapData) mapConverter.toInternal(Collections.singletonMap("k", 1_000_000L));
        assertThat(map.valueArray().getTimestamp(0, 3)).isEqualTo(timestamp);

        PythonTypeUtils.DataConverter rowConverter =
                PythonTypeUtils.toDataConverter(RowType.of(elementType));
        Object[] externalRow =
                (Object[])
                        rowConverter.toExternal(GenericRowData.of(GenericRowData.of(timestamp)), 0);
        assertThat((Object[]) externalRow[1]).containsExactly(1_000_000L);
        RowData row =
                (RowData) rowConverter.toInternal(new Object[] {0L, new Object[] {1_000_000L}});
        assertThat(row.getTimestamp(0, 3)).isEqualTo(timestamp);
    }

    @Test
    void testUnsupportedTypeSerializer() {
        LogicalType logicalType =
                new UnresolvedUserDefinedType(UnresolvedIdentifier.of("cat", "db", "MyType"));
        String expectedTestException =
                "Python UDF doesn't support logical type `cat`.`db`.`MyType` currently.";
        assertThatThrownBy(() -> PythonTypeUtils.toInternalSerializer(logicalType))
                .hasStackTraceContaining(expectedTestException);
    }
}
