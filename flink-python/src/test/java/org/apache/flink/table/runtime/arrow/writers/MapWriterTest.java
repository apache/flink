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

package org.apache.flink.table.runtime.arrow.writers;

import org.apache.flink.table.data.GenericArrayData;
import org.apache.flink.table.data.GenericMapData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.arrow.ArrowUtils;
import org.apache.flink.table.runtime.arrow.ArrowWriter;
import org.apache.flink.table.types.logical.ArrayType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.MapType;
import org.apache.flink.table.types.logical.RowType;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.Collections;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link MapWriter}. */
class MapWriterTest {

    @ParameterizedTest(name = "{0}")
    @MethodSource("rowsWithNullMapKey")
    void testRejectNullKey(LogicalType fieldType, Object fieldValue) {
        final RowType rowType = RowType.of(fieldType);
        final RowData row = GenericRowData.of(fieldValue);

        try (RootAllocator allocator = new RootAllocator(Long.MAX_VALUE);
                VectorSchemaRoot root =
                        VectorSchemaRoot.create(ArrowUtils.toArrowSchema(rowType), allocator)) {
            final ArrowWriter<RowData> writer = ArrowUtils.createRowDataArrowWriter(root, rowType);

            assertThatThrownBy(() -> writer.write(row))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Arrow does not support NULL map keys.");
        }
    }

    private static Stream<Arguments> rowsWithNullMapKey() {
        return Stream.of(true, false)
                .flatMap(
                        nullableKey -> {
                            final MapType mapType =
                                    new MapType(new IntType(nullableKey), new IntType());
                            final GenericMapData map =
                                    new GenericMapData(Collections.singletonMap(null, 1));
                            return Stream.of(
                                    Arguments.of(mapType, map),
                                    Arguments.of(
                                            new ArrayType(mapType),
                                            new GenericArrayData(new Object[] {map})),
                                    Arguments.of(RowType.of(mapType), GenericRowData.of(map)),
                                    Arguments.of(
                                            new MapType(new IntType(false), mapType),
                                            new GenericMapData(Collections.singletonMap(1, map))));
                        });
    }
}
