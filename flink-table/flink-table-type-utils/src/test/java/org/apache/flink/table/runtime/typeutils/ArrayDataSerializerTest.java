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

package org.apache.flink.table.runtime.typeutils;

import org.apache.flink.api.common.typeutils.SerializerTestBase;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.ArrayData;
import org.apache.flink.table.data.GenericArrayData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.binary.BinaryArrayData;
import org.apache.flink.table.data.columnar.ColumnarArrayData;
import org.apache.flink.table.data.columnar.vector.ColumnVector;
import org.apache.flink.table.data.columnar.vector.heap.HeapBytesVector;
import org.apache.flink.table.data.columnar.vector.heap.HeapIntVector;
import org.apache.flink.table.data.columnar.vector.heap.HeapLongVector;
import org.apache.flink.table.data.writer.BinaryArrayWriter;
import org.apache.flink.table.types.DataType;
import org.apache.flink.testutils.DeeplyEqualsChecker;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/** A test for the {@link ArrayDataSerializer}. */
class ArrayDataSerializerTest extends SerializerTestBase<ArrayData> {

    public ArrayDataSerializerTest() {
        super(
                new DeeplyEqualsChecker()
                        .withCustomCheck(
                                (o1, o2) -> o1 instanceof ArrayData && o2 instanceof ArrayData,
                                (o1, o2, checker) -> {
                                    ArrayData array1 = (ArrayData) o1;
                                    ArrayData array2 = (ArrayData) o2;
                                    if (array1.size() != array2.size()) {
                                        return false;
                                    }
                                    for (int i = 0; i < array1.size(); i++) {
                                        if (!array1.isNullAt(i) || !array2.isNullAt(i)) {
                                            if (array1.isNullAt(i) || array2.isNullAt(i)) {
                                                return false;
                                            } else {
                                                if (!array1.getString(i)
                                                        .equals(array2.getString(i))) {
                                                    return false;
                                                }
                                            }
                                        }
                                    }
                                    return true;
                                }));
    }

    @Override
    protected ArrayDataSerializer createSerializer() {
        return new ArrayDataSerializer(DataTypes.STRING().getLogicalType());
    }

    @Override
    protected int getLength() {
        return -1;
    }

    @Override
    protected Class<ArrayData> getTypeClass() {
        return ArrayData.class;
    }

    @Override
    protected ArrayData[] getTestData() {
        return new ArrayData[] {
            new GenericArrayData(
                    new StringData[] {
                        StringData.fromString("11"), null, StringData.fromString("ke")
                    }),
            createArray("11", "haa"),
            createArray("11", "haa", "ke"),
            createArray("11", "haa", "ke"),
            createArray("11", "lele", "haa", "ke"),
            createColumnarArray("11", "lele", "haa", "ke"),
            createCustomTypeArray("11", "lele", "haa", "ke"),
            createCustomTypeArray("111", "lelele", "haaa", "kee")
        };
    }

    @ParameterizedTest
    @MethodSource("primitiveArrays")
    void testCopyPrimitiveArray(DataType elementType, GenericArrayData array) {
        final ArrayData copy = new ArrayDataSerializer(elementType.getLogicalType()).copy(array);

        assertThat(copy).isEqualTo(array).isNotSameAs(array);
    }

    private static Stream<Arguments> primitiveArrays() {
        return Stream.of(
                Arguments.of(DataTypes.INT(), new GenericArrayData(new int[] {1, 2})),
                Arguments.of(DataTypes.DATE(), new GenericArrayData(new int[] {1, 2})),
                Arguments.of(DataTypes.TIME(), new GenericArrayData(new int[] {1, 2})),
                Arguments.of(
                        DataTypes.INTERVAL(DataTypes.MONTH()),
                        new GenericArrayData(new int[] {1, 2})),
                Arguments.of(
                        DataTypes.INTERVAL(DataTypes.DAY()),
                        new GenericArrayData(new long[] {1L, 2L})));
    }

    @ParameterizedTest
    @MethodSource("columnarArrays")
    void testCopyColumnarPrimitiveArray(
            DataType elementType, ColumnVector vector, GenericArrayData expected) {
        final ArrayData copy =
                new ArrayDataSerializer(elementType.notNull().getLogicalType())
                        .copy(new ColumnarArrayData(vector, 0, 2));

        assertThat(copy).isEqualTo(expected);
    }

    private static Stream<Arguments> columnarArrays() {
        final HeapIntVector ints = new HeapIntVector(2);
        ints.fill(1);
        final HeapLongVector longs = new HeapLongVector(2);
        longs.fill(1L);
        final GenericArrayData expectedInts = new GenericArrayData(new int[] {1, 1});
        final GenericArrayData expectedLongs = new GenericArrayData(new long[] {1L, 1L});

        return Stream.of(
                Arguments.of(DataTypes.INT(), ints, expectedInts),
                Arguments.of(DataTypes.DATE(), ints, expectedInts),
                Arguments.of(DataTypes.TIME(), ints, expectedInts),
                Arguments.of(DataTypes.INTERVAL(DataTypes.MONTH()), ints, expectedInts),
                Arguments.of(DataTypes.BIGINT(), longs, expectedLongs),
                Arguments.of(DataTypes.INTERVAL(DataTypes.DAY()), longs, expectedLongs));
    }

    static BinaryArrayData createArray(String... vs) {
        BinaryArrayData array = new BinaryArrayData();
        BinaryArrayWriter writer = new BinaryArrayWriter(array, vs.length, 8);
        for (int i = 0; i < vs.length; i++) {
            writer.writeString(i, StringData.fromString(vs[i]));
        }
        writer.complete();
        return array;
    }

    private static ColumnarArrayData createColumnarArray(String... vs) {
        HeapBytesVector vector = new HeapBytesVector(vs.length);
        for (String v : vs) {
            vector.fill(v.getBytes(StandardCharsets.UTF_8));
        }
        return new ColumnarArrayData(vector, 0, vs.length);
    }

    static ArrayData createCustomTypeArray(String... vs) {
        BinaryArrayData binaryArrayData = createArray(vs);
        Object customArrayData =
                Proxy.newProxyInstance(
                        ArrayDataSerializerTest.class.getClassLoader(),
                        new Class[] {ArrayData.class},
                        (proxy, method, args) -> method.invoke(binaryArrayData, args));
        return (ArrayData) customArrayData;
    }
}
