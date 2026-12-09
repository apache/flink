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

package org.apache.flink.table.runtime.typeutils.benchmark;

import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.core.memory.MemorySegment;
import org.apache.flink.core.memory.MemorySegmentFactory;
import org.apache.flink.core.memory.RandomAccessInputView;
import org.apache.flink.core.memory.RandomAccessOutputView;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.binary.BinaryRowData;
import org.apache.flink.table.runtime.typeutils.BinaryRowDataSerializer;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.runtime.typeutils.benchmark.SqlSerializationBenchmarkData.InputKind;
import org.apache.flink.table.runtime.typeutils.benchmark.SqlSerializationBenchmarkData.Schema;
import org.apache.flink.table.runtime.typeutils.benchmark.SqlSerializationBenchmarkData.StringBacking;
import org.apache.flink.table.types.logical.RowType;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;

import static org.apache.flink.table.runtime.typeutils.benchmark.SqlSerializationBenchmarkData.InputKind.BINARY;
import static org.apache.flink.table.runtime.typeutils.benchmark.SqlSerializationBenchmarkData.InputKind.BOXED_WRAPPER;
import static org.apache.flink.table.runtime.typeutils.benchmark.SqlSerializationBenchmarkData.InputKind.GENERIC;
import static org.apache.flink.table.runtime.typeutils.benchmark.SqlSerializationBenchmarkData.InputKind.JOINED;

/**
 * Benchmark for the internal SQL row serializers on the paths that SQL jobs exercise per record.
 * The JMH executor lives in flink-benchmarks; every method processes {@link #ROWS_PER_INVOCATION}
 * rows.
 *
 * <ul>
 *   <li>{@link #copyRows()}: {@link RowDataSerializer#copy(RowData)} as called between chained
 *       operators when object reuse is disabled.
 *   <li>{@link #serializeFixedRows()}, {@link #serializeVarLenRows()}, {@link
 *       #serializeNestedRows()}: {@link RowDataSerializer#serialize} of non-binary rows, as on
 *       network exchanges and for RocksDB values. The fields are split into three schemas so that a
 *       regression in one kind of field is not diluted by the others.
 *   <li>{@link #serializeAndDeserializeBinaryRows()}: binary rows written and read back, as for
 *       RocksDB keys, forwarded rows and every network read.
 *   <li>{@link #serializeAndMapPagedRows()}: rows written to and mapped from memory pages, as in
 *       sort and hash buffers and the window buffer.
 *   <li>{@link #readVarLenRows()}: binary rows read from bytes with every field accessed, as by an
 *       operator after a network read or a state lookup. A binary row decodes a field only when it
 *       is accessed, so reading rows back without accessing their fields leaves this cost out.
 *   <li>{@link #serializeAndReadVariantRows()}: rows with a VARIANT document written, read back and
 *       the document copied out of the row. The document is not parsed.
 * </ul>
 *
 * <p>Each input array mixes the {@link RowData} implementations a serializer receives in a job, so
 * the JIT compiles the serializer for several receiver types as it does in a task manager.
 */
public class RowDataSerializationBenchmark {

    public static final int ROWS_PER_INVOCATION = 256;

    static final int DISTINCT_ROWS = 1024;

    static final int PAGE_SIZE = 32 * 1024;

    private final Object[] results = new Object[ROWS_PER_INVOCATION];

    private final DataOutputSerializer output = new DataOutputSerializer(1024 * 1024);

    private final DataInputDeserializer input = new DataInputDeserializer();

    private int offset;

    private RowDataSerializer mixedSerializer;
    private RowData[] copyInputs;
    private BinaryRowData[] binaryInputs;
    private RowData[] pagedInputs;

    private RowDataSerializer fixedSerializer;
    private RowData[] fixedInputs;

    private RowDataSerializer varLenSerializer;
    private SqlSerializationBenchmarkData.FreshStringRows varLenInputs;

    private RowDataSerializer nestedSerializer;
    private RowData[] nestedInputs;

    private RowData[] varLenReadInputs;
    private byte[] varLenBytes;
    private int[] varLenOffsets;
    private RowData.FieldGetter[] varLenGetters;
    private Object[] varLenFields;

    private RowDataSerializer variantSerializer;
    private RowData[] variantInputs;
    private RowData.FieldGetter variantGetter;

    private BinaryRowDataSerializer binaryRowSerializer;
    private RandomAccessOutputView pagedOutput;
    private RandomAccessInputView pagedInput;
    private BinaryRowData reusedRow;

    public void setUp() {
        final RowType mixedType = SqlSerializationBenchmarkData.MIXED.rowType;
        mixedSerializer = new RowDataSerializer(mixedType);

        // Apart from the var-len rows, inputs hold strings that are already UTF-8 encoded: a string
        // created from a Java String is encoded in place on first use, so it would only be
        // encoded during warm-up anyway. The encoding is measured by serializeVarLenRows().
        final GenericRowData[] copyRows =
                SqlSerializationBenchmarkData.genericRows(
                        SqlSerializationBenchmarkData.MIXED,
                        DISTINCT_ROWS,
                        StringBacking.UTF8_BYTES);
        SqlSerializationBenchmarkData.useNestedRowData(
                copyRows, (RowType) mixedType.getTypeAt(mixedType.getFieldCount() - 1));
        copyInputs = convert(copyRows, mixedType, GENERIC, BOXED_WRAPPER, JOINED, BINARY);

        binaryInputs = new BinaryRowData[DISTINCT_ROWS];
        for (int i = 0; i < DISTINCT_ROWS; i++) {
            binaryInputs[i] = mixedSerializer.toBinaryRow(copyRows[i]).copy();
        }

        pagedInputs =
                SqlSerializationBenchmarkData.rows(
                        SqlSerializationBenchmarkData.MIXED,
                        DISTINCT_ROWS,
                        StringBacking.UTF8_BYTES,
                        GENERIC,
                        BOXED_WRAPPER,
                        JOINED);

        fixedSerializer = new RowDataSerializer(SqlSerializationBenchmarkData.FIXED.rowType);
        fixedInputs = nonBinaryRows(SqlSerializationBenchmarkData.FIXED);
        varLenSerializer = new RowDataSerializer(SqlSerializationBenchmarkData.VAR_LEN.rowType);
        varLenInputs =
                SqlSerializationBenchmarkData.freshStringRows(
                        SqlSerializationBenchmarkData.VAR_LEN,
                        DISTINCT_ROWS,
                        GENERIC,
                        BOXED_WRAPPER,
                        JOINED);
        nestedSerializer = new RowDataSerializer(SqlSerializationBenchmarkData.NESTED.rowType);
        nestedInputs = nonBinaryRows(SqlSerializationBenchmarkData.NESTED);

        final RowType varLenType = SqlSerializationBenchmarkData.VAR_LEN.rowType;
        varLenReadInputs = nonBinaryRows(SqlSerializationBenchmarkData.VAR_LEN);
        final DataOutputSerializer varLenOutput = new DataOutputSerializer(1024 * 1024);
        varLenOffsets = new int[DISTINCT_ROWS + 1];
        for (int i = 0; i < DISTINCT_ROWS; i++) {
            varLenOffsets[i] = varLenOutput.length();
            serializeUnchecked(varLenSerializer, varLenReadInputs[i], varLenOutput);
        }
        varLenOffsets[DISTINCT_ROWS] = varLenOutput.length();
        varLenBytes = varLenOutput.getCopyOfBuffer();
        varLenGetters = new RowData.FieldGetter[varLenType.getFieldCount()];
        for (int i = 0; i < varLenGetters.length; i++) {
            varLenGetters[i] = RowData.createFieldGetter(varLenType.getTypeAt(i), i);
        }
        varLenFields = new Object[ROWS_PER_INVOCATION * varLenGetters.length];

        final RowType variantType = SqlSerializationBenchmarkData.VARIANT.rowType;
        variantSerializer = new RowDataSerializer(variantType);
        variantInputs = nonBinaryRows(SqlSerializationBenchmarkData.VARIANT);
        variantGetter = RowData.createFieldGetter(variantType.getTypeAt(1), 1);

        binaryRowSerializer = new BinaryRowDataSerializer(mixedType.getFieldCount());
        final MemorySegment[] pages = new MemorySegment[64];
        for (int i = 0; i < pages.length; i++) {
            pages[i] = MemorySegmentFactory.allocateUnpooledSegment(PAGE_SIZE);
        }
        pagedOutput = new RandomAccessOutputView(pages, PAGE_SIZE);
        pagedInput = new RandomAccessInputView(new ArrayList<>(Arrays.asList(pages)), PAGE_SIZE);
        reusedRow = binaryRowSerializer.createInstance();
    }

    public Object[] copyRows() {
        final int start = nextOffset();
        for (int i = 0; i < ROWS_PER_INVOCATION; i++) {
            results[i] = mixedSerializer.copy(copyInputs[start + i]);
        }
        return results;
    }

    public int serializeFixedRows() throws IOException {
        return serialize(fixedSerializer, fixedInputs);
    }

    /** Includes the UTF-8 encoding of strings that a source created from Java strings. */
    public int serializeVarLenRows() throws IOException {
        final int start = nextOffset();
        output.clear();
        for (int i = 0; i < ROWS_PER_INVOCATION; i++) {
            varLenInputs.refresh(start + i);
            varLenSerializer.serialize(varLenInputs.rows[start + i], output);
        }
        return output.length();
    }

    public int serializeNestedRows() throws IOException {
        return serialize(nestedSerializer, nestedInputs);
    }

    public Object[] serializeAndDeserializeBinaryRows() throws IOException {
        final int start = nextOffset();
        output.clear();
        for (int i = 0; i < ROWS_PER_INVOCATION; i++) {
            mixedSerializer.serialize(binaryInputs[start + i], output);
        }
        input.setBuffer(output.getSharedBuffer(), 0, output.length());
        for (int i = 0; i < ROWS_PER_INVOCATION; i++) {
            results[i] = mixedSerializer.deserialize(input);
        }
        return results;
    }

    /** Returns the total size of the mapped rows, which depends on every row being read. */
    public int serializeAndMapPagedRows() throws IOException {
        final int start = nextOffset();
        pagedOutput.setWritePosition(0);
        for (int i = 0; i < ROWS_PER_INVOCATION; i++) {
            mixedSerializer.serializeToPages(pagedInputs[start + i], pagedOutput);
        }
        pagedInput.setReadPosition(0);
        int mappedBytes = 0;
        for (int i = 0; i < ROWS_PER_INVOCATION; i++) {
            reusedRow = binaryRowSerializer.mapFromPages(reusedRow, pagedInput);
            mappedBytes += reusedRow.getSizeInBytes();
        }
        return mappedBytes;
    }

    /**
     * Returns the values of all fields. Each row is read the way a non-reusing input or a state
     * lookup reads it, into a new binary row.
     */
    public Object[] readVarLenRows() throws IOException {
        final int start = nextOffset();
        final int from = varLenOffsets[start];
        input.setBuffer(varLenBytes, from, varLenOffsets[start + ROWS_PER_INVOCATION] - from);
        int field = 0;
        for (int i = 0; i < ROWS_PER_INVOCATION; i++) {
            final RowData row = varLenSerializer.deserialize(input);
            for (RowData.FieldGetter getter : varLenGetters) {
                varLenFields[field++] = getter.getFieldOrNull(row);
            }
        }
        return varLenFields;
    }

    /** Returns the documents copied out of the rows read back. */
    public Object[] serializeAndReadVariantRows() throws IOException {
        final int start = nextOffset();
        output.clear();
        for (int i = 0; i < ROWS_PER_INVOCATION; i++) {
            variantSerializer.serialize(variantInputs[start + i], output);
        }
        input.setBuffer(output.getSharedBuffer(), 0, output.length());
        for (int i = 0; i < ROWS_PER_INVOCATION; i++) {
            results[i] = variantGetter.getFieldOrNull(variantSerializer.deserialize(input));
        }
        return results;
    }

    private int serialize(RowDataSerializer serializer, RowData[] inputs) throws IOException {
        final int start = nextOffset();
        output.clear();
        for (int i = 0; i < ROWS_PER_INVOCATION; i++) {
            serializer.serialize(inputs[start + i], output);
        }
        return output.length();
    }

    private int nextOffset() {
        final int start = offset;
        offset = (offset + ROWS_PER_INVOCATION) % DISTINCT_ROWS;
        return start;
    }

    private static void serializeUnchecked(
            RowDataSerializer serializer, RowData row, DataOutputSerializer target) {
        try {
            serializer.serialize(row, target);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static RowData[] nonBinaryRows(Schema schema) {
        return SqlSerializationBenchmarkData.rows(
                schema, DISTINCT_ROWS, StringBacking.UTF8_BYTES, GENERIC, BOXED_WRAPPER, JOINED);
    }

    private static RowData[] convert(GenericRowData[] rows, RowType rowType, InputKind... kinds) {
        final RowDataSerializer serializer = new RowDataSerializer(rowType);
        final RowData[] converted = new RowData[rows.length];
        for (int i = 0; i < rows.length; i++) {
            converted[i] =
                    SqlSerializationBenchmarkData.as(
                            kinds[i % kinds.length], rows[i], rowType, serializer);
        }
        return converted;
    }

    // ------------------------------------------------------------------------------------------
    // Accessors for tests
    // ------------------------------------------------------------------------------------------

    RowData[] copyInputs() {
        return copyInputs;
    }

    RowData[] fixedInputs() {
        return fixedInputs;
    }

    RowData[] varLenInputs() {
        return varLenInputs.rows;
    }

    RowData[] nestedInputs() {
        return nestedInputs;
    }

    RowData[] pagedInputs() {
        return pagedInputs;
    }

    RowData[] varLenReadInputs() {
        return varLenReadInputs;
    }

    RowData[] variantInputs() {
        return variantInputs;
    }

    BinaryRowData[] binaryInputs() {
        return binaryInputs;
    }

    DataOutputSerializer output() {
        return output;
    }
}
