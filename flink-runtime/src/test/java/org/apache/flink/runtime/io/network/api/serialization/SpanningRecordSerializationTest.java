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

package org.apache.flink.runtime.io.network.api.serialization;

import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.core.memory.MemorySegment;
import org.apache.flink.core.memory.MemorySegmentFactory;
import org.apache.flink.runtime.io.network.api.writer.RecordWriter;
import org.apache.flink.runtime.io.network.buffer.Buffer;
import org.apache.flink.runtime.io.network.buffer.BufferBuilder;
import org.apache.flink.runtime.io.network.buffer.BufferConsumer;
import org.apache.flink.runtime.io.network.buffer.FreeingBufferRecycler;
import org.apache.flink.runtime.io.network.serialization.types.LargeObjectType;
import org.apache.flink.runtime.io.network.util.DeserializationUtils;
import org.apache.flink.testutils.serialization.types.IntType;
import org.apache.flink.testutils.serialization.types.SerializationTestType;
import org.apache.flink.testutils.serialization.types.SerializationTestTypeFactory;
import org.apache.flink.testutils.serialization.types.Util;
import org.apache.flink.util.CloseableIterator;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.WritableByteChannel;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

import static org.apache.flink.runtime.io.network.api.serialization.RecordDeserializer.DeserializationResult.INTERMEDIATE_RECORD_FROM_BUFFER;
import static org.apache.flink.runtime.io.network.api.serialization.RecordDeserializer.DeserializationResult.LAST_RECORD_FROM_BUFFER;
import static org.apache.flink.runtime.io.network.api.serialization.RecordDeserializer.DeserializationResult.PARTIAL_RECORD;
import static org.apache.flink.runtime.io.network.buffer.BufferBuilderTestUtils.buildBuffer;
import static org.apache.flink.runtime.io.network.buffer.BufferBuilderTestUtils.buildSingleBuffer;
import static org.apache.flink.runtime.io.network.buffer.BufferBuilderTestUtils.createFilledBufferBuilder;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for the {@link SpillingAdaptiveSpanningRecordDeserializer}. */
class SpanningRecordSerializationTest {
    private static final Random RANDOM = new Random(42);

    @TempDir private File tempFolder;

    @Test
    void testIntRecordsSpanningMultipleSegments() throws Exception {
        final int segmentSize = 1;
        final int numValues = 10;

        testSerializationRoundTrip(
                Util.randomRecords(numValues, SerializationTestTypeFactory.INT), segmentSize);
    }

    @Test
    void testIntRecordsWithAlignedBuffers() throws Exception {
        final int segmentSize = 64;
        final int numValues = 64;

        testSerializationRoundTrip(
                Util.randomRecords(numValues, SerializationTestTypeFactory.INT), segmentSize);
    }

    @Test
    void testIntRecordsWithUnalignedBuffers() throws Exception {
        final int segmentSize = 31;
        final int numValues = 248;

        testSerializationRoundTrip(
                Util.randomRecords(numValues, SerializationTestTypeFactory.INT), segmentSize);
    }

    @Test
    void testRandomRecords() throws Exception {
        final int segmentSize = 127;
        final int numValues = 10000;

        testSerializationRoundTrip(Util.randomRecords(numValues), segmentSize);
    }

    @Test
    void testHandleMixedLargeRecords() throws Exception {
        final int numValues = 99;
        final int segmentSize = 32 * 1024;

        List<SerializationTestType> originalRecords = new ArrayList<>((numValues + 1) / 2);
        LargeObjectType genLarge = new LargeObjectType();
        Random rnd = new Random();

        for (int i = 0; i < numValues; i++) {
            if (i % 2 == 0) {
                originalRecords.add(new IntType(42));
            } else {
                originalRecords.add(genLarge.getRandom(rnd));
            }
        }

        testSerializationRoundTrip(originalRecords, segmentSize);
    }

    // -----------------------------------------------------------------------------------------------------------------

    private void testSerializationRoundTrip(
            Iterable<SerializationTestType> records, int segmentSize) throws Exception {
        RecordDeserializer<SerializationTestType> deserializer =
                new SpillingAdaptiveSpanningRecordDeserializer<>(
                        new String[] {tempFolder.getAbsolutePath()});

        testSerializationRoundTrip(records, segmentSize, deserializer);
    }

    /**
     * Iterates over the provided records and tests whether {@link RecordWriter#serializeRecord} and
     * {@link RecordDeserializer} interact as expected.
     *
     * <p>Only a single {@link MemorySegment} will be allocated.
     *
     * @param records records to test
     * @param segmentSize size for the {@link MemorySegment}
     */
    private static void testSerializationRoundTrip(
            Iterable<SerializationTestType> records,
            int segmentSize,
            RecordDeserializer<SerializationTestType> deserializer)
            throws Exception {
        final DataOutputSerializer serializer = new DataOutputSerializer(128);
        final ArrayDeque<SerializationTestType> serializedRecords = new ArrayDeque<>();

        // -------------------------------------------------------------------------------------------------------------

        BufferAndSerializerResult serializationResult =
                setNextBufferForSerializer(serializer.wrapAsByteBuffer(), segmentSize);

        int numRecords = 0;
        for (SerializationTestType record : records) {

            serializedRecords.add(record);

            numRecords++;

            // serialize record
            serializer.clear();
            ByteBuffer serializedRecord = RecordWriter.serializeRecord(serializer, record);
            serializationResult.getBufferBuilder().appendAndCommit(serializedRecord);
            if (serializationResult.getBufferBuilder().isFull()) {
                // buffer is full => start deserializing
                deserializer.setNextBuffer(serializationResult.buildBuffer());

                numRecords -=
                        DeserializationUtils.deserializeRecords(serializedRecords, deserializer);

                // move buffers as long as necessary (for long records)
                while ((serializationResult =
                                setNextBufferForSerializer(serializedRecord, segmentSize))
                        .isFullBuffer()) {
                    deserializer.setNextBuffer(serializationResult.buildBuffer());
                    numRecords -=
                            DeserializationUtils.deserializeRecords(
                                    serializedRecords, deserializer);
                }
            }
            assertThat(serializedRecord.hasRemaining()).isFalse();
        }

        // deserialize left over records
        deserializer.setNextBuffer(serializationResult.buildBuffer());

        while (!serializedRecords.isEmpty()) {
            SerializationTestType expected = serializedRecords.poll();

            SerializationTestType actual =
                    expected.getClass().getDeclaredConstructor().newInstance();
            RecordDeserializer.DeserializationResult result = deserializer.getNextRecord(actual);

            assertThat(result.isFullRecord()).isTrue();
            assertThat(actual).isEqualTo(expected);
            numRecords--;
        }

        // assert that all records have been serialized and deserialized
        assertThat(numRecords).isZero();
    }

    @Test
    void testSmallRecordUnconsumedBuffer() throws Exception {
        RecordDeserializer<SerializationTestType> deserializer =
                new SpillingAdaptiveSpanningRecordDeserializer<>(
                        new String[] {tempFolder.getAbsolutePath()});

        testUnconsumedBuffer(
                deserializer, Util.randomRecord(SerializationTestTypeFactory.INT), 1024);
    }

    /**
     * Test both for spanning records and for handling the length buffer, that's why it's going byte
     * by byte.
     */
    @Test
    void testSpanningRecordUnconsumedBuffer() throws Exception {
        RecordDeserializer<SerializationTestType> deserializer =
                new SpillingAdaptiveSpanningRecordDeserializer<>(
                        new String[] {tempFolder.getAbsolutePath()});

        testUnconsumedBuffer(deserializer, Util.randomRecord(SerializationTestTypeFactory.INT), 1);
    }

    @Test
    void testLargeSpanningRecordUnconsumedBuffer() throws Exception {
        RecordDeserializer<SerializationTestType> deserializer =
                new SpillingAdaptiveSpanningRecordDeserializer<>(
                        new String[] {tempFolder.getAbsolutePath()});

        testUnconsumedBuffer(
                deserializer, Util.randomRecord(SerializationTestTypeFactory.BYTE_ARRAY), 1);
    }

    @Test
    void testLargeSpanningRecordUnconsumedBufferWithLeftOverBytes() throws Exception {
        RecordDeserializer<SerializationTestType> deserializer =
                new SpillingAdaptiveSpanningRecordDeserializer<>(
                        new String[] {tempFolder.getAbsolutePath()});

        testUnconsumedBuffer(
                deserializer,
                Util.randomRecord(SerializationTestTypeFactory.BYTE_ARRAY),
                1,
                new byte[] {42, 43, 44});

        deserializer.clear();

        testUnconsumedBuffer(
                deserializer,
                Util.randomRecord(SerializationTestTypeFactory.BYTE_ARRAY),
                1,
                new byte[] {42, 43, 44});
    }

    /**
     * Splits a record into two buffers at points inside the length prefix, right after it, inside
     * the payload and one byte before its end, for a record kept in memory and one spilled to disk.
     */
    @Test
    void testHasPartialDataWhileRecordSpansBuffers() throws Exception {
        // 200_000 bytes is above the minimum spilling threshold of 100 KiB
        for (int length : new int[] {4, 200_000}) {
            byte[] serialized = serialize(new LargeObjectType(length));
            for (int split : new int[] {1, 3, 4, 5, serialized.length - 1}) {
                RecordDeserializer<LargeObjectType> deserializer =
                        new SpillingAdaptiveSpanningRecordDeserializer<>(
                                new String[] {tempFolder.getAbsolutePath()}, 0, 0);
                assertThat(deserializer.hasPartialData()).isFalse();

                deserializer.setNextBuffer(buildBuffer(serialized, 0, split));
                assertThat(deserializer.getNextRecord(new LargeObjectType()))
                        .isEqualTo(PARTIAL_RECORD);
                assertThat(deserializer.hasPartialData())
                        .as("record of %s bytes split after %s bytes", length, split)
                        .isTrue();

                deserializer.setNextBuffer(buildBuffer(serialized, split, serialized.length));
                assertThat(deserializer.getNextRecord(new LargeObjectType()))
                        .isEqualTo(LAST_RECORD_FROM_BUFFER);
                assertThat(deserializer.hasPartialData()).isFalse();
                deserializer.clear();
            }
        }
    }

    @Test
    void testHasPartialDataWithUnreadRecordsInBuffer() throws Exception {
        byte[] serialized = serialize(new IntType(1));
        byte[] twoRecords = Arrays.copyOf(serialized, 2 * serialized.length);
        System.arraycopy(serialized, 0, twoRecords, serialized.length, serialized.length);
        RecordDeserializer<IntType> deserializer =
                new SpillingAdaptiveSpanningRecordDeserializer<>(
                        new String[] {tempFolder.getAbsolutePath()});

        deserializer.setNextBuffer(buildBuffer(twoRecords, 0, twoRecords.length));
        assertThat(deserializer.getNextRecord(new IntType()))
                .isEqualTo(INTERMEDIATE_RECORD_FROM_BUFFER);
        assertThat(deserializer.hasPartialData()).isTrue();
        assertThat(deserializer.getNextRecord(new IntType())).isEqualTo(LAST_RECORD_FROM_BUFFER);
        assertThat(deserializer.hasPartialData()).isFalse();
    }

    @Test
    void testRejectsBufferBeforeRemainingRecordsAreRead() throws Exception {
        RecordDeserializer<IntType> deserializer = createDeserializer();
        Buffer first = bufferOf(serializeInts(1, 2));
        deserializer.setNextBuffer(first);
        assertReads(deserializer, 1, INTERMEDIATE_RECORD_FROM_BUFFER);

        assertRejectsNextBuffer(deserializer);
        assertReads(deserializer, 2, LAST_RECORD_FROM_BUFFER);
        assertThat(first.isRecycled()).isTrue();
    }

    /** The second buffer completes a spanning record and holds one more record after it. */
    @Test
    void testRejectsBufferBeforeCompletedSpanningRecordIsRead() throws Exception {
        RecordDeserializer<IntType> deserializer = createDeserializer();
        byte[] serialized = serializeInts(1, 2);
        int split = serialized.length / 2 - 2;
        deserializer.setNextBuffer(buildBuffer(serialized, 0, split));
        assertThat(deserializer.getNextRecord(new IntType())).isEqualTo(PARTIAL_RECORD);
        Buffer second = buildBuffer(serialized, split, serialized.length);
        deserializer.setNextBuffer(second);

        assertRejectsNextBuffer(deserializer);
        assertReads(deserializer, 1, INTERMEDIATE_RECORD_FROM_BUFFER);
        assertReads(deserializer, 2, LAST_RECORD_FROM_BUFFER);
        assertThat(second.isRecycled()).isTrue();
    }

    /**
     * The second buffer neither completes the record nor holds other records. Setting the next
     * buffer before reading it would lose nothing, but would leak the second buffer.
     */
    @Test
    void testRejectsBufferBeforeMiddleOfSpanningRecordIsRead() throws Exception {
        RecordDeserializer<IntType> deserializer = createDeserializer();
        byte[] serialized = serializeInts(1);
        deserializer.setNextBuffer(buildBuffer(serialized, 0, 5));
        assertThat(deserializer.getNextRecord(new IntType())).isEqualTo(PARTIAL_RECORD);
        Buffer middle = buildBuffer(serialized, 5, 6);
        deserializer.setNextBuffer(middle);

        assertRejectsNextBuffer(deserializer);
        assertThat(deserializer.getNextRecord(new IntType())).isEqualTo(PARTIAL_RECORD);
        assertThat(middle.isRecycled()).isTrue();
        deserializer.setNextBuffer(buildBuffer(serialized, 6, serialized.length));
        assertReads(deserializer, 1, LAST_RECORD_FROM_BUFFER);
    }

    @Test
    void testClearRecyclesBufferAndAcceptsNextBuffer() throws Exception {
        RecordDeserializer<IntType> deserializer = createDeserializer();
        Buffer first = bufferOf(serializeInts(1, 2));
        deserializer.setNextBuffer(first);
        assertReads(deserializer, 1, INTERMEDIATE_RECORD_FROM_BUFFER);
        deserializer.clear();
        assertThat(first.isRecycled()).isTrue();

        deserializer.setNextBuffer(bufferOf(serializeInts(3)));
        assertReads(deserializer, 3, LAST_RECORD_FROM_BUFFER);
    }

    @Test
    void testAcceptsBufferAfterClearOfBufferRecycledElsewhere() throws Exception {
        RecordDeserializer<IntType> deserializer = createDeserializer();
        Buffer first = bufferOf(serializeInts(1));
        deserializer.setNextBuffer(first);
        first.recycleBuffer();
        assertRejectsNextBuffer(deserializer);
        deserializer.clear();

        deserializer.setNextBuffer(bufferOf(serializeInts(2)));
        assertReads(deserializer, 2, LAST_RECORD_FROM_BUFFER);
    }

    @Test
    void testRejectsBufferThatWasReadFrom() throws Exception {
        RecordDeserializer<IntType> deserializer = createDeserializer();
        byte[] serialized = serializeInts(1, 2);
        Buffer buffer = bufferOf(serialized);
        buffer.setReaderIndex(serialized.length / 2);

        assertThatThrownBy(() -> deserializer.setNextBuffer(buffer))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Reader index of the buffer must be 0.");
        assertThat(buffer.isRecycled()).isFalse();
        buffer.recycleBuffer();
        assertThat(deserializer.hasPartialData()).isFalse();

        deserializer.setNextBuffer(bufferOf(serializeInts(3)));
        assertReads(deserializer, 3, LAST_RECORD_FROM_BUFFER);
    }

    /** A slice starts at an offset in the memory segment, with a reader index of 0. */
    @Test
    void testReadsSliceOfBuffer() throws Exception {
        RecordDeserializer<IntType> deserializer = createDeserializer();
        byte[] serialized = serializeInts(1, 2);
        int half = serialized.length / 2;
        Buffer buffer = bufferOf(serialized);

        deserializer.setNextBuffer(buffer.readOnlySlice(half, half));
        assertReads(deserializer, 2, LAST_RECORD_FROM_BUFFER);
        assertThat(buffer.isRecycled()).isTrue();
    }

    private RecordDeserializer<IntType> createDeserializer() {
        return new SpillingAdaptiveSpanningRecordDeserializer<>(
                new String[] {tempFolder.getAbsolutePath()});
    }

    private static void assertRejectsNextBuffer(RecordDeserializer<IntType> deserializer)
            throws IOException {
        Buffer next = bufferOf(serializeInts(3));
        assertThatThrownBy(() -> deserializer.setNextBuffer(next))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Records of the previous buffer have not been read yet.");
        assertThat(next.isRecycled()).isFalse();
        next.recycleBuffer();
    }

    private static void assertReads(
            RecordDeserializer<IntType> deserializer,
            int expectedValue,
            RecordDeserializer.DeserializationResult expectedResult)
            throws IOException {
        IntType record = new IntType();
        assertThat(deserializer.getNextRecord(record)).isEqualTo(expectedResult);
        assertThat(record).isEqualTo(new IntType(expectedValue));
    }

    private static Buffer bufferOf(byte[] bytes) {
        return buildBuffer(bytes, 0, bytes.length);
    }

    private static byte[] serializeInts(int... values) throws IOException {
        DataOutputSerializer output = new DataOutputSerializer(128);
        for (int value : values) {
            output.write(serialize(new IntType(value)));
        }
        return output.getCopyOfBuffer();
    }

    private static byte[] serialize(SerializationTestType record) throws IOException {
        ByteBuffer serialized = RecordWriter.serializeRecord(new DataOutputSerializer(128), record);
        byte[] bytes = new byte[serialized.remaining()];
        serialized.get(bytes);
        return bytes;
    }

    private static void testUnconsumedBuffer(
            RecordDeserializer<SerializationTestType> deserializer,
            SerializationTestType record,
            int segmentSize,
            byte... leftOverBytes)
            throws Exception {
        try (ByteArrayOutputStream unconsumedBytes = new ByteArrayOutputStream()) {
            DataOutputSerializer serializer = new DataOutputSerializer(128);
            ByteBuffer serializedRecord = RecordWriter.serializeRecord(serializer, record);

            BufferAndSerializerResult serializationResult =
                    setNextBufferForSerializer(serializedRecord, segmentSize);

            serializationResult.getBufferBuilder().appendAndCommit(serializedRecord);
            if (serializationResult.getBufferBuilder().isFull()) {
                // buffer is full => start deserializing
                Buffer buffer = serializationResult.buildBuffer();
                writeBuffer(buffer.readOnlySlice().getNioBufferReadable(), unconsumedBytes);
                deserializer.setNextBuffer(buffer);
                assertUnconsumedBuffer(unconsumedBytes, deserializer.getUnconsumedBuffer());

                deserializer.getNextRecord(
                        record.getClass().getDeclaredConstructor().newInstance());

                // move buffers as long as necessary (for long records)
                while ((serializationResult =
                                setNextBufferForSerializer(serializedRecord, segmentSize))
                        .isFullBuffer()) {
                    buffer = serializationResult.buildBuffer();

                    if (serializationResult.isFullRecord()) {
                        buffer = appendLeftOverBytes(buffer, leftOverBytes);
                    }

                    writeBuffer(buffer.readOnlySlice().getNioBufferReadable(), unconsumedBytes);
                    deserializer.setNextBuffer(buffer);
                    assertUnconsumedBuffer(unconsumedBytes, deserializer.getUnconsumedBuffer());

                    deserializer.getNextRecord(
                            record.getClass().getDeclaredConstructor().newInstance());
                }
            }
        }
    }

    private static Buffer appendLeftOverBytes(Buffer buffer, byte[] leftOverBytes) {
        try (BufferBuilder bufferBuilder =
                new BufferBuilder(
                        MemorySegmentFactory.allocateUnpooledSegment(
                                buffer.readableBytes() + leftOverBytes.length),
                        FreeingBufferRecycler.INSTANCE)) {
            try (BufferConsumer bufferConsumer = bufferBuilder.createBufferConsumer()) {
                bufferBuilder.append(buffer.getNioBufferReadable());
                bufferBuilder.appendAndCommit(ByteBuffer.wrap(leftOverBytes));
                return bufferConsumer.build();
            }
        }
    }

    private static void assertUnconsumedBuffer(
            ByteArrayOutputStream expected, CloseableIterator<Buffer> actual) throws Exception {
        if (!actual.hasNext()) {
            assertThat(expected.size()).isZero();
        }

        ByteBuffer expectedByteBuffer = ByteBuffer.wrap(expected.toByteArray());
        ByteBuffer actualByteBuffer = actual.next().getNioBufferReadable();
        assertThat(actualByteBuffer).isEqualTo(expectedByteBuffer);
        actual.close();
    }

    private static void writeBuffer(ByteBuffer buffer, OutputStream stream) throws IOException {
        WritableByteChannel channel = Channels.newChannel(stream);
        channel.write(buffer);
    }

    private static BufferAndSerializerResult setNextBufferForSerializer(
            ByteBuffer serializedRecord, int segmentSize) throws IOException {
        // create a bufferBuilder with some random starting offset to properly test handling buffer
        // slices in the
        // deserialization code.
        int startingOffset = segmentSize > 2 ? RANDOM.nextInt(segmentSize / 2) : 0;
        BufferBuilder bufferBuilder =
                createFilledBufferBuilder(segmentSize + startingOffset, startingOffset);
        BufferConsumer bufferConsumer = bufferBuilder.createBufferConsumer();
        bufferConsumer.build().recycleBuffer();

        // Closing the BufferBuilder here just allow to be sure that Buffer will be recovered when
        // BufferConsumer will be closed.
        bufferBuilder.close();

        bufferBuilder.appendAndCommit(serializedRecord);
        return new BufferAndSerializerResult(
                bufferBuilder,
                bufferConsumer,
                bufferBuilder.isFull(),
                !serializedRecord.hasRemaining());
    }

    private static class BufferAndSerializerResult {
        private final BufferBuilder bufferBuilder;
        private final BufferConsumer bufferConsumer;
        private final boolean isFullBuffer;
        private final boolean isFullRecord;

        public BufferAndSerializerResult(
                BufferBuilder bufferBuilder,
                BufferConsumer bufferConsumer,
                boolean isFullBuffer,
                boolean isFullRecord) {
            this.bufferBuilder = bufferBuilder;
            this.bufferConsumer = bufferConsumer;
            this.isFullBuffer = isFullBuffer;
            this.isFullRecord = isFullRecord;
        }

        public BufferBuilder getBufferBuilder() {
            return bufferBuilder;
        }

        public Buffer buildBuffer() {
            return buildSingleBuffer(bufferConsumer);
        }

        public boolean isFullBuffer() {
            return isFullBuffer;
        }

        public boolean isFullRecord() {
            return isFullRecord;
        }
    }
}
