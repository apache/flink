/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.runtime.io.network.api.serialization;

import org.apache.flink.core.io.IOReadableWritable;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.core.memory.MemorySegment;
import org.apache.flink.core.memory.MemorySegmentFactory;
import org.apache.flink.runtime.io.network.api.writer.RecordWriter;
import org.apache.flink.runtime.io.network.buffer.Buffer;
import org.apache.flink.runtime.io.network.buffer.FreeingBufferRecycler;
import org.apache.flink.runtime.io.network.buffer.NetworkBuffer;

import org.assertj.core.api.AbstractThrowableAssert;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests that {@link SpillingAdaptiveSpanningRecordDeserializer} rejects a record whose deserializer
 * does not consume exactly the number of bytes in its length prefix.
 */
class RecordDeserializerBrokenSerializationTest {

    private static final int SPILLING_THRESHOLD = 100 * 1024;

    /** Size of the memory segment behind each buffer; larger than the buffer, like in a pool. */
    private static final int SEGMENT_SIZE = 32 * 1024;

    private static final int SMALL = 16;
    private static final int LARGE = 3 * SPILLING_THRESHOLD;

    @TempDir private Path tempDir;

    /** Where the misread record sits relative to the buffers that carry it. */
    enum Layout {
        /** Followed by another record in the same buffer. */
        NON_SPANNING_MID_BUFFER(SMALL, true, Integer.MAX_VALUE),
        /** Last record of its buffer. */
        NON_SPANNING_END_OF_BUFFER(SMALL, false, Integer.MAX_VALUE),
        /** Split over two buffers, followed by another record. */
        SPANNING_MID_BUFFER(SMALL, true, 4 + SMALL / 2),
        /** Split over two buffers, last record of the second. */
        SPANNING_END_OF_BUFFER(SMALL, false, 4 + SMALL / 2),
        /** Above the spilling threshold, followed by another record. */
        SPILLED_MID_BUFFER(LARGE, true, SEGMENT_SIZE),
        /** Above the spilling threshold, last record of its last buffer. */
        SPILLED_END_OF_BUFFER(LARGE, false, SEGMENT_SIZE);

        final int payloadLength;
        final boolean followedByRecord;
        final int bufferSize;

        Layout(int payloadLength, boolean followedByRecord, int bufferSize) {
            this.payloadLength = payloadLength;
            this.followedByRecord = followedByRecord;
            this.bufferSize = bufferSize;
        }
    }

    static Stream<Arguments> misreads() {
        List<Arguments> args = new ArrayList<>();
        for (Layout layout : Layout.values()) {
            args.add(Arguments.of(layout, -1));
            args.add(Arguments.of(layout, 1));
        }
        return args.stream();
    }

    static Stream<Layout> layouts() {
        return Stream.of(Layout.values());
    }

    @ParameterizedTest(name = "{0}, delta {1}")
    @MethodSource("misreads")
    void testRejectsRecordReadWithWrongLength(Layout layout, int delta) throws Exception {
        SpillingAdaptiveSpanningRecordDeserializer<IOReadableWritable> deserializer = create();
        List<Buffer> buffers = frame(layout);
        MisreadingValue misreading = new MisreadingValue(layout.payloadLength, delta);

        Reader reader = new Reader(deserializer, buffers);

        AbstractThrowableAssert<?, ? extends Throwable> thrown =
                assertThatThrownBy(() -> reader.readOneRecord(misreading))
                        .isInstanceOf(IOException.class)
                        .hasMessageContaining("broken serialization");
        if (delta < 0) {
            thrown.hasMessageContaining(
                    "consumed "
                            + (layout.payloadLength - 1)
                            + " bytes of a record of "
                            + layout.payloadLength
                            + " bytes");
        }
        deserializer.clear();
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("layouts")
    void testCorrectSerializerReadsAllRecords(Layout layout) throws Exception {
        SpillingAdaptiveSpanningRecordDeserializer<IOReadableWritable> deserializer = create();
        List<Buffer> buffers = frame(layout);

        Reader reader = new Reader(deserializer, buffers);

        reader.readOneRecord(new MisreadingValue(layout.payloadLength, 0));
        if (layout.followedByRecord) {
            MisreadingValue next = new MisreadingValue(SMALL, 0);
            reader.readOneRecord(next);
            assertThat(next.lastRead).isEqualTo(payload(SMALL, (byte) 2));
        }
        assertThat(buffers).isEmpty();
        assertThat(deserializer.getUnconsumedBuffer().hasNext()).isFalse();
        deserializer.clear();
    }

    private SpillingAdaptiveSpanningRecordDeserializer<IOReadableWritable> create() {
        return new SpillingAdaptiveSpanningRecordDeserializer<>(
                new String[] {tempDir.toString()}, SPILLING_THRESHOLD, SPILLING_THRESHOLD);
    }

    /** Feeds buffers to the deserializer the way the network input does. */
    private static final class Reader {
        private final SpillingAdaptiveSpanningRecordDeserializer<IOReadableWritable> deserializer;
        private final List<Buffer> buffers;
        private boolean bufferLoaded;

        Reader(
                SpillingAdaptiveSpanningRecordDeserializer<IOReadableWritable> deserializer,
                List<Buffer> buffers) {
            this.deserializer = deserializer;
            this.buffers = buffers;
        }

        void readOneRecord(IOReadableWritable target) throws IOException {
            while (true) {
                if (!bufferLoaded) {
                    assertThat(buffers).as("record never completed").isNotEmpty();
                    deserializer.setNextBuffer(buffers.remove(0));
                    bufferLoaded = true;
                }
                RecordDeserializer.DeserializationResult result =
                        deserializer.getNextRecord(target);
                if (result.isBufferConsumed()) {
                    bufferLoaded = false;
                }
                if (result.isFullRecord()) {
                    return;
                }
            }
        }
    }

    /**
     * Length-prefixed frames as {@code RecordWriter#serializeRecord} writes them, split into
     * buffers of {@code layout.bufferSize} bytes.
     */
    private static List<Buffer> frame(Layout layout) throws IOException {
        DataOutputSerializer out = new DataOutputSerializer(layout.payloadLength + 64);
        appendFrame(out, new MisreadingValue(layout.payloadLength, 0, (byte) 1));
        if (layout.followedByRecord) {
            appendFrame(out, new MisreadingValue(SMALL, 0, (byte) 2));
        }
        byte[] stream = out.getCopyOfBuffer();

        List<Buffer> buffers = new ArrayList<>();
        for (int offset = 0; offset < stream.length; offset += layout.bufferSize) {
            int size = Math.min(layout.bufferSize, stream.length - offset);
            MemorySegment segment =
                    MemorySegmentFactory.allocateUnpooledSegment(Math.max(size, SEGMENT_SIZE));
            segment.put(0, stream, offset, size);
            buffers.add(new NetworkBuffer(segment, FreeingBufferRecycler.INSTANCE));
            buffers.get(buffers.size() - 1).setSize(size);
        }
        return buffers;
    }

    private static void appendFrame(DataOutputSerializer out, IOReadableWritable record)
            throws IOException {
        ByteBuffer frame = RecordWriter.serializeRecord(new DataOutputSerializer(64), record);
        out.write(frame.array(), frame.position(), frame.remaining());
    }

    private static byte[] payload(int length, byte value) {
        byte[] bytes = new byte[length];
        Arrays.fill(bytes, value);
        return bytes;
    }

    /** Writes {@code length} bytes of {@code fill} and reads {@code length + delta} bytes back. */
    private static final class MisreadingValue implements IOReadableWritable {
        private final int length;
        private final int delta;
        private final byte fill;
        private byte[] lastRead;

        MisreadingValue(int length, int delta) {
            this(length, delta, (byte) 0);
        }

        MisreadingValue(int length, int delta, byte fill) {
            this.length = length;
            this.delta = delta;
            this.fill = fill;
        }

        @Override
        public void write(DataOutputView out) throws IOException {
            out.write(payload(length, fill));
        }

        @Override
        public void read(DataInputView in) throws IOException {
            lastRead = new byte[length + delta];
            in.readFully(lastRead);
        }
    }
}
