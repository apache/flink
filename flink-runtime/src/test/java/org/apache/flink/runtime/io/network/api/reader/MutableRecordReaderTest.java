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

package org.apache.flink.runtime.io.network.api.reader;

import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.runtime.checkpoint.channel.InputChannelInfo;
import org.apache.flink.runtime.io.network.api.EndOfPartitionEvent;
import org.apache.flink.runtime.io.network.api.writer.RecordWriter;
import org.apache.flink.runtime.io.network.partition.consumer.BufferOrEvent;
import org.apache.flink.streaming.runtime.io.MockInputGate;
import org.apache.flink.types.IntValue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.Arrays;

import static org.apache.flink.runtime.io.network.buffer.BufferBuilderTestUtils.buildBuffer;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link MutableRecordReader}. */
class MutableRecordReaderTest {

    private static final InputChannelInfo CHANNEL = new InputChannelInfo(0, 0);

    @TempDir Path tempDir;

    @Test
    void testRecordSpanningBuffersBeforeEvent() throws Exception {
        byte[] bytes = serialize(1, 2);
        // the second record is 8 bytes long: split it after its first 6 bytes
        int split = bytes.length - 2;
        MutableRecordReader<IntValue> reader =
                createReader(
                        new BufferOrEvent(buildBuffer(bytes, 0, split), CHANNEL),
                        new BufferOrEvent(buildBuffer(bytes, split, bytes.length), CHANNEL),
                        new BufferOrEvent(EndOfPartitionEvent.INSTANCE, CHANNEL));

        IntValue target = new IntValue();
        assertThat(reader.next(target)).isTrue();
        assertThat(target.getValue()).isEqualTo(1);
        assertThat(reader.next(target)).isTrue();
        assertThat(target.getValue()).isEqualTo(2);
        assertThat(reader.next(target)).isFalse();
    }

    @Test
    void testEventWhileRecordIsPending() throws Exception {
        byte[] bytes = serialize(1, 2);
        MutableRecordReader<IntValue> reader =
                createReader(
                        new BufferOrEvent(buildBuffer(bytes, 0, bytes.length - 2), CHANNEL),
                        new BufferOrEvent(EndOfPartitionEvent.INSTANCE, CHANNEL));

        IntValue target = new IntValue();
        assertThat(reader.next(target)).isTrue();
        assertThatThrownBy(() -> reader.next(target))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("while still having data from a record");
    }

    private MutableRecordReader<IntValue> createReader(BufferOrEvent... bufferOrEvents) {
        return new MutableRecordReader<>(
                new MockInputGate(1, Arrays.asList(bufferOrEvents)),
                new String[] {tempDir.toString()});
    }

    private static byte[] serialize(int... values) throws IOException {
        DataOutputSerializer output = new DataOutputSerializer(64);
        DataOutputSerializer recordOutput = new DataOutputSerializer(16);
        for (int value : values) {
            ByteBuffer record = RecordWriter.serializeRecord(recordOutput, new IntValue(value));
            output.write(record.array(), record.position(), record.remaining());
        }
        return output.getCopyOfBuffer();
    }
}
