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

package org.apache.flink.streaming.api.operators.sort;

import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.typeutils.TypeSerializerSnapshot;
import org.apache.flink.api.common.typeutils.base.IntSerializer;
import org.apache.flink.api.common.typeutils.base.StringSerializer;
import org.apache.flink.api.common.typeutils.base.TypeSerializerSingleton;
import org.apache.flink.api.common.typeutils.base.array.BytePrimitiveArraySerializer;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.configuration.AlgorithmOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.runtime.operators.testutils.DummyInvokable;
import org.apache.flink.runtime.operators.testutils.MockEnvironment;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.io.DataInputStatus;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.util.Arrays;
import java.util.Objects;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for {@link SortingDataInput}.
 *
 * <p>These are rather simple unit tests. See also {@link LargeSortingDataInputITCase} for more
 * thorough tests.
 */
class SortingDataInputTest {
    @Test
    void simpleFixedLengthKeySorting() throws Exception {
        CollectingDataOutput<Integer> collectingDataOutput = new CollectingDataOutput<>();
        CollectionDataInput<Integer> input =
                new CollectionDataInput<>(
                        Arrays.asList(
                                new StreamRecord<>(1, 3),
                                new StreamRecord<>(1, 1),
                                new StreamRecord<>(2, 1),
                                new StreamRecord<>(2, 3),
                                new StreamRecord<>(1, 2),
                                new StreamRecord<>(2, 2)));
        MockEnvironment environment = MockEnvironment.builder().build();
        SortingDataInput<Integer, Integer> sortingDataInput =
                new SortingDataInput<>(
                        input,
                        new IntSerializer(),
                        new IntSerializer(),
                        (KeySelector<Integer, Integer>) value -> value,
                        environment.getMemoryManager(),
                        environment.getIOManager(),
                        true,
                        1.0,
                        new Configuration(),
                        new DummyInvokable(),
                        new ExecutionConfig());

        DataInputStatus inputStatus;
        do {
            inputStatus = sortingDataInput.emitNext(collectingDataOutput);
        } while (inputStatus != DataInputStatus.END_OF_INPUT);

        assertThat(collectingDataOutput.events)
                .containsExactly(
                        new StreamRecord<>(1, 1),
                        new StreamRecord<>(1, 2),
                        new StreamRecord<>(1, 3),
                        new StreamRecord<>(2, 1),
                        new StreamRecord<>(2, 2),
                        new StreamRecord<>(2, 3));
    }

    @Test
    void watermarkPropagation() throws Exception {
        CollectingDataOutput<Integer> collectingDataOutput = new CollectingDataOutput<>();
        CollectionDataInput<Integer> input =
                new CollectionDataInput<>(
                        Arrays.asList(
                                new StreamRecord<>(1, 3),
                                new Watermark(1),
                                new StreamRecord<>(1, 1),
                                new Watermark(2),
                                new StreamRecord<>(2, 1),
                                new Watermark(3),
                                new StreamRecord<>(2, 3),
                                new Watermark(4),
                                new StreamRecord<>(1, 2),
                                new Watermark(5),
                                new StreamRecord<>(2, 2),
                                new Watermark(6)));
        MockEnvironment environment = MockEnvironment.builder().build();
        SortingDataInput<Integer, Integer> sortingDataInput =
                new SortingDataInput<>(
                        input,
                        new IntSerializer(),
                        new IntSerializer(),
                        (KeySelector<Integer, Integer>) value -> value,
                        environment.getMemoryManager(),
                        environment.getIOManager(),
                        true,
                        1.0,
                        new Configuration(),
                        new DummyInvokable(),
                        new ExecutionConfig());

        DataInputStatus inputStatus;
        do {
            inputStatus = sortingDataInput.emitNext(collectingDataOutput);
        } while (inputStatus != DataInputStatus.END_OF_INPUT);

        assertThat(collectingDataOutput.events)
                .containsExactly(
                        new StreamRecord<>(1, 1),
                        new StreamRecord<>(1, 2),
                        new StreamRecord<>(1, 3),
                        new StreamRecord<>(2, 1),
                        new StreamRecord<>(2, 2),
                        new StreamRecord<>(2, 3),
                        new Watermark(6));
    }

    @Test
    void simpleVariableLengthKeySorting() throws Exception {
        CollectingDataOutput<Integer> collectingDataOutput = new CollectingDataOutput<>();
        CollectionDataInput<Integer> input =
                new CollectionDataInput<>(
                        Arrays.asList(
                                new StreamRecord<>(1, 3),
                                new StreamRecord<>(1, 1),
                                new StreamRecord<>(2, 1),
                                new StreamRecord<>(2, 3),
                                new StreamRecord<>(1, 2),
                                new StreamRecord<>(2, 2)));
        MockEnvironment environment = MockEnvironment.builder().build();
        SortingDataInput<Integer, String> sortingDataInput =
                new SortingDataInput<>(
                        input,
                        new IntSerializer(),
                        new StringSerializer(),
                        (KeySelector<Integer, String>) value -> "" + value,
                        environment.getMemoryManager(),
                        environment.getIOManager(),
                        true,
                        1.0,
                        new Configuration(),
                        new DummyInvokable(),
                        new ExecutionConfig());

        DataInputStatus inputStatus;
        do {
            inputStatus = sortingDataInput.emitNext(collectingDataOutput);
        } while (inputStatus != DataInputStatus.END_OF_INPUT);

        assertThat(collectingDataOutput.events)
                .containsExactly(
                        new StreamRecord<>(1, 1),
                        new StreamRecord<>(1, 2),
                        new StreamRecord<>(1, 3),
                        new StreamRecord<>(2, 1),
                        new StreamRecord<>(2, 2),
                        new StreamRecord<>(2, 3));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void timestampOrderingAcrossByteBoundaries(boolean fixedLength) throws Exception {
        CollectingDataOutput<Integer> collectingDataOutput = new CollectingDataOutput<>();
        CollectionDataInput<Integer> input =
                new CollectionDataInput<>(
                        Arrays.asList(
                                new StreamRecord<>(1, Long.MAX_VALUE),
                                new StreamRecord<>(1, 256),
                                new StreamRecord<>(1, 255),
                                new StreamRecord<>(1, 0),
                                new StreamRecord<>(1, -1),
                                new StreamRecord<>(1, Long.MIN_VALUE)));
        try (MockEnvironment environment = MockEnvironment.builder().build();
                SortingDataInput<Integer, ?> sortingDataInput =
                        fixedLength
                                ? new SortingDataInput<>(
                                        input,
                                        new IntSerializer(),
                                        new IntSerializer(),
                                        value -> value,
                                        environment.getMemoryManager(),
                                        environment.getIOManager(),
                                        true,
                                        1.0,
                                        new Configuration(),
                                        new DummyInvokable(),
                                        new ExecutionConfig())
                                : new SortingDataInput<>(
                                        input,
                                        new IntSerializer(),
                                        new StringSerializer(),
                                        value -> "" + value,
                                        environment.getMemoryManager(),
                                        environment.getIOManager(),
                                        true,
                                        1.0,
                                        new Configuration(),
                                        new DummyInvokable(),
                                        new ExecutionConfig())) {
            DataInputStatus inputStatus;
            do {
                inputStatus = sortingDataInput.emitNext(collectingDataOutput);
            } while (inputStatus != DataInputStatus.END_OF_INPUT);
        }

        assertThat(collectingDataOutput.events)
                .containsExactly(
                        new StreamRecord<>(1, Long.MIN_VALUE),
                        new StreamRecord<>(1, -1),
                        new StreamRecord<>(1, 0),
                        new StreamRecord<>(1, 255),
                        new StreamRecord<>(1, 256),
                        new StreamRecord<>(1, Long.MAX_VALUE));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void largeRecordSortingWithoutGenericTypes(boolean fixedLength) throws Exception {
        StreamRecord<OpaqueRecord> r1 =
                new StreamRecord<>(new OpaqueRecord(1, largePayload(1)), 255);
        StreamRecord<OpaqueRecord> r2 =
                new StreamRecord<>(new OpaqueRecord(1, largePayload(2)), 256);
        StreamRecord<OpaqueRecord> r3 = new StreamRecord<>(new OpaqueRecord(2, largePayload(3)), 1);
        CollectingDataOutput<OpaqueRecord> collectingDataOutput = new CollectingDataOutput<>();
        CollectionDataInput<OpaqueRecord> input =
                new CollectionDataInput<>(Arrays.asList(r3, r2, r1));

        Configuration tmConfig =
                new Configuration().set(AlgorithmOptions.USE_LARGE_RECORDS_HANDLER, true);
        ExecutionConfig executionConfig =
                new ExecutionConfig(new Configuration().set(PipelineOptions.GENERIC_TYPES, false));

        try (MockEnvironment environment =
                        MockEnvironment.builder().setManagedMemorySize(2 * 1024 * 1024).build();
                SortingDataInput<OpaqueRecord, ?> sortingDataInput =
                        createLargeRecordSortingInput(
                                input, fixedLength, environment, tmConfig, executionConfig)) {
            DataInputStatus inputStatus;
            do {
                inputStatus = sortingDataInput.emitNext(collectingDataOutput);
            } while (inputStatus != DataInputStatus.END_OF_INPUT);
        }

        assertThat(collectingDataOutput.events).containsExactly(r1, r2, r3);
    }

    private static byte[] largePayload(int id) {
        byte[] payload = new byte[2 * 1024 * 1024];
        for (int i = 0; i < payload.length; i++) {
            payload[i] = (byte) (id * 31 + i);
        }
        return payload;
    }

    private static SortingDataInput<OpaqueRecord, ?> createLargeRecordSortingInput(
            CollectionDataInput<OpaqueRecord> input,
            boolean fixedLength,
            MockEnvironment environment,
            Configuration tmConfig,
            ExecutionConfig executionConfig) {
        if (fixedLength) {
            return new SortingDataInput<>(
                    input,
                    new OpaqueRecordSerializer(),
                    new IntSerializer(),
                    value -> value.key,
                    environment.getMemoryManager(),
                    environment.getIOManager(),
                    false,
                    1.0,
                    tmConfig,
                    new DummyInvokable(),
                    executionConfig);
        }
        return new SortingDataInput<>(
                input,
                new OpaqueRecordSerializer(),
                new StringSerializer(),
                value -> "" + value.key,
                environment.getMemoryManager(),
                environment.getIOManager(),
                false,
                1.0,
                tmConfig,
                new DummyInvokable(),
                executionConfig);
    }

    private static final class OpaqueRecord {
        private final int key;
        private final byte[] payload;

        private OpaqueRecord(int key, byte[] payload) {
            this.key = key;
            this.payload = payload;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof OpaqueRecord)) {
                return false;
            }
            OpaqueRecord that = (OpaqueRecord) o;
            return key == that.key && Arrays.equals(payload, that.payload);
        }

        @Override
        public int hashCode() {
            return 31 * Objects.hash(key) + Arrays.hashCode(payload);
        }
    }

    private static final class OpaqueRecordSerializer
            extends TypeSerializerSingleton<OpaqueRecord> {
        @Override
        public boolean isImmutableType() {
            return false;
        }

        @Override
        public OpaqueRecord createInstance() {
            return new OpaqueRecord(0, new byte[0]);
        }

        @Override
        public OpaqueRecord copy(OpaqueRecord from) {
            return new OpaqueRecord(from.key, from.payload.clone());
        }

        @Override
        public OpaqueRecord copy(OpaqueRecord from, OpaqueRecord reuse) {
            return copy(from);
        }

        @Override
        public int getLength() {
            return -1;
        }

        @Override
        public void serialize(OpaqueRecord record, DataOutputView target) throws IOException {
            target.writeInt(record.key);
            BytePrimitiveArraySerializer.INSTANCE.serialize(record.payload, target);
        }

        @Override
        public OpaqueRecord deserialize(DataInputView source) throws IOException {
            int key = source.readInt();
            byte[] payload = BytePrimitiveArraySerializer.INSTANCE.deserialize(source);
            return new OpaqueRecord(key, payload);
        }

        @Override
        public OpaqueRecord deserialize(OpaqueRecord reuse, DataInputView source)
                throws IOException {
            return deserialize(source);
        }

        @Override
        public void copy(DataInputView source, DataOutputView target) throws IOException {
            target.writeInt(source.readInt());
            BytePrimitiveArraySerializer.INSTANCE.copy(source, target);
        }

        @Override
        public TypeSerializerSnapshot<OpaqueRecord> snapshotConfiguration() {
            throw new UnsupportedOperationException();
        }
    }
}
