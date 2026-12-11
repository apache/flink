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

package org.apache.flink.runtime.operators.sort;

import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.serialization.SerializerConfigImpl;
import org.apache.flink.api.common.typeinfo.PrimitiveArrayTypeInfo;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.common.typeutils.TypeComparator;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.api.java.typeutils.TupleTypeInfo;
import org.apache.flink.core.memory.MemorySegment;
import org.apache.flink.runtime.io.disk.iomanager.IOManager;
import org.apache.flink.runtime.io.disk.iomanager.IOManagerAsync;
import org.apache.flink.runtime.jobgraph.tasks.AbstractInvokable;
import org.apache.flink.runtime.memory.MemoryManager;
import org.apache.flink.runtime.memory.MemoryManagerBuilder;
import org.apache.flink.runtime.operators.testutils.DummyInvokable;
import org.apache.flink.util.MutableObjectIterator;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.fail;

class LargeRecordHandlerTest {

    @Test
    void testEmptyRecordHandler() {
        final int PAGE_SIZE = 4 * 1024;
        final int NUM_PAGES = 50;

        try (final IOManager ioMan = new IOManagerAsync()) {
            final MemoryManager memMan =
                    MemoryManagerBuilder.newBuilder()
                            .setMemorySize(NUM_PAGES * PAGE_SIZE)
                            .setPageSize(PAGE_SIZE)
                            .build();
            final AbstractInvokable owner = new DummyInvokable();
            final List<MemorySegment> memory = memMan.allocatePages(owner, NUM_PAGES);

            final TupleTypeInfo<Tuple2<Long, String>> typeInfo =
                    (TupleTypeInfo<Tuple2<Long, String>>)
                            TypeInformation.of(new TypeHint<Tuple2<Long, String>>() {});

            final TypeSerializer<Tuple2<Long, String>> serializer =
                    typeInfo.createSerializer(new SerializerConfigImpl());
            final TypeComparator<Tuple2<Long, String>> comparator =
                    typeInfo.createComparator(
                            new int[] {0}, new boolean[] {true}, 0, new ExecutionConfig());

            LargeRecordHandler<Tuple2<Long, String>> handler =
                    new LargeRecordHandler<Tuple2<Long, String>>(
                            serializer,
                            comparator,
                            ioMan,
                            memMan,
                            memory,
                            owner,
                            128,
                            owner.getExecutionConfig());

            assertThat(handler.hasData()).isFalse();

            handler.close();

            assertThat(handler.hasData()).isFalse();

            handler.close();

            assertThatThrownBy(() -> handler.addRecord(new Tuple2<>(92L, "peter pepper")))
                    .withFailMessage("should throw an exception")
                    .isInstanceOf(IllegalStateException.class);

            assertThat(memMan.verifyEmpty()).isTrue();
        } catch (Exception e) {
            e.printStackTrace();
            fail(e.getMessage());
        }
    }

    @Test
    void testRecordHandlerSingleKey() {
        final int PAGE_SIZE = 4 * 1024;
        final int NUM_PAGES = 24;
        final int NUM_RECORDS = 25000;

        try (final IOManager ioMan = new IOManagerAsync()) {
            final MemoryManager memMan =
                    MemoryManagerBuilder.newBuilder()
                            .setMemorySize(NUM_PAGES * PAGE_SIZE)
                            .setPageSize(PAGE_SIZE)
                            .build();
            final AbstractInvokable owner = new DummyInvokable();

            final List<MemorySegment> initialMemory = memMan.allocatePages(owner, 6);
            final List<MemorySegment> sortMemory = memMan.allocatePages(owner, NUM_PAGES - 6);

            final TupleTypeInfo<Tuple2<Long, String>> typeInfo =
                    (TupleTypeInfo<Tuple2<Long, String>>)
                            TypeInformation.of(new TypeHint<Tuple2<Long, String>>() {});

            final TypeSerializer<Tuple2<Long, String>> serializer =
                    typeInfo.createSerializer(new SerializerConfigImpl());
            final TypeComparator<Tuple2<Long, String>> comparator =
                    typeInfo.createComparator(
                            new int[] {0}, new boolean[] {true}, 0, new ExecutionConfig());

            LargeRecordHandler<Tuple2<Long, String>> handler =
                    new LargeRecordHandler<Tuple2<Long, String>>(
                            serializer,
                            comparator,
                            ioMan,
                            memMan,
                            initialMemory,
                            owner,
                            128,
                            owner.getExecutionConfig());

            assertThat(handler.hasData()).isFalse();

            // add the test data
            Random rnd = new Random();

            for (int i = 0; i < NUM_RECORDS; i++) {
                long val = rnd.nextLong();
                handler.addRecord(new Tuple2<Long, String>(val, String.valueOf(val)));
                assertThat(handler.hasData()).isTrue();
            }

            MutableObjectIterator<Tuple2<Long, String>> sorted =
                    handler.finishWriteAndSortKeys(sortMemory);

            assertThatThrownBy(() -> handler.addRecord(new Tuple2<>(92L, "peter pepper")))
                    .withFailMessage("should throw an exception")
                    .isInstanceOf(IllegalStateException.class);

            Tuple2<Long, String> previous = null;
            Tuple2<Long, String> next;

            while ((next = sorted.next(null)) != null) {
                // key and value must be equal
                assertThat(next.f0).isEqualTo(Long.parseLong(next.f1));

                // order must be correct
                if (previous != null) {
                    assertThat(previous.f0).isLessThanOrEqualTo(next.f0);
                }
                previous = next;
            }

            handler.close();

            assertThat(handler.hasData()).isFalse();

            handler.close();

            try {
                handler.addRecord(new Tuple2<Long, String>(92L, "peter pepper"));
                fail("should throw an exception");
            } catch (IllegalStateException e) {
                // expected
            }

            assertThat(memMan.verifyEmpty()).isTrue();
        } catch (Exception e) {
            e.printStackTrace();
            fail(e.getMessage());
        }
    }

    @Test
    void testRecordHandlerCompositeKey() {
        final int PAGE_SIZE = 4 * 1024;
        final int NUM_PAGES = 24;
        final int NUM_RECORDS = 25000;

        try (final IOManager ioMan = new IOManagerAsync()) {
            final MemoryManager memMan =
                    MemoryManagerBuilder.newBuilder()
                            .setMemorySize(NUM_PAGES * PAGE_SIZE)
                            .setPageSize(PAGE_SIZE)
                            .build();
            final AbstractInvokable owner = new DummyInvokable();

            final List<MemorySegment> initialMemory = memMan.allocatePages(owner, 6);
            final List<MemorySegment> sortMemory = memMan.allocatePages(owner, NUM_PAGES - 6);

            final TupleTypeInfo<Tuple3<Long, String, Byte>> typeInfo =
                    (TupleTypeInfo<Tuple3<Long, String, Byte>>)
                            TypeInformation.of(new TypeHint<Tuple3<Long, String, Byte>>() {});

            final TypeSerializer<Tuple3<Long, String, Byte>> serializer =
                    typeInfo.createSerializer(new SerializerConfigImpl());
            final TypeComparator<Tuple3<Long, String, Byte>> comparator =
                    typeInfo.createComparator(
                            new int[] {2, 0}, new boolean[] {true, true}, 0, new ExecutionConfig());

            LargeRecordHandler<Tuple3<Long, String, Byte>> handler =
                    new LargeRecordHandler<Tuple3<Long, String, Byte>>(
                            serializer,
                            comparator,
                            ioMan,
                            memMan,
                            initialMemory,
                            owner,
                            128,
                            owner.getExecutionConfig());

            assertThat(handler.hasData()).isFalse();

            // add the test data
            Random rnd = new Random();

            for (int i = 0; i < NUM_RECORDS; i++) {
                long val = rnd.nextLong();
                handler.addRecord(
                        new Tuple3<Long, String, Byte>(val, String.valueOf(val), (byte) val));
                assertThat(handler.hasData()).isTrue();
            }

            MutableObjectIterator<Tuple3<Long, String, Byte>> sorted =
                    handler.finishWriteAndSortKeys(sortMemory);

            assertThatThrownBy(() -> handler.addRecord(new Tuple3<>(92L, "peter pepper", (byte) 1)))
                    .withFailMessage("should throw an exception")
                    .isInstanceOf(IllegalStateException.class);

            Tuple3<Long, String, Byte> previous = null;
            Tuple3<Long, String, Byte> next;

            while ((next = sorted.next(null)) != null) {
                // key and value must be equal
                assertThat(next.f0).isEqualTo(Long.parseLong(next.f1));
                assertThat(next.f0.byteValue()).isEqualTo(next.f2);

                // order must be correct
                if (previous != null) {
                    assertThat(previous.f2).isLessThanOrEqualTo(next.f2);
                    assertThat(
                                    previous.f2.byteValue() != next.f2.byteValue()
                                            || previous.f0 <= next.f0)
                            .isTrue();
                }
                previous = next;
            }

            handler.close();

            assertThat(handler.hasData()).isFalse();

            handler.close();

            try {
                handler.addRecord(new Tuple3<Long, String, Byte>(92L, "peter pepper", (byte) 1));
                fail("should throw an exception");
            } catch (IllegalStateException e) {
                // expected
            }

            assertThat(memMan.verifyEmpty()).isTrue();
        } catch (Exception e) {
            e.printStackTrace();
            fail(e.getMessage());
        }
    }

    @Test
    void testConcurrentAddRecordFromReadingAndSpillingThreads() throws Exception {
        final int pageSize = 32 * 1024;
        // Two ~17 MiB sort buffers (> 10 MiB LARGE_RECORD_THRESHOLD) so 11 MiB records spill via
        // SpillingThread while 20 MiB records bypass the buffer via SorterInputGateway.
        final long memorySize = 36L * 1024 * 1024;
        final int spillingThreadRecordSize = 11 * 1024 * 1024;
        final int gatewayRecordSize = 20 * 1024 * 1024;
        final int numPairs = 8;
        final int totalRecords = numPairs * 2;

        final TupleTypeInfo<Tuple2<Integer, byte[]>> typeInfo =
                new TupleTypeInfo<>(
                        Types.INT, PrimitiveArrayTypeInfo.BYTE_PRIMITIVE_ARRAY_TYPE_INFO);
        final TypeSerializer<Tuple2<Integer, byte[]>> serializer =
                typeInfo.createSerializer(new SerializerConfigImpl());
        final TypeComparator<Tuple2<Integer, byte[]>> comparator =
                typeInfo.createComparator(
                        new int[] {0}, new boolean[] {true}, 0, new ExecutionConfig());

        try (final IOManager ioMan = new IOManagerAsync()) {
            final MemoryManager memMan =
                    MemoryManagerBuilder.newBuilder()
                            .setMemorySize(memorySize)
                            .setPageSize(pageSize)
                            .build();
            final AbstractInvokable owner = new DummyInvokable();

            try (PushSorter<Tuple2<Integer, byte[]>> sorter =
                    ExternalSorter.newBuilder(
                                    memMan,
                                    owner,
                                    serializer,
                                    comparator,
                                    owner.getExecutionConfig())
                            .sortBuffers(2)
                            .enableSpilling(ioMan, 0.01)
                            .largeRecords(true)
                            .build()) {
                for (int i = 0; i < numPairs; i++) {
                    int evenId = i * 2;
                    int oddId = evenId + 1;
                    sorter.writeRecord(
                            Tuple2.of(
                                    totalRecords - evenId,
                                    createPayload(spillingThreadRecordSize, evenId)));
                    sorter.writeRecord(
                            Tuple2.of(
                                    totalRecords - oddId, createPayload(gatewayRecordSize, oddId)));
                }
                sorter.finishReading();

                final MutableObjectIterator<Tuple2<Integer, byte[]>> iterator =
                        sorter.getIterator();
                int count = 0;
                int previousKey = Integer.MIN_VALUE;
                Tuple2<Integer, byte[]> record;
                while ((record = iterator.next()) != null) {
                    assertThat(record.f0).isGreaterThanOrEqualTo(previousKey);
                    int id = totalRecords - record.f0;
                    int expectedSize = (id % 2 == 0) ? spillingThreadRecordSize : gatewayRecordSize;
                    assertThat(record.f1).hasSize(expectedSize);
                    assertThat(record.f1[0]).isEqualTo((byte) id);
                    assertThat(record.f1[expectedSize - 1]).isEqualTo((byte) (id ^ 0x5A));
                    previousKey = record.f0;
                    count++;
                }
                assertThat(count).isEqualTo(totalRecords);
            }
            assertThat(memMan.verifyEmpty()).isTrue();
        }
    }

    private static byte[] createPayload(int size, int id) {
        final byte[] payload = new byte[size];
        Arrays.fill(payload, 0, 16, (byte) id);
        payload[size - 1] = (byte) (id ^ 0x5A);
        return payload;
    }
}
