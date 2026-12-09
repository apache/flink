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

package org.apache.flink.state.api;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.StateBackendOptions;
import org.apache.flink.core.fs.Path;
import org.apache.flink.runtime.memory.MemoryManager;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.state.api.functions.KeyedStateBootstrapFunction;
import org.apache.flink.state.api.functions.KeyedStateReaderFunction;
import org.apache.flink.state.api.functions.StateBootstrapFunction;
import org.apache.flink.state.api.output.operators.KeyedStateBootstrapOperator;
import org.apache.flink.state.api.utils.JobResultRetriever;
import org.apache.flink.state.api.utils.SavepointTestBase;
import org.apache.flink.state.rocksdb.EmbeddedRocksDBStateBackend;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.flink.streaming.api.graph.StreamConfig;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.operators.Output;
import org.apache.flink.streaming.api.operators.SimpleOperatorFactory;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.runtime.tasks.StreamTask;
import org.apache.flink.util.AbstractID;
import org.apache.flink.util.Collector;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests that the state reader and writer leave no managed memory of the slot unused when they share
 * the slot with the RocksDB state of the job or with an operator that holds managed memory.
 *
 * <p>All RocksDB instances of a slot share one block of managed memory, which the first instance
 * allocates with its own fraction. If the plan of the job graph gave the reader a share of its own
 * besides the block of the job, one of the two would never be allocated. Each test runs in one
 * slot, forces the order in which the consumers allocate, measures the managed memory of the slot
 * while all of them hold their memory, and expects all of it to be reserved.
 *
 * <p>The tasks run in the JVM of the test, so the operators coordinate with static latches.
 */
class ManagedMemorySharingITCase extends SavepointTestBase {

    private static final String UID = "stateful-operator";

    private static final int NUM_KEYS = 10;

    private static final long TIMEOUT_SECONDS = 60;

    private static final long CHECKPOINT_ID = 1L;

    private static volatile CountDownLatch readerOpened;
    private static volatile CountDownLatch jobRocksDbOpened;
    private static volatile CountDownLatch writerOpened;
    private static volatile CountDownLatch measured;
    private static volatile AtomicInteger keysRead;
    private static volatile boolean readerWaitedForTheMeasurement;
    private static volatile String measurement;

    @BeforeEach
    void resetCoordination() {
        readerOpened = new CountDownLatch(1);
        jobRocksDbOpened = new CountDownLatch(1);
        writerOpened = new CountDownLatch(1);
        measured = new CountDownLatch(1);
        keysRead = new AtomicInteger();
        readerWaitedForTheMeasurement = false;
        measurement = null;
    }

    @Test
    void testReaderSharesTheStateBackendBlockOfTheJob() throws Exception {
        readNextToJobRocksDb(false, Order.ANY);

        assertAllManagedMemoryOfTheSlotIsReserved();
    }

    @Test
    void testReaderNextToHolderWhenTheJobRocksDbOpensFirst() throws Exception {
        readNextToJobRocksDb(true, Order.JOB_ROCKSDB_FIRST);

        assertAllManagedMemoryOfTheSlotIsReserved();
    }

    @Test
    void testReaderNextToHolderWhenTheReaderOpensFirst() throws Exception {
        readNextToJobRocksDb(true, Order.READER_FIRST);

        assertAllManagedMemoryOfTheSlotIsReserved();
    }

    /**
     * Writes keyed state with RocksDB in one slot of a streaming job whose own keyed state is in
     * RocksDB: the nested state backend of the writer joins the block of the job.
     */
    @Test
    void testKeyedWriterSharesTheStateBackendBlockOfTheJob() throws Exception {
        final StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment(
                        new Configuration().set(StateBackendOptions.STATE_BACKEND, "rocksdb"));
        env.setParallelism(1);

        final DataStream<Integer> keyedInJobRocksDb =
                env.fromData(
                                IntStream.rangeClosed(1, NUM_KEYS)
                                        .boxed()
                                        .collect(Collectors.toList()))
                        .keyBy(key -> key)
                        .transform("job-keyed-operator", Types.INT, new JobKeyedOperator());

        SavepointWriter.newSavepoint(env, new EmbeddedRocksDBStateBackend(), CHECKPOINT_ID, 128)
                .withOperator(
                        OperatorIdentifier.forUid("keyed-state"),
                        OperatorTransformation.bootstrapWith(keyedInJobRocksDb, CHECKPOINT_ID)
                                .keyBy(key -> key)
                                .transform(
                                        (timestamp, path) ->
                                                SimpleOperatorFactory.of(
                                                        new MeasuringKeyedBootstrapOperator(
                                                                timestamp, path))))
                .write(getTempDirPath(new AbstractID().toHexString()));
        env.execute("Keyed writer next to the RocksDB of the job");

        assertAllManagedMemoryOfTheSlotIsReserved();
    }

    /** A writer of operator state never creates a keyed state backend, so it needs no memory. */
    @Test
    void testOperatorStateWriterLeavesTheMemoryToItsNeighbour() throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        final DataStream<Integer> held =
                ManagedMemoryHoldingOperator.hold(
                        env.fromData(
                                IntStream.rangeClosed(1, NUM_KEYS)
                                        .boxed()
                                        .collect(Collectors.toList())),
                        Types.INT);
        final DataStream<Integer> measuredInput =
                held.transform("measure-when-the-writer-is-open", Types.INT, new WriterProbe());

        SavepointWriter.newSavepoint(env, new EmbeddedRocksDBStateBackend(), 128)
                .withOperator(
                        OperatorIdentifier.forUid("operator-state"),
                        OperatorTransformation.bootstrapWith(measuredInput)
                                .transform(new OperatorStateBootstrapper()))
                .write(getTempDirPath(new AbstractID().toHexString()));
        env.execute("Operator state writer next to an operator holding managed memory");

        assertAllManagedMemoryOfTheSlotIsReserved();
    }

    private enum Order {
        ANY,
        JOB_ROCKSDB_FIRST,
        READER_FIRST
    }

    /**
     * Reads RocksDB state into a keyed operator whose own state is in the RocksDB of the job, in
     * one slot of a streaming job.
     */
    private void readNextToJobRocksDb(boolean withHolder, Order order) throws Exception {
        final String savepointPath = takeRocksDbSavepoint();

        final StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment(
                        new Configuration().set(StateBackendOptions.STATE_BACKEND, "rocksdb"));
        env.setParallelism(1);

        DataStream<String> read =
                SavepointReader.read(env, savepointPath, new EmbeddedRocksDBStateBackend())
                        .readKeyedState(OperatorIdentifier.forUid(UID), new BlockingReader());
        if (order == Order.JOB_ROCKSDB_FIRST) {
            // A chained operator that is not opened yet keeps the source from opening its state.
            read = read.transform("wait-for-the-job-rocksdb", Types.STRING, new JobRocksDbGate());
        }
        if (withHolder) {
            read = ManagedMemoryHoldingOperator.hold(read, Types.STRING);
        }
        final List<String> measurements =
                JobResultRetriever.collect(
                        read.keyBy(value -> value)
                                .transform(
                                        "memory-probe",
                                        Types.STRING,
                                        new KeyedProbe(order == Order.READER_FIRST)));

        assertThat(measurements).containsExactly(measurement);
        assertThat(keysRead.get()).as("keys read from the savepoint").isEqualTo(NUM_KEYS);
        assertThat(readerWaitedForTheMeasurement)
                .as("the reader still had its state backend open during the measurement")
                .isTrue();
    }

    private static void assertAllManagedMemoryOfTheSlotIsReserved() {
        assertThat(measurement).as("measurement of the managed memory of the slot").isNotNull();
        final String[] parts = measurement.split(" ");
        final long total = Long.parseLong(parts[0].substring("total=".length()));
        final long available = Long.parseLong(parts[1].substring("available=".length()));

        assertThat(total - available)
                .as(
                        "reserved managed memory of the slot (total %d bytes, %d bytes unused)",
                        total, available)
                .isEqualTo(total);
    }

    private static String measure(MemoryManager memoryManager) {
        return "total="
                + memoryManager.getMemorySize()
                + " available="
                + memoryManager.availableMemory();
    }

    private static void await(CountDownLatch latch, String what) throws InterruptedException {
        if (!latch.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
            throw new IllegalStateException(
                    "Waited " + TIMEOUT_SECONDS + " seconds for " + what + " in vain.");
        }
    }

    /** Writes a RocksDB savepoint in which key {@code k} (1 to 10) has the value {@code k}. */
    private String takeRocksDbSavepoint() {
        final StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment(
                        new Configuration().set(StateBackendOptions.STATE_BACKEND, "rocksdb"));
        env.setParallelism(1);
        env.addSource(
                        createSource(
                                IntStream.rangeClosed(1, NUM_KEYS)
                                        .boxed()
                                        .collect(Collectors.toList())))
                .returns(Integer.class)
                .keyBy(key -> key)
                .process(new Writer())
                .uid(UID)
                .sinkTo(new DiscardingSink<>());
        return takeSavepoint(env);
    }

    /** Opens only once the RocksDB of the job exists. */
    private static class JobRocksDbGate extends AbstractStreamOperator<String>
            implements OneInputStreamOperator<String, String> {

        @Override
        public void open() throws Exception {
            super.open();
            await(jobRocksDbOpened, "the RocksDB of the job");
        }

        @Override
        public void processElement(StreamRecord<String> element) {
            output.collect(element);
        }
    }

    /**
     * Keyed operator with its state in the RocksDB of the job. It measures the managed memory of
     * the slot on its first record and emits the measurement.
     */
    private static class KeyedProbe extends AbstractStreamOperator<String>
            implements OneInputStreamOperator<String, String> {

        private final boolean waitForTheReader;

        private transient ValueState<Integer> seen;

        private transient boolean reported;

        KeyedProbe(boolean waitForTheReader) {
            this.waitForTheReader = waitForTheReader;
        }

        /** The keyed state backend of this operator is created after the setup. */
        @Override
        protected void setup(
                StreamTask<?, ?> containingTask,
                StreamConfig config,
                Output<StreamRecord<String>> output) {
            if (waitForTheReader) {
                try {
                    await(readerOpened, "the state backend of the reader");
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                }
            }
            super.setup(containingTask, config, output);
        }

        @Override
        public void open() throws Exception {
            super.open();
            seen = getPartitionedState(new ValueStateDescriptor<>("seen", Types.INT));
            jobRocksDbOpened.countDown();
        }

        @Override
        public void processElement(StreamRecord<String> element) throws Exception {
            seen.update(1);
            if (!reported) {
                measurement = measure(getContainingTask().getEnvironment().getMemoryManager());
                output.collect(new StreamRecord<>(measurement));
                reported = true;
                measured.countDown();
            }
        }
    }

    /** Keyed operator of the job with state in its RocksDB, alive until the measurement. */
    private static class JobKeyedOperator extends AbstractStreamOperator<Integer>
            implements OneInputStreamOperator<Integer, Integer> {

        private transient ValueState<Integer> seen;

        @Override
        public void open() throws Exception {
            super.open();
            seen = getPartitionedState(new ValueStateDescriptor<>("seen", Types.INT));
            jobRocksDbOpened.countDown();
        }

        @Override
        public void processElement(StreamRecord<Integer> element) throws Exception {
            seen.update(element.getValue());
            output.collect(element);
        }

        @Override
        public void finish() throws Exception {
            await(measured, "the measurement");
            super.finish();
        }
    }

    /**
     * The nested operator of the writer. It measures the managed memory of the slot on its first
     * record, while its keyed state backend and the RocksDB of the job are both open.
     */
    private static class MeasuringKeyedBootstrapOperator
            extends KeyedStateBootstrapOperator<Integer, Integer> {

        private transient boolean reported;

        MeasuringKeyedBootstrapOperator(long timestamp, Path savepointPath) {
            super(CHECKPOINT_ID, timestamp, savepointPath, new KeyedStateWriter());
        }

        @Override
        public void processElement(StreamRecord<Integer> element) throws Exception {
            if (!reported) {
                await(jobRocksDbOpened, "the RocksDB of the job");
                measurement = measure(getContainingTask().getEnvironment().getMemoryManager());
                reported = true;
                measured.countDown();
            }
            super.processElement(element);
        }
    }

    private static class KeyedStateWriter extends KeyedStateBootstrapFunction<Integer, Integer> {

        private transient ValueState<Integer> state;

        @Override
        public void open(OpenContext openContext) {
            state = getRuntimeContext().getState(new ValueStateDescriptor<>("value", Types.INT));
        }

        @Override
        public void processElement(Integer value, Context ctx) throws Exception {
            state.update(value);
        }
    }

    /** Reads the state and keeps its state backend open until the probe has measured. */
    private static class BlockingReader extends KeyedStateReaderFunction<Integer, String> {

        private transient ValueState<Integer> state;

        @Override
        public void open(OpenContext openContext) {
            state = getRuntimeContext().getState(new ValueStateDescriptor<>("value", Types.INT));
            readerOpened.countDown();
        }

        @Override
        public void readKey(Integer key, Context ctx, Collector<String> out) throws Exception {
            out.collect(key + "=" + state.value());
            if (keysRead.incrementAndGet() == NUM_KEYS) {
                await(measured, "the measurement");
                readerWaitedForTheMeasurement = true;
            }
        }
    }

    /** Measures the managed memory of the slot once the nested operator of the writer is open. */
    private static class WriterProbe extends AbstractStreamOperator<Integer>
            implements OneInputStreamOperator<Integer, Integer> {

        private transient boolean reported;

        @Override
        public void processElement(StreamRecord<Integer> element) throws Exception {
            if (!reported) {
                await(writerOpened, "the nested operator of the writer");
                measurement = measure(getContainingTask().getEnvironment().getMemoryManager());
                reported = true;
            }
            output.collect(element);
        }
    }

    private static class OperatorStateBootstrapper extends StateBootstrapFunction<Integer> {

        private transient ListState<Integer> state;

        @Override
        public void open(OpenContext openContext) {
            writerOpened.countDown();
        }

        @Override
        public void processElement(Integer value, Context ctx) throws Exception {
            state.add(value);
        }

        @Override
        public void snapshotState(FunctionSnapshotContext context) {}

        @Override
        public void initializeState(FunctionInitializationContext context) throws Exception {
            state =
                    context.getOperatorStateStore()
                            .getListState(new ListStateDescriptor<>("values", Types.INT));
        }
    }

    private static class Writer extends KeyedProcessFunction<Integer, Integer, Void> {

        private transient ValueState<Integer> state;

        @Override
        public void open(OpenContext openContext) {
            state = getRuntimeContext().getState(new ValueStateDescriptor<>("value", Types.INT));
        }

        @Override
        public void processElement(Integer key, Context ctx, Collector<Void> out) throws Exception {
            state.update(key);
        }
    }
}
