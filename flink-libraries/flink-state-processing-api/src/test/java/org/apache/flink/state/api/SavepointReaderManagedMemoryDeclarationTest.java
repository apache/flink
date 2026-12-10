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

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.serialization.SerializerConfigImpl;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExecutionOptions;
import org.apache.flink.configuration.StateBackendOptions;
import org.apache.flink.core.memory.ManagedMemoryUseCase;
import org.apache.flink.runtime.state.StateBackend;
import org.apache.flink.runtime.state.hashmap.HashMapStateBackend;
import org.apache.flink.state.api.functions.KeyedStateReaderFunction;
import org.apache.flink.state.api.functions.WindowKeyedStateReaderFunction;
import org.apache.flink.state.api.functions.WindowReaderFunction;
import org.apache.flink.state.rocksdb.EmbeddedRocksDBStateBackend;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests that {@link SavepointReader} tells the job graph generator to assign managed memory to the
 * source reading keyed state only if the state backend uses managed memory, and for which use case:
 * the state backend block of a streaming job that keeps its own state in the same kind of state
 * backend, and an own share otherwise.
 */
class SavepointReaderManagedMemoryDeclarationTest {

    private static final String SAVEPOINT_PATH = "src/test/resources/table-state";

    private static final String OPERATOR_UID = "keyed-state-process-uid";

    @Test
    void testRocksDbDeclaresAnOwnShareIfTheJobStateIsOnTheHeap() throws Exception {
        assertThat(declaredWeights(new Configuration(), new EmbeddedRocksDBStateBackend()))
                .isEqualTo(Map.of(ManagedMemoryUseCase.OPERATOR, 128));
    }

    @Test
    void testHashMapBackendDeclaresNothing() throws Exception {
        assertThat(declaredWeights(new Configuration(), new HashMapStateBackend()))
                .isEqualTo(Collections.emptyMap());
    }

    @Test
    void testBackendFromConfigurationIsUsedIfNoneIsGiven() throws Exception {
        final Transformation<?> rocksDbReader = keyedStateReader(jobRocksDb(), null);
        final Transformation<?> defaultReader = keyedStateReader(new Configuration(), null);

        assertThat(rocksDbReader.getManagedMemorySlotScopeUseCases())
                .containsExactly(ManagedMemoryUseCase.STATE_BACKEND);
        assertThat(rocksDbReader.getManagedMemoryOperatorScopeUseCaseWeights()).isEmpty();
        assertThat(defaultReader.getManagedMemorySlotScopeUseCases()).isEmpty();
        assertThat(defaultReader.getManagedMemoryOperatorScopeUseCaseWeights()).isEmpty();
    }

    @Test
    void testStreamingJobWithRocksDbStateSharesItsBlock() throws Exception {
        final Transformation<?> reader =
                keyedStateReader(jobRocksDb(), new EmbeddedRocksDBStateBackend());

        assertThat(reader.getManagedMemorySlotScopeUseCases())
                .containsExactly(ManagedMemoryUseCase.STATE_BACKEND);
        assertThat(reader.getManagedMemoryOperatorScopeUseCaseWeights()).isEmpty();
    }

    @Test
    void testBatchJobDeclaresAnOwnShare() throws Exception {
        assertDeclaresAnOwnShare(
                keyedStateReader(
                        jobRocksDb().set(ExecutionOptions.RUNTIME_MODE, RuntimeExecutionMode.BATCH),
                        new EmbeddedRocksDBStateBackend()));
    }

    @Test
    void testAutomaticExecutionModeDeclaresAnOwnShare() throws Exception {
        assertDeclaresAnOwnShare(
                keyedStateReader(
                        jobRocksDb()
                                .set(ExecutionOptions.RUNTIME_MODE, RuntimeExecutionMode.AUTOMATIC),
                        new EmbeddedRocksDBStateBackend()));
    }

    @Test
    void testAnotherKindOfStateBackendDeclaresAnOwnShare() throws Exception {
        assertDeclaresAnOwnShare(
                keyedStateReader(jobRocksDb(), new AnotherKindOfRocksDBStateBackend()));
    }

    @Test
    void testWindowReaderDeclaresTheWeight() throws Exception {
        assertThat(declaredWeightsOfWindowRead(false))
                .isEqualTo(Map.of(ManagedMemoryUseCase.OPERATOR, 128));
    }

    @Test
    void testEvictingWindowReaderDeclaresTheWeight() throws Exception {
        assertThat(declaredWeightsOfWindowRead(true))
                .isEqualTo(Map.of(ManagedMemoryUseCase.OPERATOR, 128));
    }

    @Test
    void testWindowKeyedStateReaderDeclaresTheWeight() throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        final DataStream<Long> windowKeyedState =
                SavepointReader.read(env, SAVEPOINT_PATH, new EmbeddedRocksDBStateBackend())
                        .readWindowKeyedState(
                                OperatorIdentifier.forUid(OPERATOR_UID),
                                new NoOpWindowKeyedReader(),
                                Types.LONG,
                                Types.GENERIC(Object.class)
                                        .createSerializer(new SerializerConfigImpl()),
                                Collections.singletonList("window-contents"),
                                Types.LONG,
                                null);

        assertThat(
                        windowKeyedState
                                .getTransformation()
                                .getManagedMemoryOperatorScopeUseCaseWeights())
                .isEqualTo(Map.of(ManagedMemoryUseCase.OPERATOR, 128));
    }

    private static Map<ManagedMemoryUseCase, Integer> declaredWeightsOfWindowRead(boolean evicting)
            throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        final WindowSavepointReader<TimeWindow> windowReader =
                SavepointReader.read(env, SAVEPOINT_PATH, new EmbeddedRocksDBStateBackend())
                        .window(new TimeWindow.Serializer());

        final DataStream<Long> windowState =
                evicting
                        ? windowReader
                                .evictor()
                                .process(
                                        OPERATOR_UID,
                                        new NoOpWindowReader<Long>(),
                                        Types.LONG,
                                        Types.LONG,
                                        Types.LONG)
                        : windowReader.process(
                                OPERATOR_UID,
                                new NoOpWindowReader<Long>(),
                                Types.LONG,
                                Types.LONG,
                                Types.LONG);

        return windowState.getTransformation().getManagedMemoryOperatorScopeUseCaseWeights();
    }

    private static Map<ManagedMemoryUseCase, Integer> declaredWeights(
            Configuration configuration, StateBackend stateBackend) throws Exception {
        return keyedStateReader(configuration, stateBackend)
                .getManagedMemoryOperatorScopeUseCaseWeights();
    }

    private static Transformation<?> keyedStateReader(
            Configuration configuration, StateBackend stateBackend) throws Exception {
        final StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment(configuration);
        final SavepointReader reader =
                stateBackend == null
                        ? SavepointReader.read(env, SAVEPOINT_PATH)
                        : SavepointReader.read(env, SAVEPOINT_PATH, stateBackend);

        return reader.readKeyedState(
                        OperatorIdentifier.forUid(OPERATOR_UID),
                        new NoOpReader(),
                        Types.LONG,
                        Types.LONG)
                .getTransformation();
    }

    /** A job that keeps its own state in RocksDB, in the default STREAMING execution mode. */
    private static Configuration jobRocksDb() {
        return new Configuration().set(StateBackendOptions.STATE_BACKEND, "rocksdb");
    }

    private static void assertDeclaresAnOwnShare(Transformation<?> reader) {
        assertThat(reader.getManagedMemoryOperatorScopeUseCaseWeights())
                .isEqualTo(Map.of(ManagedMemoryUseCase.OPERATOR, 128));
        assertThat(reader.getManagedMemorySlotScopeUseCases()).isEmpty();
    }

    /** Uses managed memory, but is not the kind of state backend the configuration creates. */
    private static class AnotherKindOfRocksDBStateBackend extends EmbeddedRocksDBStateBackend {}

    private static class NoOpWindowReader<IN>
            extends WindowReaderFunction<IN, Long, Long, TimeWindow> {

        @Override
        public void readWindow(
                Long key,
                Context<TimeWindow> context,
                Iterable<IN> elements,
                Collector<Long> out) {}
    }

    private static class NoOpWindowKeyedReader extends WindowKeyedStateReaderFunction<Long, Long> {

        @Override
        public void readKey(Long key, Object namespace, Context ctx, Collector<Long> out) {}
    }

    private static class NoOpReader extends KeyedStateReaderFunction<Long, Long> {

        @Override
        public void readKey(Long key, Context ctx, Collector<Long> out) {}
    }
}
