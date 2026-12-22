/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.state.api;

import org.apache.flink.api.common.InvalidProgramException;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExecutionOptions;
import org.apache.flink.configuration.StateBackendOptions;
import org.apache.flink.core.fs.Path;
import org.apache.flink.core.memory.ManagedMemoryUseCase;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.runtime.state.StateBackend;
import org.apache.flink.runtime.state.hashmap.HashMapStateBackend;
import org.apache.flink.state.api.functions.BroadcastStateBootstrapFunction;
import org.apache.flink.state.api.functions.KeyedStateBootstrapFunction;
import org.apache.flink.state.api.functions.StateBootstrapFunction;
import org.apache.flink.state.api.output.TaggedOperatorSubtaskState;
import org.apache.flink.state.rocksdb.EmbeddedRocksDBStateBackend;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.graph.StreamConfig;
import org.apache.flink.test.util.AbstractTestBase;

import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for bootstrap transformations. */
class StateBootstrapTransformationTest extends AbstractTestBase {

    @Test
    void testBroadcastStateTransformationParallelism() {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(10);

        DataStream<Integer> input = env.fromData(0);

        StateBootstrapTransformation<Integer> transformation =
                OperatorTransformation.bootstrapWith(input)
                        .transform(new ExampleBroadcastStateBootstrapFunction());

        int maxParallelism = transformation.getMaxParallelism(4);
        DataStream<TaggedOperatorSubtaskState> result =
                transformation.writeOperatorSubtaskStates(
                        OperatorIdentifier.forUid("uid"),
                        new HashMapStateBackend(),
                        new Path(),
                        maxParallelism);

        assertThat(result.getParallelism())
                .as("Broadcast transformations should always be run at parallelism 1")
                .isOne();
    }

    @Test
    void testDefaultParallelismRespectedWhenLessThanMaxParallelism() {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(4);

        DataStream<Integer> input = env.fromData(0);

        StateBootstrapTransformation<Integer> transformation =
                OperatorTransformation.bootstrapWith(input)
                        .transform(new ExampleStateBootstrapFunction());

        int maxParallelism = transformation.getMaxParallelism(10);
        DataStream<TaggedOperatorSubtaskState> result =
                transformation.writeOperatorSubtaskStates(
                        OperatorIdentifier.forUid("uid"),
                        new HashMapStateBackend(),
                        new Path(),
                        maxParallelism);

        assertThat(result.getParallelism())
                .as(
                        "The parallelism of a data set should not change when less than the max parallelism of the savepoint")
                .isEqualTo(env.getParallelism());
    }

    @Test
    void testMaxParallelismRespected() {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(10);

        DataStream<Integer> input = env.fromData(0);

        StateBootstrapTransformation<Integer> transformation =
                OperatorTransformation.bootstrapWith(input)
                        .transform(new ExampleStateBootstrapFunction());

        int maxParallelism = transformation.getMaxParallelism(4);
        DataStream<TaggedOperatorSubtaskState> result =
                transformation.writeOperatorSubtaskStates(
                        OperatorIdentifier.forUid("uid"),
                        new HashMapStateBackend(),
                        new Path(),
                        maxParallelism);

        assertThat(result.getParallelism())
                .as(
                        "The parallelism of a data set should be constrained my the savepoint max parallelism")
                .isEqualTo(4);
    }

    @Test
    void testOperatorSpecificMaxParallelismRespected() {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(4);

        DataStream<Integer> input = env.fromData(0);

        StateBootstrapTransformation<Integer> transformation =
                OperatorTransformation.bootstrapWith(input)
                        .setMaxParallelism(1)
                        .transform(new ExampleStateBootstrapFunction());

        int maxParallelism = transformation.getMaxParallelism(4);
        DataStream<TaggedOperatorSubtaskState> result =
                transformation.writeOperatorSubtaskStates(
                        OperatorIdentifier.forUid("uid"),
                        new HashMapStateBackend(),
                        new Path(),
                        maxParallelism);

        assertThat(result.getParallelism())
                .as(
                        "The parallelism of a data set should be constrained my the savepoint max parallelism")
                .isOne();
    }

    @Test
    void testStreamConfig() {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        DataStream<String> input = env.fromData("");

        StateBootstrapTransformation<String> transformation =
                OperatorTransformation.bootstrapWith(input)
                        .keyBy(new CustomKeySelector())
                        .transform(new ExampleKeyedStateBootstrapFunction());

        StreamConfig config =
                transformation.getConfig(
                        OperatorIdentifier.forUid("uid"),
                        new HashMapStateBackend(),
                        new Configuration(),
                        null);
        KeySelector selector =
                config.getStatePartitioner(0, Thread.currentThread().getContextClassLoader());

        assertThat(selector.getClass())
                .as("Incorrect key selector forwarded to stream operator")
                .isEqualTo(CustomKeySelector.class);
    }

    @Test
    void testUnhashableKeyTypeIsRejected() {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        DataStream<byte[]> input = env.fromData(new byte[] {1});

        StateBootstrapTransformation<byte[]> transformation =
                OperatorTransformation.bootstrapWith(input)
                        .keyBy(new ArrayKeySelector())
                        .transform(new ExampleArrayKeyedStateBootstrapFunction());

        assertThatThrownBy(
                        () ->
                                transformation.writeOperatorSubtaskStates(
                                        OperatorIdentifier.forUid("uid"),
                                        new HashMapStateBackend(),
                                        new Path(),
                                        transformation.getMaxParallelism(4)))
                .as("An array key cannot be hashed reliably and must be rejected")
                .isInstanceOf(InvalidProgramException.class)
                .hasMessageContaining("cannot be used as key");
    }

    @Test
    void testHashableKeyTypeIsAccepted() {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        DataStream<String> input = env.fromData("");

        StateBootstrapTransformation<String> transformation =
                OperatorTransformation.bootstrapWith(input)
                        .keyBy(new CustomKeySelector())
                        .transform(new ExampleKeyedStateBootstrapFunction());

        assertThatNoException()
                .isThrownBy(
                        () ->
                                transformation.writeOperatorSubtaskStates(
                                        OperatorIdentifier.forUid("uid"),
                                        new HashMapStateBackend(),
                                        new Path(),
                                        transformation.getMaxParallelism(4)));
    }

    @Test
    void testManagedMemoryIsDeclaredIfTheStateBackendUsesIt() {
        assertThat(declaredManagedMemoryWeights(new EmbeddedRocksDBStateBackend()))
                .as(
                        "The runner of a state backend that uses managed memory must declare its weight")
                .isEqualTo(Map.of(ManagedMemoryUseCase.OPERATOR, 128));
    }

    @Test
    void testManagedMemoryIsNotDeclaredIfTheStateBackendDoesNotUseIt() {
        assertThat(declaredManagedMemoryWeights(new HashMapStateBackend()))
                .as(
                        "The runner of a state backend that uses no managed memory must not declare any")
                .isEmpty();
    }

    @Test
    void testStateBackendOfTheWriterConfigurationIsUsedIfNoneIsGiven() {
        final Configuration rocksDbConfiguration =
                new Configuration().set(StateBackendOptions.STATE_BACKEND, "rocksdb");
        final Configuration hashMapConfiguration =
                new Configuration().set(StateBackendOptions.STATE_BACKEND, "hashmap");

        assertThat(declaredManagedMemoryWeights(null, rocksDbConfiguration))
                .as(
                        "A RocksDB state backend set only with SavepointWriter#withConfiguration must declare the weight")
                .isEqualTo(Map.of(ManagedMemoryUseCase.OPERATOR, 128));
        assertThat(declaredManagedMemoryWeights(null, hashMapConfiguration))
                .as(
                        "A HashMap state backend set only with SavepointWriter#withConfiguration must not declare any")
                .isEmpty();
    }

    @Test
    void testOperatorAndBroadcastStateAreNotAssignedManagedMemory() {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        final Transformation<?> operatorStateRunner =
                runner(
                        OperatorTransformation.bootstrapWith(env.fromData(0))
                                .transform(new ExampleStateBootstrapFunction()),
                        new EmbeddedRocksDBStateBackend(),
                        new Configuration());
        final Transformation<?> broadcastStateRunner =
                runner(
                        OperatorTransformation.bootstrapWith(env.fromData(0))
                                .transform(new ExampleBroadcastStateBootstrapFunction()),
                        new EmbeddedRocksDBStateBackend(),
                        new Configuration());

        assertThat(operatorStateRunner.getManagedMemoryOperatorScopeUseCaseWeights())
                .as("Operator state lives on the heap, its runner must not declare managed memory")
                .isEmpty();
        assertThat(operatorStateRunner.getManagedMemorySlotScopeUseCases())
                .as("Operator state lives on the heap, its runner must not declare managed memory")
                .isEmpty();
        assertThat(broadcastStateRunner.getManagedMemoryOperatorScopeUseCaseWeights())
                .as("Broadcast state lives on the heap, its runner must not declare managed memory")
                .isEmpty();
        assertThat(broadcastStateRunner.getManagedMemorySlotScopeUseCases())
                .as("Broadcast state lives on the heap, its runner must not declare managed memory")
                .isEmpty();
    }

    @Test
    void testRunnerSharesTheStateBackendBlockOfAStreamingJobWithRocksDbState() {
        final Transformation<?> runner =
                keyedStateRunner(
                        jobRocksDb(), new EmbeddedRocksDBStateBackend(), new Configuration());

        assertThat(runner.getManagedMemorySlotScopeUseCases())
                .as("The runner must share the block of the job's RocksDB")
                .containsExactly(ManagedMemoryUseCase.STATE_BACKEND);
        assertThat(runner.getManagedMemoryOperatorScopeUseCaseWeights())
                .as(
                        "The runner sharing the block of the job's RocksDB must not declare an own share")
                .isEmpty();
    }

    @Test
    void testRunnerOfABatchJobDeclaresAnOwnShare() {
        final Transformation<?> runner =
                keyedStateRunner(
                        jobRocksDb().set(ExecutionOptions.RUNTIME_MODE, RuntimeExecutionMode.BATCH),
                        new EmbeddedRocksDBStateBackend(),
                        new Configuration());

        assertThat(runner.getManagedMemoryOperatorScopeUseCaseWeights())
                .as("A batch job keeps no state in RocksDB, the runner must declare an own share")
                .isEqualTo(Map.of(ManagedMemoryUseCase.OPERATOR, 128));
        assertThat(runner.getManagedMemorySlotScopeUseCases())
                .as("A runner with an own share must not declare the state backend block")
                .isEmpty();
    }

    private static Map<ManagedMemoryUseCase, Integer> declaredManagedMemoryWeights(
            StateBackend stateBackend) {
        return declaredManagedMemoryWeights(stateBackend, new Configuration());
    }

    private static Map<ManagedMemoryUseCase, Integer> declaredManagedMemoryWeights(
            @Nullable StateBackend stateBackend, Configuration additionalConfig) {
        return keyedStateRunner(new Configuration(), stateBackend, additionalConfig)
                .getManagedMemoryOperatorScopeUseCaseWeights();
    }

    private static Transformation<?> keyedStateRunner(
            Configuration jobConfig,
            @Nullable StateBackend stateBackend,
            Configuration additionalConfig) {
        final StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment(jobConfig);
        return runner(
                OperatorTransformation.bootstrapWith(env.fromData(""))
                        .keyBy(new CustomKeySelector())
                        .transform(new ExampleKeyedStateBootstrapFunction()),
                stateBackend,
                additionalConfig);
    }

    private static <T> Transformation<?> runner(
            StateBootstrapTransformation<T> transformation,
            @Nullable StateBackend stateBackend,
            Configuration additionalConfig) {
        return transformation
                .writeOperatorSubtaskStates(
                        OperatorIdentifier.forUid("uid"),
                        stateBackend,
                        additionalConfig,
                        new Path(),
                        transformation.getMaxParallelism(4))
                .getTransformation();
    }

    /** A job that keeps its own state in RocksDB, in the default STREAMING execution mode. */
    private static Configuration jobRocksDb() {
        return new Configuration().set(StateBackendOptions.STATE_BACKEND, "rocksdb");
    }

    private static class CustomKeySelector implements KeySelector<String, String> {

        @Override
        public String getKey(String value) throws Exception {
            return value;
        }
    }

    private static class ExampleBroadcastStateBootstrapFunction
            extends BroadcastStateBootstrapFunction<Integer> {

        @Override
        public void processElement(Integer value, Context ctx) throws Exception {}
    }

    private static class ExampleStateBootstrapFunction extends StateBootstrapFunction<Integer> {

        @Override
        public void processElement(Integer value, Context ctx) throws Exception {}

        @Override
        public void snapshotState(FunctionSnapshotContext context) throws Exception {}

        @Override
        public void initializeState(FunctionInitializationContext context) throws Exception {}
    }

    private static class ExampleKeyedStateBootstrapFunction
            extends KeyedStateBootstrapFunction<String, String> {

        @Override
        public void processElement(String value, Context ctx) throws Exception {}
    }

    private static class ArrayKeySelector implements KeySelector<byte[], byte[]> {

        @Override
        public byte[] getKey(byte[] value) throws Exception {
            return value;
        }
    }

    private static class ExampleArrayKeyedStateBootstrapFunction
            extends KeyedStateBootstrapFunction<byte[], byte[]> {

        @Override
        public void processElement(byte[] value, Context ctx) throws Exception {}
    }
}
