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

package org.apache.flink.state.api.runtime;

import org.apache.flink.api.dag.Transformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.StateBackendOptions;
import org.apache.flink.core.memory.ManagedMemoryUseCase;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.apache.flink.runtime.externalresource.ExternalResourceInfoProvider;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.operators.testutils.MockEnvironment;
import org.apache.flink.runtime.state.StateBackend;
import org.apache.flink.runtime.state.hashmap.HashMapStateBackend;
import org.apache.flink.state.rocksdb.EmbeddedRocksDBStateBackend;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.graph.StreamConfig;
import org.apache.flink.streaming.api.operators.StreamingRuntimeContext;
import org.apache.flink.streaming.runtime.tasks.TestProcessingTimeService;
import org.apache.flink.testutils.ClassLoaderUtils;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.annotation.Nullable;

import java.io.File;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link StateBackendManagedMemory}. */
class StateBackendManagedMemoryTest {

    @Test
    void testExplicitRocksDBBackendUsesManagedMemory() {
        assertThat(usesManagedMemory(new Configuration(), new EmbeddedRocksDBStateBackend()))
                .isTrue();
    }

    @Test
    void testExplicitHashMapBackendDoesNotUseManagedMemory() {
        assertThat(usesManagedMemory(new Configuration(), new HashMapStateBackend())).isFalse();
    }

    @Test
    void testRocksDBBackendOfTheConfigurationUsesManagedMemory() {
        assertThat(usesManagedMemory(backendConfiguration("rocksdb"), null)).isTrue();
    }

    @Test
    void testHashMapBackendOfTheConfigurationDoesNotUseManagedMemory() {
        assertThat(usesManagedMemory(backendConfiguration("hashmap"), null)).isFalse();
    }

    @Test
    void testDefaultBackendDoesNotUseManagedMemory() {
        assertThat(usesManagedMemory(new Configuration(), null)).isFalse();
    }

    @Test
    void testExplicitHashMapBackendWinsOverRocksDBOfTheConfiguration() {
        assertThat(usesManagedMemory(backendConfiguration("rocksdb"), new HashMapStateBackend()))
                .isFalse();
    }

    @Test
    void testExplicitRocksDBBackendWinsOverHashMapOfTheConfiguration() {
        assertThat(
                        usesManagedMemory(
                                backendConfiguration("hashmap"), new EmbeddedRocksDBStateBackend()))
                .isTrue();
    }

    @Test
    void testAssignedFractionIsRequested() throws Exception {
        final StreamConfig operatorConfig = new StreamConfig(new Configuration());
        operatorConfig.setManagedMemoryFractionOperatorOfUseCase(
                ManagedMemoryUseCase.OPERATOR, 0.25);

        try (MockEnvironment env = MockEnvironment.builder().build()) {
            assertThat(
                            StateBackendManagedMemory.getAssignedFraction(
                                    createContext(env, operatorConfig), "the test"))
                    .isEqualTo(0.25);
        }
    }

    @Test
    void testAssignedStateBackendFractionIsRequested() throws Exception {
        // An operator that shares the state backend block of the slot declares STATE_BACKEND and
        // no OPERATOR weight. Next to an OPERATOR user of the slot, the state backend block is
        // 70 of 140 with the default consumer weights.
        final StreamConfig operatorConfig = new StreamConfig(new Configuration());
        operatorConfig.setManagedMemoryFractionOperatorOfUseCase(
                ManagedMemoryUseCase.OPERATOR, 0.0);
        operatorConfig.setManagedMemoryFractionOperatorOfUseCase(
                ManagedMemoryUseCase.STATE_BACKEND, 1.0);
        operatorConfig.setStateBackendUsesManagedMemory(true);

        try (MockEnvironment env = MockEnvironment.builder().build()) {
            assertThat(
                            StateBackendManagedMemory.getAssignedFraction(
                                    createContext(env, operatorConfig), "the test"))
                    .isEqualTo(0.5);
        }
    }

    @Test
    void testNoAssignedFractionFails() throws Exception {
        try (MockEnvironment env = MockEnvironment.builder().build()) {
            final StreamingRuntimeContext context =
                    createContext(env, new StreamConfig(new Configuration()));

            assertThatThrownBy(
                            () ->
                                    StateBackendManagedMemory.getAssignedFraction(
                                            context, "the test"))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage(
                            "No managed memory is assigned to the test although its state backend "
                                    + "uses managed memory. Either the weight of its use case in "
                                    + "'taskmanager.memory.managed.consumer-weights' is 0, or the "
                                    + "execution mode or the state backend of the job was changed "
                                    + "after the test was created.");
        }
    }

    @Test
    void testStateBackendFactoryOfTheUserCodeIsLoaded(@TempDir File tempDir) throws Exception {
        final String factoryName = "UserJarStateBackendFactory";
        final ClassLoader userCodeClassLoader =
                ClassLoaderUtils.compileAndLoadJava(
                        tempDir,
                        factoryName + ".java",
                        "import org.apache.flink.configuration.ReadableConfig;\n"
                                + "import org.apache.flink.runtime.state.StateBackendFactory;\n"
                                + "import org.apache.flink.runtime.state.hashmap.HashMapStateBackend;\n"
                                + "public class "
                                + factoryName
                                + " implements StateBackendFactory<HashMapStateBackend> {\n"
                                + "    public HashMapStateBackend createFromConfig("
                                + "ReadableConfig config, ClassLoader classLoader) {\n"
                                + "        return new HashMapStateBackend();\n"
                                + "    }\n"
                                + "}\n");
        final Configuration config =
                new Configuration().set(StateBackendOptions.STATE_BACKEND, factoryName);
        final Transformation<?> transformation =
                StreamExecutionEnvironment.getExecutionEnvironment()
                        .fromData(0)
                        .getTransformation();

        final ClassLoader original = Thread.currentThread().getContextClassLoader();
        Thread.currentThread().setContextClassLoader(userCodeClassLoader);
        try {
            StateBackendManagedMemory.declare(transformation, config, config, null);
        } finally {
            Thread.currentThread().setContextClassLoader(original);
        }

        assertThat(transformation.getManagedMemoryOperatorScopeUseCaseWeights()).isEmpty();
        assertThat(transformation.getManagedMemorySlotScopeUseCases()).isEmpty();
    }

    private static boolean usesManagedMemory(
            Configuration config, @Nullable StateBackend stateBackend) {
        return StateBackendManagedMemory.usesManagedMemory(
                config, stateBackend, StateBackendManagedMemoryTest.class.getClassLoader());
    }

    private static Configuration backendConfiguration(String backend) {
        return new Configuration().set(StateBackendOptions.STATE_BACKEND, backend);
    }

    private static StreamingRuntimeContext createContext(
            MockEnvironment env, StreamConfig operatorConfig) {
        return new StreamingRuntimeContext(
                env,
                operatorConfig,
                Collections.emptyMap(),
                UnregisteredMetricsGroup.createOperatorMetricGroup(),
                new OperatorID(),
                new TestProcessingTimeService(),
                null,
                ExternalResourceInfoProvider.NO_EXTERNAL_RESOURCES);
    }
}
