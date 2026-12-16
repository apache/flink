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
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.StateBackendOptions;
import org.apache.flink.state.api.functions.KeyedStateBootstrapFunction;
import org.apache.flink.state.api.functions.KeyedStateReaderFunction;
import org.apache.flink.state.api.utils.JobResultRetriever;
import org.apache.flink.state.rocksdb.EmbeddedRocksDBStateBackend;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.test.util.AbstractTestBase;
import org.apache.flink.util.AbstractID;
import org.apache.flink.util.Collector;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests that writing RocksDB keyed state works while other operators of the same slot use managed
 * memory. The writer has to take its share of the slot's managed memory instead of requesting all
 * of it.
 */
class SavepointWriterManagedMemoryITCase extends AbstractTestBase {

    private static final String UID = "bootstrapped-operator";

    private static final int NUM_KEYS = 10;

    private static final int PARALLELISM = 2;

    @Test
    void testWriteKeyedStateNextToOperatorHoldingManagedMemory() throws Exception {
        writeAndReadKeyedStateNextToOperatorHoldingManagedMemory(
                writeEnv ->
                        SavepointWriter.newSavepoint(
                                writeEnv, new EmbeddedRocksDBStateBackend(), 1L, 128));
    }

    /**
     * The state backend is selected only through the configuration of the writer, so the nested
     * backend is not known to the job graph generator and has to be recognized from the merged
     * configuration.
     */
    @Test
    void testWriteKeyedStateOfBackendSetWithConfigurationNextToHoldingOperator() throws Exception {
        writeAndReadKeyedStateNextToOperatorHoldingManagedMemory(
                writeEnv ->
                        SavepointWriter.newSavepoint(writeEnv, 1L, 128)
                                .withConfiguration(StateBackendOptions.STATE_BACKEND, "rocksdb"));
    }

    private void writeAndReadKeyedStateNextToOperatorHoldingManagedMemory(
            Function<StreamExecutionEnvironment, SavepointWriter> createWriter) throws Exception {
        final String savepointPath = getTempDirPath(new AbstractID().toHexString());

        final StreamExecutionEnvironment writeEnv =
                StreamExecutionEnvironment.getExecutionEnvironment();
        writeEnv.setParallelism(PARALLELISM);

        final String openingsKey = new AbstractID().toHexString();
        ManagedMemoryHoldingOperator.expectOpenings(openingsKey, PARALLELISM);
        try {
            final DataStream<Tuple2<Integer, Double>> held =
                    ManagedMemoryHoldingOperator.hold(
                            writeEnv.fromData(
                                    IntStream.rangeClosed(1, NUM_KEYS)
                                            .mapToObj(key -> Tuple2.of(key, key * 1.0))
                                            .collect(Collectors.toList())),
                            Types.TUPLE(Types.INT, Types.DOUBLE),
                            openingsKey);

            final StateBootstrapTransformation<Tuple2<Integer, Double>> transformation =
                    OperatorTransformation.bootstrapWith(held, 1L)
                            .keyBy(value -> value.f0)
                            .transform(new Bootstrapper(openingsKey));

            createWriter
                    .apply(writeEnv)
                    .withOperator(OperatorIdentifier.forUid(UID), transformation)
                    .write(savepointPath);
            writeEnv.execute("Bootstrap");
        } finally {
            ManagedMemoryHoldingOperator.forget(openingsKey);
        }

        final StreamExecutionEnvironment readEnv =
                StreamExecutionEnvironment.getExecutionEnvironment();
        readEnv.setParallelism(2);
        final List<String> state =
                JobResultRetriever.collect(
                        SavepointReader.read(
                                        readEnv, savepointPath, new EmbeddedRocksDBStateBackend())
                                .readKeyedState(OperatorIdentifier.forUid(UID), new Reader()));

        assertThat(state)
                .containsExactlyInAnyOrderElementsOf(
                        IntStream.rangeClosed(1, NUM_KEYS)
                                .mapToObj(key -> key + "=" + key * 1.0)
                                .collect(Collectors.toList()));
    }

    /**
     * Reports that the nested state backend of the writer exists, which is when the writer has
     * allocated its managed memory.
     */
    private static class Bootstrapper
            extends KeyedStateBootstrapFunction<Integer, Tuple2<Integer, Double>> {

        private final String openingsKey;

        private transient ValueState<Double> state;

        private Bootstrapper(String openingsKey) {
            this.openingsKey = openingsKey;
        }

        @Override
        public void open(OpenContext openContext) {
            state = getRuntimeContext().getState(new ValueStateDescriptor<>("total", Types.DOUBLE));
            ManagedMemoryHoldingOperator.reportOpened(openingsKey);
        }

        @Override
        public void processElement(Tuple2<Integer, Double> value, Context ctx) throws Exception {
            state.update(value.f1);
        }
    }

    private static class Reader extends KeyedStateReaderFunction<Integer, String> {

        private transient ValueState<Double> state;

        @Override
        public void open(OpenContext openContext) {
            state = getRuntimeContext().getState(new ValueStateDescriptor<>("total", Types.DOUBLE));
        }

        @Override
        public void readKey(Integer key, Context ctx, Collector<String> out) throws Exception {
            out.collect(key + "=" + state.value());
        }
    }
}
