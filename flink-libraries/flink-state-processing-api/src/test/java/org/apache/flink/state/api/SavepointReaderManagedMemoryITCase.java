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
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExecutionOptions;
import org.apache.flink.configuration.StateBackendOptions;
import org.apache.flink.state.api.functions.KeyedStateReaderFunction;
import org.apache.flink.state.api.utils.JobResultRetriever;
import org.apache.flink.state.api.utils.SavepointTestBase;
import org.apache.flink.state.rocksdb.EmbeddedRocksDBStateBackend;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.apache.flink.util.Collector;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests that reading RocksDB keyed state works while other operators of the same slot use managed
 * memory. The reader has to take its share of the slot's managed memory instead of requesting all
 * of it.
 */
class SavepointReaderManagedMemoryITCase extends SavepointTestBase {

    private static final String UID = "stateful-operator";

    private static final int NUM_KEYS = 10;

    @Test
    void testDataStreamReaderNextToOperatorHoldingManagedMemory() throws Exception {
        final String savepointPath = takeRocksDbSavepoint();

        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(2);

        final DataStream<String> held =
                ManagedMemoryHoldingOperator.hold(
                        SavepointReader.read(env, savepointPath, new EmbeddedRocksDBStateBackend())
                                .readKeyedState(OperatorIdentifier.forUid(UID), new Reader()),
                        Types.STRING);

        assertThat(JobResultRetriever.collect(held))
                .containsExactlyInAnyOrderElementsOf(expectedStates());
    }

    @Test
    void testSqlGroupByInBatchMode() throws Exception {
        assertThat(querySavepointInBatchMode("SELECT `value`, COUNT(*) FROM st GROUP BY `value`"))
                .containsExactlyInAnyOrderElementsOf(
                        IntStream.rangeClosed(1, NUM_KEYS)
                                .mapToObj(value -> Row.of(value, 1L))
                                .collect(Collectors.toList()));
    }

    @Test
    void testSqlJoinWithSmallTableInBatchMode() throws Exception {
        assertThat(
                        querySavepointInBatchMode(
                                "SELECT st.k, d.n FROM st JOIN (VALUES (1, 'a'), (2, 'b')) "
                                        + "AS d(id, n) ON st.k = d.id"))
                .containsExactlyInAnyOrder(Row.of(1, "a"), Row.of(2, "b"));
    }

    private List<Row> querySavepointInBatchMode(String query) throws Exception {
        final String savepointPath = takeRocksDbSavepoint();

        final Configuration configuration = new Configuration();
        configuration.set(ExecutionOptions.RUNTIME_MODE, RuntimeExecutionMode.BATCH);
        final StreamTableEnvironment tableEnv =
                StreamTableEnvironment.create(
                        StreamExecutionEnvironment.getExecutionEnvironment(configuration));
        tableEnv.executeSql(
                "CREATE TABLE st (k INT, `value` INT, PRIMARY KEY (k) NOT ENFORCED) WITH ("
                        + "'connector' = 'savepoint', "
                        + "'state.path' = '"
                        + savepointPath
                        + "', "
                        + "'operator.uid' = '"
                        + UID
                        + "', "
                        + "'state.backend.type' = 'rocksdb')");

        final List<Row> rows = new ArrayList<>();
        try (CloseableIterator<Row> iterator = tableEnv.sqlQuery(query).execute().collect()) {
            iterator.forEachRemaining(rows::add);
        }
        return rows;
    }

    /** Writes a RocksDB savepoint in which key {@code k} (1 to 10) has the value {@code k}. */
    private String takeRocksDbSavepoint() {
        final StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment(
                        new Configuration().set(StateBackendOptions.STATE_BACKEND, "rocksdb"));
        env.setParallelism(2);
        env.addSource(
                        createSource(
                                IntStream.rangeClosed(1, NUM_KEYS)
                                        .boxed()
                                        .collect(Collectors.toList())))
                .returns(Integer.class)
                .rebalance()
                .keyBy(key -> key)
                .process(new Writer())
                .uid(UID)
                .sinkTo(new DiscardingSink<>());
        return takeSavepoint(env);
    }

    private static List<String> expectedStates() {
        return IntStream.rangeClosed(1, NUM_KEYS)
                .mapToObj(key -> key + "=" + key)
                .collect(Collectors.toList());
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

    private static class Reader extends KeyedStateReaderFunction<Integer, String> {

        private transient ValueState<Integer> state;

        @Override
        public void open(OpenContext openContext) {
            state = getRuntimeContext().getState(new ValueStateDescriptor<>("value", Types.INT));
        }

        @Override
        public void readKey(Integer key, Context ctx, Collector<String> out) throws Exception {
            out.collect(key + "=" + state.value());
        }
    }
}
