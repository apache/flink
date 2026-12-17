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

package org.apache.flink.test.checkpointing;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.Sink.InitContext;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.StatefulSinkWriter;
import org.apache.flink.api.connector.sink2.SupportsWriterState;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.configuration.StateRecoveryOptions;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.core.fs.FSDataInputStream;
import org.apache.flink.core.fs.Path;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.runtime.checkpoint.CheckpointStatsSnapshot;
import org.apache.flink.runtime.checkpoint.Checkpoints;
import org.apache.flink.runtime.checkpoint.CompletedCheckpointStats;
import org.apache.flink.runtime.checkpoint.metadata.CheckpointMetadata;
import org.apache.flink.runtime.memory.MemoryManager;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.state.filesystem.AbstractFsCheckpointStorageAccess;
import org.apache.flink.runtime.testutils.CommonTestUtils;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.flink.test.junit5.InjectMiniCluster;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.apache.flink.util.TestLoggerExtension;

import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.DataInputStream;
import java.io.File;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static org.apache.flink.configuration.RestartStrategyOptions.RestartStrategyType.NO_RESTART_STRATEGY;
import static org.apache.flink.core.testutils.FlinkAssertions.anyCauseMatches;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Named.named;

/**
 * Integration test for restoring jobs from an unaligned checkpoint with parallelisms that change
 * the operator chaining.
 */
@ExtendWith(TestLoggerExtension.class)
class UnalignedCheckpointChainingChangeITCase {

    private static final Logger LOG =
            LoggerFactory.getLogger(UnalignedCheckpointChainingChangeITCase.class);

    private static final int NUM_TASK_MANAGERS = 1;
    private static final int SLOTS_PER_TASK_MANAGER = 10;

    // The source is bounded, so that a restore that is not rejected finishes instead of hanging.
    private static final long NUM_RECORDS = 20_000;

    private static final OutputTag<Long> SIDE_OUTPUT = new OutputTag<Long>("side-output") {};

    /** Records of all finished {@link CollectingSink} subtasks. */
    private static final Queue<Long> RECEIVED_RECORDS = new ConcurrentLinkedQueue<>();

    // MAX_RETAINED_CHECKPOINTS must be set at cluster level because
    // StandaloneCompletedCheckpointStore reads it from the cluster config,
    // not the per-job config. This prevents the picked checkpoint from being
    // subsumed and deleted before the next job restores from it.
    @RegisterExtension
    private static final MiniClusterExtension MINI_CLUSTER_EXTENSION =
            new MiniClusterExtension(
                    new MiniClusterResourceConfiguration.Builder()
                            .setConfiguration(
                                    new Configuration()
                                            .set(CheckpointingOptions.MAX_RETAINED_CHECKPOINTS, 50))
                            .setNumberTaskManagers(NUM_TASK_MANAGERS)
                            .setNumberSlotsPerTaskManager(SLOTS_PER_TASK_MANAGER)
                            .build());

    @TempDir private File temporaryFolder;

    private static Stream<Arguments> exchangesThatBecomeChained() {
        return Stream.of(
                Arguments.of(
                        named("source(3) -> map(2), source restored as 2", new int[] {3, 2}),
                        new int[] {2, 2}),
                Arguments.of(
                        named("source(2) -> map(3), map restored as 2", new int[] {2, 3}),
                        new int[] {2, 2}),
                Arguments.of(
                        named(
                                "source(2) -> map(2) -> map(3), last map restored as 2",
                                new int[] {2, 2, 3}),
                        new int[] {2, 2, 2}));
    }

    private static Stream<Arguments> exchangesThatStayUnchained() {
        return Stream.of(
                Arguments.of(
                        named("source(3) -> map(2), source restored as 4", new int[] {3, 2}),
                        new int[] {4, 2}),
                Arguments.of(
                        named(
                                "source(2) -> map(2) -> map(1), source restored as 3",
                                new int[] {2, 2, 1}),
                        new int[] {3, 2, 1}));
    }

    /**
     * Tests that the restore is rejected if an exchange with in-flight data becomes a forward and
     * is chained (FLINK-41456).
     */
    @ParameterizedTest(name = "{0}")
    @MethodSource("exchangesThatBecomeChained")
    void testRestoreRejectedWhenExchangeBecomesChained(
            int[] parallelisms,
            int[] restoredParallelisms,
            @InjectMiniCluster MiniCluster miniCluster)
            throws Exception {
        // Step 1: Run the job with initial parallelism and take a checkpoint
        JobClient jobClient1 = executePipelineJob(getUnalignedCheckpointEnv(null), parallelisms);

        CommonTestUtils.waitForJobStatus(jobClient1, Collections.singletonList(JobStatus.RUNNING));
        CommonTestUtils.waitForAllTaskRunning(miniCluster, jobClient1.getJobID(), false);
        String checkpointPath =
                CommonTestUtils.waitForCheckpointWithInflightBuffers(
                        jobClient1.getJobID(), miniCluster);
        CommonTestUtils.terminateJob(jobClient1);
        LOG.info("Checkpoint path: {}", checkpointPath);

        // Step 2: Restore the job with parallelisms that chain the exchange
        JobClient jobClient2 =
                executePipelineJob(getUnalignedCheckpointEnv(checkpointPath), restoredParallelisms);

        assertThatThrownBy(() -> jobClient2.getJobExecutionResult().get())
                .satisfies(
                        anyCauseMatches(
                                IllegalStateException.class,
                                "data exchanges that hold in-flight data are now chained"));
    }

    /**
     * Tests that the restore succeeds without losing or duplicating records if all exchanges with
     * in-flight data stay unchained.
     */
    @ParameterizedTest(name = "{0}")
    @MethodSource("exchangesThatStayUnchained")
    void testRestoreWhenExchangesStayUnchained(
            int[] parallelisms,
            int[] restoredParallelisms,
            @InjectMiniCluster MiniCluster miniCluster)
            throws Exception {
        // Step 1: Run the job with initial parallelism and take a checkpoint
        JobClient jobClient1 = executePipelineJob(getUnalignedCheckpointEnv(null), parallelisms);

        CommonTestUtils.waitForJobStatus(jobClient1, Collections.singletonList(JobStatus.RUNNING));
        CommonTestUtils.waitForAllTaskRunning(miniCluster, jobClient1.getJobID(), false);
        String checkpointPath =
                CommonTestUtils.waitForCheckpointWithInflightBuffers(
                        jobClient1.getJobID(), miniCluster);
        CommonTestUtils.terminateJob(jobClient1);
        LOG.info("Checkpoint path: {}", checkpointPath);
        RECEIVED_RECORDS.clear();

        // Step 2: Restore the job with a different parallelism and run it to the end
        JobClient jobClient2 =
                executePipelineJob(getUnalignedCheckpointEnv(checkpointPath), restoredParallelisms);
        jobClient2.getJobExecutionResult().get();

        assertThat(RECEIVED_RECORDS.stream().sorted().collect(Collectors.toList()))
                .isEqualTo(LongStream.range(0, NUM_RECORDS).boxed().collect(Collectors.toList()));
    }

    /**
     * Tests that the restore is rejected if the chain is split, so that its tail no longer produces
     * the side output partition whose in-flight data it holds (FLINK-41935). With {@code
     * mainOutputHasExchange}, the tail produces partition 0 itself and the side output is partition
     * 1.
     */
    @ParameterizedTest(name = "main output has exchange: {0}")
    @ValueSource(booleans = {false, true})
    void testRestoreRejectedWhenChainIsSplit(
            boolean mainOutputHasExchange, @InjectMiniCluster MiniCluster miniCluster)
            throws Exception {
        int sideOutputPartition = mainOutputHasExchange ? 1 : 0;

        // Step 1: Run the job with initial parallelism and take a checkpoint
        JobClient jobClient1 =
                executeSideOutputJob(getUnalignedCheckpointEnv(null), 2, mainOutputHasExchange);

        CommonTestUtils.waitForJobStatus(jobClient1, Collections.singletonList(JobStatus.RUNNING));
        CommonTestUtils.waitForAllTaskRunning(miniCluster, jobClient1.getJobID(), false);
        String checkpointPath =
                waitForCheckpointWithOutputChannelState(
                        jobClient1.getJobID(), miniCluster, sideOutputPartition);
        CommonTestUtils.terminateJob(jobClient1);
        LOG.info("Checkpoint path: {}", checkpointPath);

        // Step 2: Restore the job with a main output parallelism that splits the chain
        JobClient jobClient2 =
                executeSideOutputJob(
                        getUnalignedCheckpointEnv(checkpointPath), 3, mainOutputHasExchange);

        assertThatThrownBy(() -> jobClient2.getJobExecutionResult().get())
                .satisfies(
                        anyCauseMatches(
                                IllegalStateException.class,
                                String.format(
                                        "holds in-flight data of result partition indexes [%d], "
                                                + "but its vertex now produces %d "
                                                + "result partition(s)",
                                        sideOutputPartition, sideOutputPartition)));
    }

    private StreamExecutionEnvironment getUnalignedCheckpointEnv(@Nullable String recoveryPath) {
        Configuration conf = new Configuration();
        conf.set(CheckpointingOptions.CHECKPOINTING_INTERVAL, Duration.ofSeconds(1));
        // Disable aligned timeout to ensure it works with unaligned checkpoint directly
        conf.set(CheckpointingOptions.ALIGNED_CHECKPOINT_TIMEOUT, Duration.ofSeconds(0));
        conf.set(RestartStrategyOptions.RESTART_STRATEGY, NO_RESTART_STRATEGY.getMainValue());
        conf.set(
                CheckpointingOptions.EXTERNALIZED_CHECKPOINT_RETENTION,
                ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
        conf.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY, temporaryFolder.toURI().toString());
        conf.set(CheckpointingOptions.ENABLE_UNALIGNED, true);
        // Small buffers keep the in-flight data small.
        conf.set(
                TaskManagerOptions.MEMORY_SEGMENT_SIZE,
                new MemorySize(MemoryManager.MIN_PAGE_SIZE));
        if (recoveryPath != null) {
            conf.set(StateRecoveryOptions.SAVEPOINT_PATH, recoveryPath);
        }
        // Operator chaining stays enabled and no partitioner is set, so whether two operators are
        // chained only depends on their parallelism.
        return StreamExecutionEnvironment.getExecutionEnvironment(conf);
    }

    /**
     * Executes {@code source -> map -> ... -> map -> sink}, with the source parallelism first. The
     * sink is chained to the last map. The first job is backpressured by a sleeping last map, so
     * that the exchanges in front of it hold in-flight data.
     */
    private static JobClient executePipelineJob(StreamExecutionEnvironment env, int... parallelisms)
            throws Exception {
        boolean isRestored = isRestored(env);
        DataStream<Long> stream = createSource(env, parallelisms[0], isRestored);
        for (int i = 1; i < parallelisms.length; i++) {
            boolean sleeping = !isRestored && i == parallelisms.length - 1;
            stream =
                    stream.map(createMap(sleeping)).uid("map-" + i).setParallelism(parallelisms[i]);
        }
        stream.sinkTo(new CollectingSink())
                .uid("sink")
                .setParallelism(parallelisms[parallelisms.length - 1]);
        return env.executeAsync();
    }

    /**
     * Executes {@code source(2) -> process(2) -> map(n) -> sink}, with a side output of the process
     * function to {@code map(1) -> sink(1)}. The first job is backpressured by a sleeping side
     * output map, so that the side output exchange holds in-flight data.
     *
     * @param mainOutputHasExchange gives the main output sink parallelism 1, so that the map in
     *     front of it produces a result partition
     */
    private static JobClient executeSideOutputJob(
            StreamExecutionEnvironment env,
            int mainOutputParallelism,
            boolean mainOutputHasExchange)
            throws Exception {
        boolean isRestored = isRestored(env);
        SingleOutputStreamOperator<Long> processed =
                createSource(env, 2, isRestored)
                        .process(new EmitToSideOutput())
                        .uid("process")
                        .setParallelism(2);
        processed
                .map(createMap(false))
                .uid("main-output-map")
                .setParallelism(mainOutputParallelism)
                .sinkTo(new DiscardingSink<>())
                .uid("main-output-sink")
                .setParallelism(mainOutputHasExchange ? 1 : mainOutputParallelism);
        processed
                .getSideOutput(SIDE_OUTPUT)
                .map(createMap(!isRestored))
                .uid("side-output-map")
                .setParallelism(1)
                .sinkTo(new DiscardingSink<>())
                .uid("side-output-sink")
                .setParallelism(1);
        return env.executeAsync();
    }

    private static boolean isRestored(StreamExecutionEnvironment env) {
        return env.getConfiguration().getOptional(StateRecoveryOptions.SAVEPOINT_PATH).isPresent();
    }

    private static MapFunction<Long, Long> createMap(boolean sleeping) {
        return sleeping ? new SleepingMap() : value -> value;
    }

    /** Throttles the first job only, so that the restored job finishes quickly. */
    private static DataStream<Long> createSource(
            StreamExecutionEnvironment env, int parallelism, boolean isRestored) {
        return env.fromSource(
                        new DataGeneratorSource<>(
                                index -> index,
                                NUM_RECORDS,
                                isRestored
                                        ? RateLimiterStrategy.noOp()
                                        : RateLimiterStrategy.perSecond(5000),
                                Types.LONG),
                        WatermarkStrategy.noWatermarks(),
                        "source")
                .uid("source")
                .setParallelism(parallelism);
    }

    /** Waits for a checkpoint with output channel state of the given result partition. */
    private static String waitForCheckpointWithOutputChannelState(
            JobID jobId, MiniCluster miniCluster, int partitionIndex) throws Exception {
        AtomicReference<String> checkpointPath = new AtomicReference<>();
        CommonTestUtils.waitUntilCondition(
                () -> {
                    CheckpointStatsSnapshot stats =
                            miniCluster.getExecutionGraph(jobId).get().getCheckpointStatsSnapshot();
                    CompletedCheckpointStats latest =
                            stats == null
                                    ? null
                                    : stats.getHistory().getLatestCompletedCheckpoint();
                    if (latest == null
                            || !hasOutputChannelState(latest.getExternalPath(), partitionIndex)) {
                        return false;
                    }
                    checkpointPath.set(latest.getExternalPath());
                    return true;
                });
        return checkpointPath.get();
    }

    private static boolean hasOutputChannelState(String checkpointPath, int partitionIndex)
            throws Exception {
        Path metadataFile =
                new Path(checkpointPath, AbstractFsCheckpointStorageAccess.METADATA_FILE_NAME);
        CheckpointMetadata metadata;
        try (FSDataInputStream in = metadataFile.getFileSystem().open(metadataFile)) {
            metadata =
                    Checkpoints.loadCheckpointMetadata(
                            new DataInputStream(in),
                            UnalignedCheckpointChainingChangeITCase.class.getClassLoader(),
                            checkpointPath);
        }
        return metadata.getOperatorStates().stream()
                .flatMap(operatorState -> operatorState.getSubtaskStates().values().stream())
                .flatMap(subtaskState -> subtaskState.getResultSubpartitionState().stream())
                .anyMatch(
                        handle ->
                                handle.getInfo().getPartitionIdx() == partitionIndex
                                        && !handle.getOffsets().isEmpty());
    }

    /** A simple MapFunction that sleeps for 1ms for each element. */
    private static class SleepingMap implements MapFunction<Long, Long> {
        @Override
        public Long map(Long value) throws Exception {
            Thread.sleep(1);
            return value;
        }
    }

    /** Emits every element to both the main output and {@link #SIDE_OUTPUT}. */
    private static class EmitToSideOutput extends ProcessFunction<Long, Long> {
        @Override
        public void processElement(Long value, Context ctx, Collector<Long> out) {
            out.collect(value);
            ctx.output(SIDE_OUTPUT, value);
        }
    }

    /** Keeps the received records in writer state and publishes them at the end of input. */
    private static class CollectingSink implements Sink<Long>, SupportsWriterState<Long, Long> {

        @Override
        public SinkWriter<Long> createWriter(WriterInitContext context) {
            return new CollectingWriter(Collections.emptyList());
        }

        @Override
        public SinkWriter<Long> createWriter(InitContext context) {
            return new CollectingWriter(Collections.emptyList());
        }

        @Override
        public StatefulSinkWriter<Long, Long> restoreWriter(
                WriterInitContext context, Collection<Long> recoveredState) {
            return new CollectingWriter(recoveredState);
        }

        @Override
        public SimpleVersionedSerializer<Long> getWriterStateSerializer() {
            return new LongSerializer();
        }
    }

    private static class CollectingWriter implements StatefulSinkWriter<Long, Long> {

        private final List<Long> receivedRecords;

        private CollectingWriter(Collection<Long> recoveredRecords) {
            this.receivedRecords = new ArrayList<>(recoveredRecords);
        }

        @Override
        public void write(Long element, Context context) {
            receivedRecords.add(element);
        }

        @Override
        public List<Long> snapshotState(long checkpointId) {
            return new ArrayList<>(receivedRecords);
        }

        @Override
        public void flush(boolean endOfInput) {
            if (endOfInput) {
                RECEIVED_RECORDS.addAll(receivedRecords);
            }
        }

        @Override
        public void close() {}
    }

    private static class LongSerializer implements SimpleVersionedSerializer<Long> {

        @Override
        public int getVersion() {
            return 1;
        }

        @Override
        public byte[] serialize(Long value) {
            return ByteBuffer.allocate(Long.BYTES).putLong(value).array();
        }

        @Override
        public Long deserialize(int version, byte[] serialized) {
            return ByteBuffer.wrap(serialized).getLong();
        }
    }
}
