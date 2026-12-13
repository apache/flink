/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.test.streaming.runtime;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.api.common.typeinfo.IntegerTypeInfo;
import org.apache.flink.api.connector.sink2.Committer;
import org.apache.flink.api.connector.sink2.CommitterInitContext;
import org.apache.flink.api.connector.sink2.CommittingSinkWriter;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.SupportsCommitter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.lib.NumberSequenceSource;
import org.apache.flink.api.connector.source.util.ratelimit.GatedRateLimiter;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiter;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.client.program.ClusterClient;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.CoreOptions;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.configuration.StateBackendOptions;
import org.apache.flink.configuration.StateRecoveryOptions;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.runtime.jobmaster.JobResult;
import org.apache.flink.runtime.messages.FlinkJobNotFoundException;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.testutils.CommonTestUtils;
import org.apache.flink.streaming.api.connector.sink2.CommittableMessage;
import org.apache.flink.streaming.api.connector.sink2.StandardSinkTopologies;
import org.apache.flink.streaming.api.connector.sink2.SupportsPostCommitTopology;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.filesystem.bucketassigners.SimpleVersionedStringSerializer;
import org.apache.flink.streaming.api.graph.StreamEdge;
import org.apache.flink.streaming.api.graph.StreamGraph;
import org.apache.flink.streaming.api.graph.StreamNode;
import org.apache.flink.streaming.runtime.operators.sink.TestSinkV2;
import org.apache.flink.streaming.runtime.operators.sink.TestSinkV2.Record;
import org.apache.flink.streaming.runtime.operators.sink.TestSinkV2.RecordSerializer;
import org.apache.flink.test.junit5.InjectClusterClient;
import org.apache.flink.test.junit5.InjectMiniCluster;
import org.apache.flink.test.util.AbstractTestBase;
import org.apache.flink.testutils.junit.SharedObjectsExtension;
import org.apache.flink.testutils.junit.SharedReference;
import org.apache.flink.util.ExceptionUtils;
import org.apache.flink.util.FileUtils;
import org.apache.flink.util.function.SerializableSupplier;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.File;
import java.io.Serializable;
import java.nio.file.Files;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration test for {@link org.apache.flink.api.connector.sink2.Sink} run time implementation.
 */
class SinkV2ITCase extends AbstractTestBase {
    static final List<Integer> SOURCE_DATA =
            Arrays.asList(
                    895, 127, 148, 161, 148, 662, 822, 491, 275, 122, 850, 630, 682, 765, 434, 970,
                    714, 795, 288, 422);

    static final List<Record<Integer>> EXPECTED_COMMITTED_DATA_IN_STREAMING_MODE =
            SOURCE_DATA.stream()
                    // source send data two times
                    .flatMap(
                            x ->
                                    Collections.nCopies(2, new Record<>(x, null, Long.MIN_VALUE))
                                            .stream())
                    .collect(Collectors.toList());

    static final List<Record<Integer>> EXPECTED_COMMITTED_DATA_IN_BATCH_MODE =
            SOURCE_DATA.stream()
                    .map(x -> new Record<>(x, null, Long.MIN_VALUE))
                    .collect(Collectors.toList());

    @RegisterExtension
    private static final SharedObjectsExtension SHARED_OBJECTS = SharedObjectsExtension.create();

    @Test
    void writerAndCommitterExecuteInStreamingMode() throws Exception {
        final StreamExecutionEnvironment env = buildStreamEnv();
        SharedReference<Queue<Committer.CommitRequest<Record<Integer>>>> committed =
                SHARED_OBJECTS.add(new ConcurrentLinkedQueue<>());
        final Source<Integer, ?, ?> source = createStreamingSource();

        env.fromSource(source, WatermarkStrategy.noWatermarks(), "source")
                // Introduce the keyBy to assert unaligned checkpoint is enabled on the source ->
                // sink writer edge
                .keyBy((KeySelector<Integer, Integer>) value -> value)
                .sinkTo(
                        TestSinkV2.<Integer>newBuilder()
                                .setCommitter(
                                        new TrackingCommitter(committed), RecordSerializer::new)
                                .build());
        executeAndVerifyStreamGraph(env);
        assertThat(committed.get())
                .extracting(Committer.CommitRequest::getCommittable)
                .containsExactlyInAnyOrderElementsOf(EXPECTED_COMMITTED_DATA_IN_STREAMING_MODE);
    }

    @Test
    void writerAndPrecommitToplogyAndCommitterExecuteInStreamingMode() throws Exception {
        final StreamExecutionEnvironment env = buildStreamEnv();
        SharedReference<Queue<Committer.CommitRequest<Record<Integer>>>> committed =
                SHARED_OBJECTS.add(new ConcurrentLinkedQueue<>());
        final Source<Integer, ?, ?> source = createStreamingSource();

        env.fromSource(source, WatermarkStrategy.noWatermarks(), "source")
                // Introduce the keyBy to assert unaligned checkpoint is enabled on the source ->
                // sink writer edge
                .keyBy((KeySelector<Integer, Integer>) value -> value)
                .sinkTo(
                        TestSinkV2.<Integer>newBuilder()
                                .setCommitter(
                                        new TrackingCommitter(committed), RecordSerializer::new)
                                .setWithPreCommitTopology(SinkV2ITCase::flipValue)
                                .build());
        executeAndVerifyStreamGraph(env);
        assertThat(committed.get())
                .extracting(Committer.CommitRequest::getCommittable)
                .containsExactlyInAnyOrderElementsOf(
                        EXPECTED_COMMITTED_DATA_IN_STREAMING_MODE.stream()
                                .map(SinkV2ITCase::flipValue)
                                .collect(Collectors.toList()));
    }

    private static Record<Integer> flipValue(Record<Integer> r) {
        return r.withValue(-r.getValue());
    }

    @ParameterizedTest
    @CsvSource({"1, 2", "2, 1", "1, 1"})
    void writerAndCommitterExecuteInStreamingModeWithScaling(
            int initialParallelism,
            int scaledParallelism,
            @InjectMiniCluster MiniCluster miniCluster,
            @InjectClusterClient ClusterClient<?> clusterClient)
            throws Exception {
        // Managed explicitly so cleanup survives the shared MiniCluster's asynchronous checkpoint
        // discard after job termination, which would otherwise race JUnit's @TempDir deletion.
        final File checkpointDir = Files.createTempDirectory("SinkV2ITCase").toFile();
        try {
            final SharedReference<Queue<String>> run1Local =
                    SHARED_OBJECTS.add(new ConcurrentLinkedQueue<>());
            final SharedReference<Queue<String>> run1Global =
                    SHARED_OBJECTS.add(new ConcurrentLinkedQueue<>());
            final SharedReference<Queue<String>> run2Local =
                    SHARED_OBJECTS.add(new ConcurrentLinkedQueue<>());
            final SharedReference<Queue<String>> run2Global =
                    SHARED_OBJECTS.add(new ConcurrentLinkedQueue<>());
            final Configuration config =
                    createConfigForScalingTest(checkpointDir, initialParallelism);
            final RateLimiterStrategy<NumberSequenceSource.NumberSequenceSplit> burstLimiter =
                    parallelism -> new BurstingRateLimiter(SOURCE_DATA.size() / 4, 2);

            // first run
            final JobID jobID =
                    runStreamingWithScalingTest(
                            config,
                            100,
                            burstLimiter,
                            new FailingCheckpointMapper(
                                    SHARED_OBJECTS.add(new AtomicBoolean(false))),
                            new TransactionTrackingCommitter(run1Local),
                            new TransactionTrackingCommitter(run1Global),
                            true,
                            clusterClient);

            // second run
            config.set(StateRecoveryOptions.SAVEPOINT_PATH, getCheckpointPath(miniCluster, jobID));
            config.set(CoreOptions.DEFAULT_PARALLELISM, scaledParallelism);
            runStreamingWithScalingTest(
                    config,
                    100,
                    burstLimiter,
                    i -> i,
                    new TransactionTrackingCommitter(run2Local),
                    new TransactionTrackingCommitter(run2Global),
                    false,
                    clusterClient);

            assertExactlyOncePerRole(
                    run1Local.get(), run1Global.get(), run2Local.get(), run2Global.get());
        } finally {
            FileUtils.deleteDirectoryQuietly(checkpointDir);
        }
    }

    @ParameterizedTest(name = "unaligned={0}, failDuringCommit={1}")
    @CsvSource({"true, false", "false, false", "true, true", "false, true"})
    void writerAndCommitterRecoveryPreservesExactlyOnceAcrossRestore(
            boolean unaligned,
            boolean failDuringCommit,
            @InjectMiniCluster MiniCluster miniCluster,
            @InjectClusterClient ClusterClient<?> clusterClient)
            throws Exception {
        final File checkpointDir = Files.createTempDirectory("SinkV2ITCaseRecovery").toFile();
        try {
            final Configuration config = createConfigForScalingTest(checkpointDir, 1);
            config.set(CheckpointingOptions.ENABLE_UNALIGNED, unaligned);
            config.set(CheckpointingOptions.ALIGNED_CHECKPOINT_TIMEOUT, Duration.ZERO);
            config.set(CheckpointingOptions.MIN_PAUSE_BETWEEN_CHECKPOINTS, Duration.ofMillis(500));

            final SharedReference<Queue<String>> run1Local =
                    SHARED_OBJECTS.add(new ConcurrentLinkedQueue<>());
            final SharedReference<Queue<String>> run1Global =
                    SHARED_OBJECTS.add(new ConcurrentLinkedQueue<>());
            final SharedReference<Queue<String>> run2Local =
                    SHARED_OBJECTS.add(new ConcurrentLinkedQueue<>());
            final SharedReference<Queue<String>> run2Global =
                    SHARED_OBJECTS.add(new ConcurrentLinkedQueue<>());
            final SharedReference<CompletableFuture<Void>> recoveryGate =
                    SHARED_OBJECTS.add(new CompletableFuture<>());
            final int burst1Size = SOURCE_DATA.size() / 4;

            final MapFunction<Integer, Integer> run1Mapper;
            final Committer<String> run1LocalCommitter;
            final Committer<String> run1GlobalCommitter;
            if (failDuringCommit) {
                run1Mapper = i -> i;
                run1LocalCommitter = new FailOnceCommitter(run1Local, burst1Size);
                run1GlobalCommitter = new TransactionTrackingCommitter(run1Global);
            } else {
                final SharedReference<AtomicInteger> run1GlobalCommittedCount =
                        SHARED_OBJECTS.add(new AtomicInteger(0));
                final SharedReference<AtomicBoolean> mapResetAfterBurst1 =
                        SHARED_OBJECTS.add(new AtomicBoolean(false));
                final SharedReference<AtomicBoolean> failed =
                        SHARED_OBJECTS.add(new AtomicBoolean(false));
                run1Mapper =
                        new GatedFailingMapper(
                                recoveryGate,
                                burst1Size,
                                run1GlobalCommittedCount,
                                mapResetAfterBurst1,
                                failed);
                run1LocalCommitter = new TransactionTrackingCommitter(run1Local);
                run1GlobalCommitter =
                        new GateReleasingCommitter(
                                run1Global,
                                recoveryGate,
                                burst1Size,
                                run1GlobalCommittedCount,
                                mapResetAfterBurst1);
            }

            final JobID jobID =
                    runStreamingWithScalingTest(
                            config,
                            50,
                            parallelism -> new Burst1GateRateLimiter(recoveryGate, burst1Size),
                            run1Mapper,
                            run1LocalCommitter,
                            run1GlobalCommitter,
                            true,
                            clusterClient);

            config.set(StateRecoveryOptions.SAVEPOINT_PATH, getCheckpointPath(miniCluster, jobID));
            config.set(CoreOptions.DEFAULT_PARALLELISM, 2);
            config.set(CheckpointingOptions.MIN_PAUSE_BETWEEN_CHECKPOINTS, Duration.ofMillis(10));

            runStreamingWithScalingTest(
                    config,
                    50,
                    parallelism -> new BurstingRateLimiter(burst1Size, 2),
                    i -> i,
                    new TransactionTrackingCommitter(run2Local),
                    new TransactionTrackingCommitter(run2Global),
                    false,
                    clusterClient);

            assertExactlyOncePerRole(
                    run1Local.get(), run1Global.get(), run2Local.get(), run2Global.get());
        } finally {
            FileUtils.deleteDirectoryQuietly(checkpointDir);
        }
    }

    private Source<Integer, ?, ?> createUniqueStreamingSource(
            RateLimiterStrategy<NumberSequenceSource.NumberSequenceSplit> rateLimiterStrategy) {
        return new DataGeneratorSource<>(
                Long::intValue,
                SOURCE_DATA.size() * 2L,
                rateLimiterStrategy,
                IntegerTypeInfo.INT_TYPE_INFO);
    }

    /**
     * Each committable is {@code <record id>@<transaction>}. Every record must complete in both
     * committer roles across Run 1 and Run 2 within a single transaction; a restored checkpoint's
     * committables may replay that same transaction after failure, whereas committing a record in a
     * second transaction violates exactly-once. The per-run duplicate checks on each role guard
     * against unexpected emitter duplicates in today's runtime, though {@link
     * SupportsPostCommitTopology} permits global-committer replays on recovery.
     */
    private static void assertExactlyOncePerRole(
            Queue<String> run1Local,
            Queue<String> run1Global,
            Queue<String> run2Local,
            Queue<String> run2Global) {
        assertThat(run1Local).doesNotHaveDuplicates();
        assertThat(run1Global).doesNotHaveDuplicates();
        assertThat(run2Local).doesNotHaveDuplicates();
        assertThat(run2Global).doesNotHaveDuplicates();
        assertThat(run1Local).containsAll(run1Global);
        assertCompletePerRole(run1Local, run2Local);
        assertCompletePerRole(run1Global, run2Global);

        final Map<Integer, Set<String>> transactionsPerRecord = new HashMap<>();
        Stream.of(run1Local, run2Local, run1Global, run2Global)
                .flatMap(Collection::stream)
                .map(committable -> committable.split("@"))
                .forEach(
                        parts ->
                                transactionsPerRecord
                                        .computeIfAbsent(
                                                Integer.parseInt(parts[0]), k -> new HashSet<>())
                                        .add(parts[1]));
        assertThat(transactionsPerRecord).allSatisfy((id, txns) -> assertThat(txns).hasSize(1));
    }

    private static void assertCompletePerRole(Queue<String> run1, Queue<String> run2) {
        final Set<Integer> recordIds =
                Stream.concat(run1.stream(), run2.stream())
                        .map(committable -> Integer.parseInt(committable.split("@")[0]))
                        .collect(Collectors.toSet());
        assertThat(recordIds)
                .containsExactlyInAnyOrderElementsOf(
                        IntStream.range(0, SOURCE_DATA.size() * 2)
                                .boxed()
                                .collect(Collectors.toList()));
    }

    /** Separates local {@code Committer} and post-commit {@code GlobalCommitter} tracking. */
    private static class PostCommitTrackingSink
            implements Sink<Integer>,
                    SupportsCommitter<String>,
                    SupportsPostCommitTopology<String> {
        private final Committer<String> committer;
        private final Committer<String> globalCommitter;

        PostCommitTrackingSink(Committer<String> committer, Committer<String> globalCommitter) {
            this.committer = committer;
            this.globalCommitter = globalCommitter;
        }

        @Override
        public SinkWriter<Integer> createWriter(WriterInitContext context) {
            return new TransactionTaggingWriter(
                    context.getJobInfo().getJobId()
                            + "."
                            + context.getTaskInfo().getIndexOfThisSubtask()
                            + "."
                            + context.getTaskInfo().getAttemptNumber());
        }

        @Override
        public Committer<String> createCommitter(CommitterInitContext context) {
            return committer;
        }

        @Override
        public SimpleVersionedSerializer<String> getCommittableSerializer() {
            return SimpleVersionedStringSerializer.INSTANCE;
        }

        @Override
        public void addPostCommitTopology(DataStream<CommittableMessage<String>> committables) {
            StandardSinkTopologies.addGlobalCommitter(
                    committables,
                    (SerializableSupplier<Committer<String>>) () -> globalCommitter,
                    () -> SimpleVersionedStringSerializer.INSTANCE);
        }
    }

    /**
     * Emits {@code <record id>@<job>.<subtask>.<attempt>.<n>} with one {@code n} per prepareCommit.
     */
    private static class TransactionTaggingWriter implements CommittingSinkWriter<Integer, String> {
        private final String writer;
        private List<Integer> records = new ArrayList<>();
        private int transaction;

        TransactionTaggingWriter(String writer) {
            this.writer = writer;
        }

        @Override
        public void write(Integer element, Context context) {
            records.add(element);
        }

        @Override
        public void flush(boolean endOfInput) {}

        @Override
        public Collection<String> prepareCommit() {
            transaction++;
            final List<String> committables = new ArrayList<>(records.size());
            for (Integer record : records) {
                committables.add(record + "@" + writer + "." + transaction);
            }
            records = new ArrayList<>();
            return committables;
        }

        @Override
        public void close() {}
    }

    private static class TransactionTrackingCommitter implements Committer<String>, Serializable {
        private final SharedReference<Queue<String>> committed;

        TransactionTrackingCommitter(SharedReference<Queue<String>> committed) {
            this.committed = committed;
        }

        @Override
        public void commit(Collection<CommitRequest<String>> requests) {
            for (CommitRequest<String> request : requests) {
                committed.get().add(request.getCommittable());
            }
        }

        @Override
        public void close() {}
    }

    /** Fails Run 1 on the first full Burst 1 batch before it commits (restarts are disabled). */
    private static class FailOnceCommitter implements Committer<String>, Serializable {
        private final SharedReference<Queue<String>> committed;
        private final int burst1Size;
        private int seen = 0;

        FailOnceCommitter(SharedReference<Queue<String>> committed, int burst1Size) {
            this.committed = committed;
            this.burst1Size = burst1Size;
        }

        @Override
        public void commit(Collection<CommitRequest<String>> requests) {
            if (seen + requests.size() >= burst1Size) {
                throw new RuntimeException("Planned commit exception.");
            }
            seen += requests.size();
            for (CommitRequest<String> request : requests) {
                committed.get().add(request.getCommittable());
            }
        }

        @Override
        public void close() {}
    }

    /** Releases records past the first burst only after Run 1 commits a checkpoint. */
    private static class Burst1GateRateLimiter
            implements RateLimiter<NumberSequenceSource.NumberSequenceSplit> {
        private final SharedReference<CompletableFuture<Void>> recoveryGate;
        private final int burst1Size;
        private int acquired = 0;

        Burst1GateRateLimiter(
                SharedReference<CompletableFuture<Void>> recoveryGate, int burst1Size) {
            this.recoveryGate = recoveryGate;
            this.burst1Size = burst1Size;
        }

        @Override
        public CompletionStage<Void> acquire(int numberOfEvents) {
            acquired += numberOfEvents;
            if (acquired > burst1Size) {
                return recoveryGate.get();
            }
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void notifyCheckpointComplete(long checkpointId) {}
    }

    /** Triggers the Run 1 failure only once Burst 1 has been committed and acknowledged. */
    private static class GatedFailingMapper
            implements MapFunction<Integer, Integer>, CheckpointListener, Serializable {
        private final SharedReference<CompletableFuture<Void>> recoveryGate;
        private final int burst1Size;
        private final SharedReference<AtomicInteger> run1GlobalCommittedCount;
        private final SharedReference<AtomicBoolean> mapResetAfterBurst1;
        private final SharedReference<AtomicBoolean> failed;
        private int seen = 0;
        private long lastCheckpointId = -1;
        private int emittedBetweenCheckpoint = 0;

        GatedFailingMapper(
                SharedReference<CompletableFuture<Void>> recoveryGate,
                int burst1Size,
                SharedReference<AtomicInteger> run1GlobalCommittedCount,
                SharedReference<AtomicBoolean> mapResetAfterBurst1,
                SharedReference<AtomicBoolean> failed) {
            this.recoveryGate = recoveryGate;
            this.burst1Size = burst1Size;
            this.run1GlobalCommittedCount = run1GlobalCommittedCount;
            this.mapResetAfterBurst1 = mapResetAfterBurst1;
            this.failed = failed;
        }

        @Override
        public Integer map(Integer value) {
            if (lastCheckpointId >= 1
                    && emittedBetweenCheckpoint > 0
                    && mapResetAfterBurst1.get().get()
                    && !failed.get().get()) {
                failed.get().set(true);
                throw new RuntimeException("Planned exception.");
            }
            seen++;
            emittedBetweenCheckpoint++;
            return value;
        }

        @Override
        public void notifyCheckpointComplete(long checkpointId) {
            lastCheckpointId = checkpointId;
            emittedBetweenCheckpoint = 0;
            if (seen >= burst1Size) {
                mapResetAfterBurst1.get().set(true);
                if (run1GlobalCommittedCount.get().get() >= burst1Size) {
                    recoveryGate.get().complete(null);
                }
            }
        }
    }

    /** Tracks Run 1 global commits and opens the source gate once Burst 1 is committed. */
    private static class GateReleasingCommitter implements Committer<String>, Serializable {
        private final SharedReference<Queue<String>> committed;
        private final SharedReference<CompletableFuture<Void>> recoveryGate;
        private final int burst1Size;
        private final SharedReference<AtomicInteger> run1GlobalCommittedCount;
        private final SharedReference<AtomicBoolean> mapResetAfterBurst1;

        GateReleasingCommitter(
                SharedReference<Queue<String>> committed,
                SharedReference<CompletableFuture<Void>> recoveryGate,
                int burst1Size,
                SharedReference<AtomicInteger> run1GlobalCommittedCount,
                SharedReference<AtomicBoolean> mapResetAfterBurst1) {
            this.committed = committed;
            this.recoveryGate = recoveryGate;
            this.burst1Size = burst1Size;
            this.run1GlobalCommittedCount = run1GlobalCommittedCount;
            this.mapResetAfterBurst1 = mapResetAfterBurst1;
        }

        @Override
        public void commit(Collection<CommitRequest<String>> c) {
            for (CommitRequest<String> request : c) {
                committed.get().add(request.getCommittable());
            }
            if (run1GlobalCommittedCount.get().addAndGet(c.size()) >= burst1Size
                    && mapResetAfterBurst1.get().get()) {
                recoveryGate.get().complete(null);
            }
        }

        @Override
        public void close() {}
    }

    @Test
    void writerAndCommitterExecuteInBatchMode() throws Exception {
        final StreamExecutionEnvironment env = buildBatchEnv();
        SharedReference<Queue<Committer.CommitRequest<Record<Integer>>>> committed =
                SHARED_OBJECTS.add(new ConcurrentLinkedQueue<>());

        final DataGeneratorSource<Integer> source =
                new DataGeneratorSource<>(
                        l -> SOURCE_DATA.get(l.intValue()),
                        SOURCE_DATA.size(),
                        IntegerTypeInfo.INT_TYPE_INFO);

        env.fromSource(source, WatermarkStrategy.noWatermarks(), "source")
                // Introduce the rebalance to assert unaligned checkpoint is enabled on the source
                // -> sink writer edge
                .rebalance()
                .sinkTo(
                        TestSinkV2.<Integer>newBuilder()
                                .setCommitter(
                                        new TrackingCommitter(committed), RecordSerializer::new)
                                .build());
        executeAndVerifyStreamGraph(env);
        assertThat(committed.get())
                .extracting(Committer.CommitRequest::getCommittable)
                .containsExactlyInAnyOrderElementsOf(EXPECTED_COMMITTED_DATA_IN_BATCH_MODE);
    }

    @Test
    void writerAndPrecommitToplogyAndCommitterExecuteInBatchMode() throws Exception {
        final StreamExecutionEnvironment env = buildBatchEnv();
        SharedReference<Queue<Committer.CommitRequest<Record<Integer>>>> committed =
                SHARED_OBJECTS.add(new ConcurrentLinkedQueue<>());

        final DataGeneratorSource<Integer> source =
                new DataGeneratorSource<>(
                        l -> SOURCE_DATA.get(l.intValue()),
                        SOURCE_DATA.size(),
                        IntegerTypeInfo.INT_TYPE_INFO);

        env.fromSource(source, WatermarkStrategy.noWatermarks(), "source")
                // Introduce the rebalance to assert unaligned checkpoint is enabled on the source
                // -> sink writer edge
                .rebalance()
                .sinkTo(
                        TestSinkV2.<Integer>newBuilder()
                                .setCommitter(
                                        new TrackingCommitter(committed), RecordSerializer::new)
                                .setWithPreCommitTopology(SinkV2ITCase::flipValue)
                                .build());
        executeAndVerifyStreamGraph(env);
        assertThat(committed.get())
                .extracting(Committer.CommitRequest::getCommittable)
                .containsExactlyInAnyOrderElementsOf(
                        EXPECTED_COMMITTED_DATA_IN_BATCH_MODE.stream()
                                .map(SinkV2ITCase::flipValue)
                                .collect(Collectors.toList()));
    }

    private StreamExecutionEnvironment buildStreamEnv() {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setRuntimeMode(RuntimeExecutionMode.STREAMING);
        env.enableCheckpointing(100);
        return env;
    }

    private Configuration createConfigForScalingTest(File checkpointDir, int parallelism) {
        final Configuration config = new Configuration();
        config.set(CoreOptions.DEFAULT_PARALLELISM, parallelism);
        config.set(StateBackendOptions.STATE_BACKEND, "hashmap");
        config.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY, checkpointDir.toURI().toString());
        config.set(
                CheckpointingOptions.EXTERNALIZED_CHECKPOINT_RETENTION,
                ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
        config.set(CheckpointingOptions.MAX_RETAINED_CHECKPOINTS, 2000);
        config.set(RestartStrategyOptions.RESTART_STRATEGY, "disable");

        return config;
    }

    private StreamExecutionEnvironment buildStreamEnvWithCheckpointDir(Configuration config) {
        final StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment(config);
        env.setRuntimeMode(RuntimeExecutionMode.STREAMING);
        env.enableCheckpointing(100);

        return env;
    }

    private JobID runStreamingWithScalingTest(
            Configuration config,
            long checkpointIntervalMs,
            RateLimiterStrategy<NumberSequenceSource.NumberSequenceSplit> rateLimiterStrategy,
            MapFunction<Integer, Integer> mapper,
            Committer<String> committer,
            Committer<String> globalCommitter,
            boolean expectFailure,
            ClusterClient<?> clusterClient)
            throws Exception {
        final StreamExecutionEnvironment env = buildStreamEnvWithCheckpointDir(config);
        env.enableCheckpointing(checkpointIntervalMs);

        env.fromSource(
                        createUniqueStreamingSource(rateLimiterStrategy),
                        WatermarkStrategy.noWatermarks(),
                        "source")
                .rebalance()
                .map(mapper)
                .sinkTo(new PostCommitTrackingSink(committer, globalCommitter));

        final JobID jobId = clusterClient.submitJob(env.getStreamGraph().getJobGraph()).get();
        final JobResult result = clusterClient.requestJobResult(jobId).get();
        if (expectFailure) {
            assertThat(result.getSerializedThrowable())
                    .isPresent()
                    .hasValueSatisfying(
                            t ->
                                    assertThat(
                                                    ExceptionUtils.findThrowableWithMessage(
                                                            t, "Planned"))
                                            .isPresent());
        } else {
            assertThat(result.getSerializedThrowable()).isEmpty();
        }

        return jobId;
    }

    private String getCheckpointPath(MiniCluster miniCluster, JobID secondJobId)
            throws InterruptedException, ExecutionException, FlinkJobNotFoundException {
        final Optional<String> completedCheckpoint =
                CommonTestUtils.getLatestCompletedCheckpointPath(secondJobId, miniCluster);

        assertThat(completedCheckpoint).isPresent();
        return completedCheckpoint.get();
    }

    private StreamExecutionEnvironment buildBatchEnv() {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setRuntimeMode(RuntimeExecutionMode.BATCH);
        return env;
    }

    private void executeAndVerifyStreamGraph(StreamExecutionEnvironment env) throws Exception {
        StreamGraph streamGraph = env.getStreamGraph();
        assertNoUnalignedCheckpointInSink(streamGraph);
        assertUnalignedCheckpointInNonSink(streamGraph);
        env.execute(streamGraph);
    }

    private void assertNoUnalignedCheckpointInSink(StreamGraph streamGraph) {
        // all the out edges between sink nodes should not support unaligned checkpoints
        assertThat(streamGraph.getStreamNodes())
                .filteredOn(t -> t.getOperatorName().contains("Sink"))
                .flatMap(StreamNode::getOutEdges)
                .allMatch(e -> !e.supportsUnalignedCheckpoints())
                .isNotEmpty();
    }

    private void assertUnalignedCheckpointInNonSink(StreamGraph streamGraph) {
        // All connections are rebalance between source and source, so all the out edges of nodes
        // upstream of the sink should support unaligned checkpoints
        assertThat(streamGraph.getStreamNodes())
                .filteredOn(t -> !t.getOperatorName().contains("Sink"))
                .flatMap(StreamNode::getOutEdges)
                .allMatch(StreamEdge::supportsUnalignedCheckpoints)
                .isNotEmpty();
    }

    /**
     * A stream source that: 1) emits a list of elements without allowing checkpoints, 2) then waits
     * for two more checkpoints to complete, 3) then re-emits the same elements before 4) waiting
     * for another two checkpoints and 5) exiting.
     */
    private Source<Integer, ?, ?> createStreamingSource() {
        RateLimiterStrategy<NumberSequenceSource.NumberSequenceSplit> rateLimiterStrategy =
                parallelism -> new BurstingRateLimiter(SOURCE_DATA.size() / 4, 2);
        return new DataGeneratorSource<>(
                l -> SOURCE_DATA.get(l.intValue() % SOURCE_DATA.size()),
                SOURCE_DATA.size() * 2L,
                rateLimiterStrategy,
                IntegerTypeInfo.INT_TYPE_INFO);
    }

    private static class BurstingRateLimiter
            implements RateLimiter<NumberSequenceSource.NumberSequenceSplit> {
        private final RateLimiter<NumberSequenceSource.NumberSequenceSplit> rateLimiter;
        private final int numCheckpointCooldown;
        private int cooldown;

        public BurstingRateLimiter(int recordPerCycle, int numCheckpointCooldown) {
            rateLimiter = new GatedRateLimiter<>(recordPerCycle);
            this.numCheckpointCooldown = numCheckpointCooldown;
        }

        @Override
        public CompletionStage<Void> acquire(int numberOfEvents) {
            CompletionStage<Void> stage = rateLimiter.acquire(numberOfEvents);
            cooldown = numCheckpointCooldown;
            return stage;
        }

        @Override
        public void notifyCheckpointComplete(long checkpointId) {
            if (cooldown-- <= 0) {
                rateLimiter.notifyCheckpointComplete(checkpointId);
            }
        }
    }

    private static class TrackingCommitter implements Committer<Record<Integer>>, Serializable {
        private final SharedReference<Queue<CommitRequest<Record<Integer>>>> committed;

        public TrackingCommitter(SharedReference<Queue<CommitRequest<Record<Integer>>>> committed) {
            this.committed = committed;
        }

        @Override
        public void commit(Collection<CommitRequest<Record<Integer>>> committables) {
            committed.get().addAll(committables);
        }

        @Override
        public void close() {}
    }

    private static class FailingCheckpointMapper
            implements MapFunction<Integer, Integer>, CheckpointListener {

        private final SharedReference<AtomicBoolean> failed;
        private long lastCheckpointId = 0;
        private int emittedBetweenCheckpoint = 0;

        FailingCheckpointMapper(SharedReference<AtomicBoolean> failed) {
            this.failed = failed;
        }

        @Override
        public Integer map(Integer value) {
            if (lastCheckpointId >= 1 && emittedBetweenCheckpoint > 0 && !failed.get().get()) {
                failed.get().set(true);
                throw new RuntimeException("Planned exception.");
            }
            emittedBetweenCheckpoint++;
            return value;
        }

        @Override
        public void notifyCheckpointComplete(long checkpointId) {
            lastCheckpointId = checkpointId;
            emittedBetweenCheckpoint = 0;
        }
    }
}
