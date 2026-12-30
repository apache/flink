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
import org.apache.flink.api.common.operators.Order;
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
import org.apache.flink.api.java.functions.NullByteKeySelector;
import org.apache.flink.client.program.ClusterClient;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.CoreOptions;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.configuration.StateBackendOptions;
import org.apache.flink.configuration.StateRecoveryOptions;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.runtime.jobmaster.JobResult;
import org.apache.flink.runtime.messages.FlinkJobNotFoundException;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.testutils.CommonTestUtils;
import org.apache.flink.streaming.api.connector.sink2.CommittableMessage;
import org.apache.flink.streaming.api.connector.sink2.CommittableWithLineage;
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
import org.apache.flink.streaming.util.RestartStrategyUtils;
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
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.Serializable;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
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
    private static final String LOCAL = "committer ";
    private static final String GLOBAL = "global ";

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
            final SharedReference<Queue<String>> commits =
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
                            new TransactionTrackingCommitter(commits, false),
                            new TransactionTrackingCommitter(commits, true),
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
                    new TransactionTrackingCommitter(commits, false),
                    new TransactionTrackingCommitter(commits, true),
                    false,
                    clusterClient);

            assertExactlyOnce(commits.get(), jobID, false);
        } finally {
            FileUtils.deleteDirectoryQuietly(checkpointDir);
        }
    }

    /**
     * The committer forwards the last committables when the final checkpoint completes, after its
     * input ended. The global committer must still commit them, and the job must finish without a
     * periodic checkpoint.
     */
    @Test
    void writerAndGlobalCommitterCommitTheFinalCheckpointInStreamingMode() throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setRuntimeMode(RuntimeExecutionMode.STREAMING);
        env.setParallelism(2);
        disablePeriodicCheckpoints(env);
        final SharedReference<Queue<String>> commits =
                SHARED_OBJECTS.add(new ConcurrentLinkedQueue<>());

        env.fromSource(
                        createUniqueStreamingSource(RateLimiterStrategy.noOp()),
                        WatermarkStrategy.noWatermarks(),
                        "source")
                .sinkTo(
                        new PostCommitTrackingSink(
                                new TransactionTrackingCommitter(commits, false),
                                new TransactionTrackingCommitter(commits, true)));
        final JobID jobId = env.execute().getJobID();

        assertExactlyOnce(commits.get(), jobId, false);
    }

    /** A sink right after the committer must not finish before the committer's last records. */
    @Test
    void sinkInPostCommitTopologyReceivesTheFinalCheckpointInStreamingMode() throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setRuntimeMode(RuntimeExecutionMode.STREAMING);
        env.setParallelism(2);
        disablePeriodicCheckpoints(env);
        RestartStrategyUtils.configureNoRestartStrategy(env);
        final SharedReference<Queue<String>> commits =
                SHARED_OBJECTS.add(new ConcurrentLinkedQueue<>());

        env.fromSource(
                        createUniqueStreamingSource(RateLimiterStrategy.noOp()),
                        WatermarkStrategy.noWatermarks(),
                        "source")
                .sinkTo(
                        new SinkWithPostCommitSink(
                                new TransactionTrackingCommitter(commits, false),
                                new CommittableRecordingSink(commits)));
        final JobID jobId = env.execute().getJobID();

        assertExactlyOnce(commits.get(), jobId, false);
    }

    /** The committer's output must not turn into a blocking one after a sort. */
    @Test
    void sinkInPostCommitTopologyReceivesRecordsSortedAtEndOfInput() throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setRuntimeMode(RuntimeExecutionMode.STREAMING);
        env.setParallelism(2);
        disablePeriodicCheckpoints(env);
        RestartStrategyUtils.configureNoRestartStrategy(env);
        final SharedReference<Queue<String>> commits =
                SHARED_OBJECTS.add(new ConcurrentLinkedQueue<>());

        env.fromSource(
                        createUniqueStreamingSource(RateLimiterStrategy.noOp()),
                        WatermarkStrategy.noWatermarks(),
                        "source")
                .fullWindowPartition()
                .sortPartition(new NullByteKeySelector<>(), Order.ASCENDING)
                .sinkTo(
                        new SinkWithPostCommitSink(
                                new TransactionTrackingCommitter(commits, false),
                                new CommittableRecordingSink(commits)));
        final JobID jobId = env.execute().getJobID();

        assertExactlyOnce(commits.get(), jobId, false);
    }

    private static void disablePeriodicCheckpoints(StreamExecutionEnvironment env) {
        env.enableCheckpointing(Duration.ofNanos(Long.MAX_VALUE).toMillis());
        // Since FLINK-38939, a large checkpointing interval has to be combined with a large
        // min-pause to effectively disable periodic checkpoints.
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(Duration.ofDays(365).toMillis());
    }

    /**
     * On stop-with-savepoint with drain, the committer forwards the committables of the savepoint
     * when it completes. The global committer must still commit them, without another checkpoint.
     */
    @Test
    void globalCommitterCommitsTheSavepointOnStopWithDrain(
            @TempDir Path savepointDir, @InjectMiniCluster MiniCluster miniCluster)
            throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setRuntimeMode(RuntimeExecutionMode.STREAMING);
        env.setParallelism(2);
        disablePeriodicCheckpoints(env);
        final SharedReference<Queue<String>> commits =
                SHARED_OBJECTS.add(new ConcurrentLinkedQueue<>());
        final SharedReference<AtomicInteger> heldBackReaders =
                SHARED_OBJECTS.add(new AtomicInteger());
        final int recordsPerReader = SOURCE_DATA.size() / 4;

        env.fromSource(
                        createUniqueStreamingSource(
                                parallelism ->
                                        new HoldBackRateLimiter(recordsPerReader, heldBackReaders)),
                        WatermarkStrategy.noWatermarks(),
                        "source")
                .sinkTo(
                        new PostCommitTrackingSink(
                                new TransactionTrackingCommitter(commits, false),
                                new TransactionTrackingCommitter(commits, true)));
        final JobClient jobClient = env.executeAsync();
        CommonTestUtils.waitForAllTaskRunning(miniCluster, jobClient.getJobID(), false);
        CommonTestUtils.waitUntilCondition(() -> heldBackReaders.get().get() == 2);
        jobClient
                .stopWithSavepoint(true, savepointDir.toString(), SavepointFormatType.CANONICAL)
                .get();
        jobClient.getJobExecutionResult().get();

        final List<String> committed = new ArrayList<>();
        final List<String> globallyCommitted = new ArrayList<>();
        for (String commit : commits.get()) {
            if (commit.startsWith(GLOBAL)) {
                globallyCommitted.add(commit.substring(GLOBAL.length()));
            } else {
                committed.add(commit.substring(LOCAL.length()));
            }
        }
        assertThat(committed)
                .as("committables the committer committed")
                .hasSize(2 * recordsPerReader);
        assertThat(globallyCommitted)
                .as("committables the global committer committed")
                .containsExactlyInAnyOrderElementsOf(committed);
        assertThat(
                        miniCluster
                                .getArchivedExecutionGraph(jobClient.getJobID())
                                .get()
                                .getCheckpointStatsSnapshot()
                                .getCounts()
                                .getTotalNumberOfCheckpoints())
                .as("checkpoints, the savepoint must be the only one")
                .isOne();
    }

    @ParameterizedTest(name = "failAfterCommit={0}")
    @ValueSource(booleans = {false, true})
    void writerAndCommitterRecoveryPreservesExactlyOnceAcrossRestore(
            boolean failAfterCommit,
            @InjectMiniCluster MiniCluster miniCluster,
            @InjectClusterClient ClusterClient<?> clusterClient)
            throws Exception {
        final File checkpointDir = Files.createTempDirectory("SinkV2ITCaseRecovery").toFile();
        try {
            final Configuration config = createConfigForScalingTest(checkpointDir, 1);
            final SharedReference<Queue<String>> commits =
                    SHARED_OBJECTS.add(new ConcurrentLinkedQueue<>());
            final int burst1Size = SOURCE_DATA.size() / 4;

            final JobID jobID =
                    runStreamingWithScalingTest(
                            config,
                            50,
                            parallelism -> new Burst1RateLimiter(burst1Size),
                            i -> i,
                            failAfterCommit
                                    ? new TransactionTrackingCommitter(commits, false)
                                    : new FailOnceCommitter(commits, false, burst1Size),
                            failAfterCommit
                                    ? new FailOnceCommitter(commits, true, burst1Size)
                                    : new TransactionTrackingCommitter(commits, true),
                            true,
                            clusterClient);

            config.set(StateRecoveryOptions.SAVEPOINT_PATH, getCheckpointPath(miniCluster, jobID));
            config.set(CoreOptions.DEFAULT_PARALLELISM, 2);

            runStreamingWithScalingTest(
                    config,
                    50,
                    parallelism -> new BurstingRateLimiter(burst1Size, 2),
                    i -> i,
                    new TransactionTrackingCommitter(commits, false),
                    new TransactionTrackingCommitter(commits, true),
                    false,
                    clusterClient);

            assertExactlyOnce(commits.get(), jobID, failAfterCommit);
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
     * Each committable is {@code <record id>@<job>.<subtask>.<attempt>.<n>}, recorded in commit
     * order with the role that committed it. The committer and the global committer must each
     * commit every record, in one transaction, and the global committer only what the committer
     * committed before. A role may commit a committable again only after the restore, as a replay
     * of a committable that Run 1 wrote (see {@link Committer} and {@link
     * SupportsPostCommitTopology}).
     */
    private static void assertExactlyOnce(
            Collection<String> commits, JobID run1, boolean expectReplay) {
        final List<String> committed = new ArrayList<>();
        final List<String> globallyCommitted = new ArrayList<>();
        final Set<String> globallyCommittedFirst = new HashSet<>();
        for (String commit : commits) {
            if (commit.startsWith(GLOBAL)) {
                final String committable = commit.substring(GLOBAL.length());
                if (!committed.contains(committable)) {
                    globallyCommittedFirst.add(committable);
                }
                globallyCommitted.add(committable);
            } else {
                committed.add(commit.substring(LOCAL.length()));
            }
        }

        final List<Integer> allRecords =
                IntStream.range(0, SOURCE_DATA.size() * 2).boxed().collect(Collectors.toList());
        assertThat(recordIds(committed.stream()))
                .as("records committed by the committer")
                .containsExactlyInAnyOrderElementsOf(allRecords);
        assertThat(recordIds(globallyCommitted.stream()))
                .as("records committed by the global committer")
                .containsExactlyInAnyOrderElementsOf(allRecords);
        assertThat(recordIds(Stream.concat(committed.stream(), globallyCommitted.stream())))
                .as("records with one transaction across both committers")
                .containsExactlyInAnyOrderElementsOf(allRecords);
        assertThat(globallyCommittedFirst)
                .as("committables the global committer committed before the committer")
                .isEmpty();

        final String run1Writer = "@" + run1 + ".";
        final Set<String> replayed = committedMoreThanOnce(committed);
        final Set<String> globallyReplayed = committedMoreThanOnce(globallyCommitted);
        assertThat(replayed)
                .as("committables the committer committed more than once")
                .allMatch(c -> c.contains(run1Writer), "written by Run 1");
        assertThat(globallyReplayed)
                .as("committables the global committer committed more than once")
                .allMatch(c -> c.contains(run1Writer), "written by Run 1");
        if (expectReplay) {
            assertThat(replayed).as("committables the committer replayed").isNotEmpty();
        }
    }

    private static List<Integer> recordIds(Stream<String> committables) {
        return committables
                .distinct()
                .map(committable -> Integer.parseInt(committable.split("@")[0]))
                .collect(Collectors.toList());
    }

    private static Set<String> committedMoreThanOnce(Collection<String> committed) {
        final Set<String> seen = new HashSet<>();
        return committed.stream().filter(c -> !seen.add(c)).collect(Collectors.toSet());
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

    /** Sends the committables to another sink, right after the committer. */
    private static class SinkWithPostCommitSink extends PostCommitTrackingSink {
        private final Sink<CommittableMessage<String>> postCommitSink;

        SinkWithPostCommitSink(
                Committer<String> committer, Sink<CommittableMessage<String>> postCommitSink) {
            super(committer, null);
            this.postCommitSink = postCommitSink;
        }

        @Override
        public void addPostCommitTopology(DataStream<CommittableMessage<String>> committables) {
            committables.sinkTo(postCommitSink);
        }
    }

    /** Records the committables it receives like a global committer. */
    private static class CommittableRecordingSink implements Sink<CommittableMessage<String>> {
        private final SharedReference<Queue<String>> commits;

        CommittableRecordingSink(SharedReference<Queue<String>> commits) {
            this.commits = commits;
        }

        @Override
        public SinkWriter<CommittableMessage<String>> createWriter(WriterInitContext context) {
            return new SinkWriter<>() {
                @Override
                public void write(CommittableMessage<String> message, Context context) {
                    if (message instanceof CommittableWithLineage) {
                        commits.get()
                                .add(
                                        GLOBAL
                                                + ((CommittableWithLineage<String>) message)
                                                        .getCommittable());
                    }
                }

                @Override
                public void flush(boolean endOfInput) {}

                @Override
                public void close() {}
            };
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
        private final SharedReference<Queue<String>> commits;
        private final String role;

        TransactionTrackingCommitter(SharedReference<Queue<String>> commits, boolean global) {
            this.commits = commits;
            this.role = global ? GLOBAL : LOCAL;
        }

        @Override
        public void commit(Collection<CommitRequest<String>> requests) {
            for (CommitRequest<String> request : requests) {
                commits.get().add(role + request.getCommittable());
            }
        }

        @Override
        public void close() {}
    }

    /**
     * Fails Run 1 (restarts are disabled) on the commit that completes Burst 1. The committer fails
     * before it records the commit, so Run 2 commits Burst 1 for the first time. The global
     * committer fails after it records the commit. No checkpoint taken after the committer
     * committed Burst 1 can complete before that, so Run 2 restores Burst 1 and replays it.
     */
    private static class FailOnceCommitter extends TransactionTrackingCommitter {
        private final boolean global;
        private final int burst1Size;
        private int seen = 0;

        FailOnceCommitter(SharedReference<Queue<String>> commits, boolean global, int burst1Size) {
            super(commits, global);
            this.global = global;
            this.burst1Size = burst1Size;
        }

        @Override
        public void commit(Collection<CommitRequest<String>> requests) {
            final boolean completesBurst1 = seen + requests.size() >= burst1Size;
            if (completesBurst1 && !global) {
                throw new RuntimeException("Planned commit exception.");
            }
            seen += requests.size();
            super.commit(requests);
            if (completesBurst1) {
                throw new RuntimeException("Planned commit exception.");
            }
        }
    }

    /**
     * Holds back every record past the first {@code records}, and counts the readers it holds back.
     * The writer is chained to the source, so by the time a reader is held back, the writer has
     * received all of its records.
     */
    private static class HoldBackRateLimiter
            implements RateLimiter<NumberSequenceSource.NumberSequenceSplit> {
        private final int records;
        private final SharedReference<AtomicInteger> heldBackReaders;
        private int acquired = 0;

        HoldBackRateLimiter(int records, SharedReference<AtomicInteger> heldBackReaders) {
            this.records = records;
            this.heldBackReaders = heldBackReaders;
        }

        @Override
        public CompletionStage<Void> acquire(int numberOfEvents) {
            acquired += numberOfEvents;
            if (acquired <= records) {
                return CompletableFuture.completedFuture(null);
            }
            if (acquired - numberOfEvents <= records) {
                heldBackReaders.get().incrementAndGet();
            }
            return new CompletableFuture<>();
        }

        @Override
        public void notifyCheckpointComplete(long checkpointId) {}
    }

    /** Holds back every record past Burst 1, so that Run 1 only writes Burst 1. */
    private static class Burst1RateLimiter
            implements RateLimiter<NumberSequenceSource.NumberSequenceSplit> {
        private final int burst1Size;
        private int acquired = 0;

        Burst1RateLimiter(int burst1Size) {
            this.burst1Size = burst1Size;
        }

        @Override
        public CompletionStage<Void> acquire(int numberOfEvents) {
            acquired += numberOfEvents;
            if (acquired > burst1Size) {
                return new CompletableFuture<>();
            }
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void notifyCheckpointComplete(long checkpointId) {}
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
