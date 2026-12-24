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

package org.apache.flink.runtime.source.coordinator;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.connector.source.SourceSplit;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.configuration.WebOptions;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.core.io.InputStatus;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.runtime.checkpoint.AbstractCheckpointStats;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.testutils.InternalMiniClusterExtension;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Checks, for every checkpoint that completes, that the splits the enumerator recorded as assigned
 * are exactly the splits the readers recorded as held.
 *
 * <p>The two views are written at different moments by different processes: the enumerator on the
 * JobManager, the readers in the tasks. A restore takes both at face value. A split that is
 * assigned in the enumerator state and held by no reader is never read again. A split that a reader
 * holds and that the enumerator state does not list as assigned is handed out a second time.
 *
 * <p>The job runs under the conditions that let the two views drift apart:
 *
 * <ul>
 *   <li>the enumerator hands out splits continuously, so every checkpoint races a hand-over;
 *   <li>the readers keep the task thread busy, so a checkpoint trigger waits in the mailbox;
 *   <li>checkpoints are aligned and several run at once;
 *   <li>savepoints are triggered from outside, and some of them fail at the trigger (their target
 *       directory cannot be created). A failed trigger reopens the event gateways of the operator
 *       coordinators.
 * </ul>
 */
class SourceSplitAssignmentCheckpointConsistencyITCase {

    private static final int PARALLELISM = 2;

    private static final long CHECKPOINT_INTERVAL_MS = 10;
    private static final int MAX_CONCURRENT_CHECKPOINTS = 4;
    private static final long SPLIT_ASSIGNMENT_PERIOD_MS = 2;
    private static final int MAX_SPLITS = 3000;
    private static final long READER_POLL_DURATION_MS = 3;
    private static final long READER_SNAPSHOT_DURATION_MS = 5;

    private static final Duration RUN_DURATION = Duration.ofSeconds(6);
    private static final Duration TIMEOUT = Duration.ofSeconds(60);
    private static final long SAVEPOINT_PERIOD_MS = 15;
    private static final int MAX_PENDING_SAVEPOINTS = 3;
    private static final int FAILING_SAVEPOINT_EVERY = 4;
    private static final int CHECKPOINT_STATS_HISTORY_SIZE = 100_000;
    private static final int MIN_COMPLETED_CHECKPOINTS = 20;

    @RegisterExtension
    private static final InternalMiniClusterExtension MINI_CLUSTER =
            new InternalMiniClusterExtension(
                    new MiniClusterResourceConfiguration.Builder()
                            .setConfiguration(clusterConfiguration())
                            .setNumberTaskManagers(1)
                            .setNumberSlotsPerTaskManager(PARALLELISM)
                            .build());

    private static Configuration clusterConfiguration() {
        final Configuration configuration = new Configuration();
        // the test compares what one execution wrote: a failure must fail the job
        configuration.set(RestartStrategyOptions.RESTART_STRATEGY, "none");
        // the statistics tell which checkpoints completed: keep all of them
        configuration.set(WebOptions.CHECKPOINTS_HISTORY_SIZE, CHECKPOINT_STATS_HISTORY_SIZE);
        return configuration;
    }

    @BeforeEach
    void resetRecordedViews() {
        Views.reset();
    }

    @Test
    void enumeratorAndReadersAgreeInEveryCompletedCheckpoint(@TempDir Path tmp) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(PARALLELISM);
        env.enableCheckpointing(CHECKPOINT_INTERVAL_MS);
        final CheckpointConfig checkpointConfig = env.getCheckpointConfig();
        checkpointConfig.setMinPauseBetweenCheckpoints(0);
        checkpointConfig.setMaxConcurrentCheckpoints(MAX_CONCURRENT_CHECKPOINTS);
        checkpointConfig.setTolerableCheckpointFailureNumber(Integer.MAX_VALUE);
        env.addOperator(
                env.fromSource(
                                new RecordingSource(),
                                WatermarkStrategy.noWatermarks(),
                                "recording-source",
                                Types.LONG)
                        .getTransformation());
        final JobGraph jobGraph = env.getStreamGraph().getJobGraph();

        final MiniCluster miniCluster = MINI_CLUSTER.getMiniCluster();
        final JobID jobId = jobGraph.getJobID();
        miniCluster.submitJob(jobGraph).get();
        final SavepointLoad savepoints = new SavepointLoad(miniCluster, jobId, tmp);
        final Set<Long> completed;
        try {
            waitUntil(() -> !Views.COMPLETED.isEmpty(), "first completed checkpoint");

            final long deadline = System.nanoTime() + RUN_DURATION.toNanos();
            while (System.nanoTime() < deadline) {
                savepoints.triggerNext();
                Thread.sleep(SAVEPOINT_PERIOD_MS);
            }
            savepoints.awaitPending();

            assertThat(miniCluster.getJobStatus(jobId).get())
                    .as("the job ran without a failure for the whole test")
                    .isEqualTo(JobStatus.RUNNING);
            completed = completedCheckpoints(miniCluster, jobId);
        } finally {
            miniCluster.cancelJob(jobId).get();
            miniCluster.requestJobResult(jobId).get();
        }

        assertThat(completed).hasSizeGreaterThanOrEqualTo(MIN_COMPLETED_CHECKPOINTS);
        assertThat(savepoints.failed).as("savepoint triggers failed").hasPositiveValue();
        assertThat(Views.describeMismatches(completed)).isEmpty();
    }

    private static void waitUntil(BooleanSupplier condition, String what)
            throws InterruptedException {
        final long deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (!condition.getAsBoolean()) {
            assertThat(System.nanoTime()).as("in time: %s", what).isLessThan(deadline);
            Thread.sleep(CHECKPOINT_INTERVAL_MS);
        }
    }

    /** The ids of the checkpoints and savepoints the checkpoint coordinator completed. */
    private static Set<Long> completedCheckpoints(MiniCluster miniCluster, JobID jobId)
            throws Exception {
        final Set<Long> completed = new TreeSet<>();
        for (AbstractCheckpointStats checkpoint :
                miniCluster
                        .getExecutionGraph(jobId)
                        .get()
                        .getCheckpointStatsSnapshot()
                        .getHistory()
                        .getCheckpoints()) {
            if (checkpoint.getStatus().isCompleted()) {
                completed.add(checkpoint.getCheckpointId());
            }
        }
        return completed;
    }

    // ------------------------------------------------------------------------
    //  load: savepoints from outside, some of them failing at the trigger
    // ------------------------------------------------------------------------

    private static final class SavepointLoad {

        private final MiniCluster miniCluster;
        private final JobID jobId;
        private final String savepointDirectory;
        private final String uncreatableSavepointDirectory;

        private final AtomicInteger pending = new AtomicInteger();
        private final AtomicInteger failed = new AtomicInteger();
        private final List<CompletableFuture<?>> triggered = new ArrayList<>();
        private int numTriggered;

        SavepointLoad(MiniCluster miniCluster, JobID jobId, Path tmp) throws IOException {
            this.miniCluster = miniCluster;
            this.jobId = jobId;
            this.savepointDirectory = tmp.resolve("savepoints").toUri().toString();
            // a directory cannot be created below a regular file
            final Path regularFile = Files.createFile(tmp.resolve("regular-file"));
            this.uncreatableSavepointDirectory = regularFile.resolve("below").toUri().toString();
        }

        void triggerNext() {
            if (pending.get() >= MAX_PENDING_SAVEPOINTS) {
                return;
            }
            final boolean failAtTrigger = ++numTriggered % FAILING_SAVEPOINT_EVERY == 0;
            pending.incrementAndGet();
            triggered.add(
                    miniCluster
                            .triggerSavepoint(
                                    jobId,
                                    failAtTrigger
                                            ? uncreatableSavepointDirectory
                                            : savepointDirectory,
                                    false,
                                    SavepointFormatType.CANONICAL)
                            .handle(
                                    (path, failure) -> {
                                        if (failure != null) {
                                            failed.incrementAndGet();
                                        }
                                        pending.decrementAndGet();
                                        return null;
                                    }));
        }

        void awaitPending() throws Exception {
            CompletableFuture.allOf(triggered.toArray(new CompletableFuture<?>[0]))
                    .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    // ------------------------------------------------------------------------
    //  what the enumerator and the readers wrote into each checkpoint
    // ------------------------------------------------------------------------

    /**
     * The views of the enumerator and of the readers, recorded per checkpoint id at the moment each
     * of them writes its state. The mini cluster runs in the JVM of the test.
     */
    private static final class Views {

        static final Map<Long, int[]> ENUMERATOR = new ConcurrentHashMap<>();
        static final Map<Long, Map<Integer, int[]>> READERS = new ConcurrentHashMap<>();

        /** The checkpoints the enumerator was told completed. */
        static final Set<Long> COMPLETED = ConcurrentHashMap.newKeySet();

        static void reset() {
            ENUMERATOR.clear();
            READERS.clear();
            COMPLETED.clear();
        }

        static List<String> describeMismatches(Set<Long> completed) {
            final List<String> mismatches = new ArrayList<>();
            for (long checkpointId : completed) {
                describeMismatch(checkpointId).ifPresent(mismatches::add);
            }
            return mismatches;
        }

        private static Optional<String> describeMismatch(long checkpointId) {
            final int[] assigned = ENUMERATOR.get(checkpointId);
            final Map<Integer, int[]> readers = READERS.get(checkpointId);
            if (assigned == null || readers == null || readers.size() != PARALLELISM) {
                return Optional.of(
                        String.format(
                                "checkpoint %d completed without the view of the enumerator or of"
                                        + " every reader (readers: %s)",
                                checkpointId, readers == null ? "none" : readers.keySet()));
            }
            final Set<Integer> assignedOnly = new TreeSet<>();
            for (int split : assigned) {
                assignedOnly.add(split);
            }
            final Set<Integer> heldOnly = new TreeSet<>();
            for (int[] held : readers.values()) {
                for (int split : held) {
                    if (!assignedOnly.remove(split)) {
                        heldOnly.add(split);
                    }
                }
            }
            if (assignedOnly.isEmpty() && heldOnly.isEmpty()) {
                return Optional.empty();
            }
            return Optional.of(
                    String.format(
                            "checkpoint %d: assigned in the enumerator state but held by no"
                                    + " reader: %s; held by a reader but not assigned in the"
                                    + " enumerator state: %s",
                            checkpointId, assignedOnly, heldOnly));
        }
    }

    // ------------------------------------------------------------------------
    //  the source under test
    // ------------------------------------------------------------------------

    private static final class RecordingSource implements Source<Long, IntSplit, int[]> {

        private static final long serialVersionUID = 1L;

        @Override
        public Boundedness getBoundedness() {
            return Boundedness.CONTINUOUS_UNBOUNDED;
        }

        @Override
        public SplitEnumerator<IntSplit, int[]> createEnumerator(
                SplitEnumeratorContext<IntSplit> context) {
            return new RecordingEnumerator(context);
        }

        @Override
        public SplitEnumerator<IntSplit, int[]> restoreEnumerator(
                SplitEnumeratorContext<IntSplit> context, int[] assigned) {
            throw new UnsupportedOperationException("The job is not expected to restart.");
        }

        @Override
        public SourceReader<Long, IntSplit> createReader(SourceReaderContext context) {
            return new RecordingReader(context.getIndexOfSubtask());
        }

        @Override
        public SimpleVersionedSerializer<IntSplit> getSplitSerializer() {
            return new IntSplitSerializer();
        }

        @Override
        public SimpleVersionedSerializer<int[]> getEnumeratorCheckpointSerializer() {
            return new IntArraySerializer();
        }
    }

    /** Hands out a new split every few milliseconds and records it as assigned. */
    private static final class RecordingEnumerator implements SplitEnumerator<IntSplit, int[]> {

        private final SplitEnumeratorContext<IntSplit> context;
        private final List<Integer> assigned = new ArrayList<>();
        private int nextSplit;

        RecordingEnumerator(SplitEnumeratorContext<IntSplit> context) {
            this.context = context;
        }

        @Override
        public void start() {
            context.callAsync(
                    () -> true,
                    (ignored, failure) -> assignNextSplit(),
                    0,
                    SPLIT_ASSIGNMENT_PERIOD_MS);
        }

        private void assignNextSplit() {
            if (nextSplit >= MAX_SPLITS
                    || context.registeredReaders().size() < context.currentParallelism()) {
                return;
            }
            final int split = nextSplit++;
            assigned.add(split);
            context.assignSplit(new IntSplit(split), split % context.currentParallelism());
        }

        @Override
        public int[] snapshotState(long checkpointId) {
            final int[] view = assigned.stream().mapToInt(Integer::intValue).toArray();
            Views.ENUMERATOR.put(checkpointId, view);
            return view;
        }

        @Override
        public void notifyCheckpointComplete(long checkpointId) {
            Views.COMPLETED.add(checkpointId);
        }

        @Override
        public void addSplitsBack(List<IntSplit> splits, int subtaskId) {
            throw new UnsupportedOperationException("The job is not expected to restart.");
        }

        @Override
        public void handleSplitRequest(int subtaskId, String requesterHostname) {}

        @Override
        public void addReader(int subtaskId) {}

        @Override
        public void close() {}
    }

    /** Holds the splits it is given, emits nothing and keeps the task thread busy. */
    private static final class RecordingReader implements SourceReader<Long, IntSplit> {

        private final int subtaskIndex;
        private final List<IntSplit> held = new ArrayList<>();

        RecordingReader(int subtaskIndex) {
            this.subtaskIndex = subtaskIndex;
        }

        @Override
        public void start() {}

        @Override
        public InputStatus pollNext(ReaderOutput<Long> output) throws InterruptedException {
            // mails that arrive meanwhile, such as a checkpoint trigger, wait in the mailbox
            Thread.sleep(READER_POLL_DURATION_MS);
            return InputStatus.MORE_AVAILABLE;
        }

        @Override
        public CompletableFuture<Void> isAvailable() {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void addSplits(List<IntSplit> splits) {
            held.addAll(splits);
        }

        @Override
        public List<IntSplit> snapshotState(long checkpointId) {
            // keeps the checkpoint open long enough for the next one to start meanwhile
            try {
                Thread.sleep(READER_SNAPSHOT_DURATION_MS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            Views.READERS
                    .computeIfAbsent(checkpointId, ignored -> new ConcurrentHashMap<>())
                    .put(subtaskIndex, held.stream().mapToInt(split -> split.id).toArray());
            return new ArrayList<>(held);
        }

        @Override
        public void notifyNoMoreSplits() {}

        @Override
        public void close() {}
    }

    private static final class IntSplit implements SourceSplit {

        private final int id;

        IntSplit(int id) {
            this.id = id;
        }

        @Override
        public String splitId() {
            return Integer.toString(id);
        }
    }

    private static final class IntSplitSerializer implements SimpleVersionedSerializer<IntSplit> {

        @Override
        public int getVersion() {
            return 1;
        }

        @Override
        public byte[] serialize(IntSplit split) {
            return ByteBuffer.allocate(Integer.BYTES).putInt(split.id).array();
        }

        @Override
        public IntSplit deserialize(int version, byte[] serialized) {
            return new IntSplit(ByteBuffer.wrap(serialized).getInt());
        }
    }

    private static final class IntArraySerializer implements SimpleVersionedSerializer<int[]> {

        @Override
        public int getVersion() {
            return 1;
        }

        @Override
        public byte[] serialize(int[] values) {
            final ByteBuffer buffer = ByteBuffer.allocate(values.length * Integer.BYTES);
            Arrays.stream(values).forEach(buffer::putInt);
            return buffer.array();
        }

        @Override
        public int[] deserialize(int version, byte[] serialized) {
            final int[] values = new int[serialized.length / Integer.BYTES];
            ByteBuffer.wrap(serialized).asIntBuffer().get(values);
            return values;
        }
    }
}
