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
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.client.program.ClusterClient;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.configuration.JobManagerOptions;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.configuration.StateBackendOptions;
import org.apache.flink.configuration.StateChangelogOptions;
import org.apache.flink.core.execution.RecoveryClaimMode;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.runtime.checkpoint.metadata.CheckpointMetadata;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.SavepointRestoreSettings;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.operators.testutils.ExpectedTestException;
import org.apache.flink.runtime.scheduler.stopwithsavepoint.StopWithSavepointStoppingException;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.runtime.state.IncrementalKeyedStateHandle.HandleAndLocalPath;
import org.apache.flink.runtime.state.IncrementalRemoteKeyedStateHandle;
import org.apache.flink.runtime.state.filesystem.FileStateHandle;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.state.rocksdb.RocksDBOptions;
import org.apache.flink.state.rocksdb.RocksDBOptionsFactory;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.flink.test.junit5.InjectClusterClient;
import org.apache.flink.test.junit5.InjectMiniCluster;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.flink.util.ExceptionUtils;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.DBOptions;

import java.io.File;
import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;

import static org.apache.flink.runtime.testutils.CommonTestUtils.waitForAllTaskRunning;
import static org.apache.flink.runtime.testutils.CommonTestUtils.waitUntilCondition;
import static org.apache.flink.test.util.TestUtils.loadCheckpointMetadata;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Verifies that a job can recover from an incremental final savepoint, which is a native savepoint
 * that stops the job and reuses the files of earlier checkpoints (see {@link
 * CheckpointingOptions#INCREMENTAL_FINAL_SAVEPOINT}).
 *
 * <p>The scheduler is a setting of the cluster, so a subclass for each scheduler has the cluster.
 */
abstract class IncrementalFinalSavepointITCaseBase {

    private static final int PARALLELISM = 2;
    private static final int NUM_KEYS = 128;

    @TempDir private Path checkpointsDir;
    @TempDir private Path savepointsDir;

    @ParameterizedTest
    @EnumSource(RecoveryClaimMode.class)
    void testRecoverFromIncrementalFinalSavepoint(
            RecoveryClaimMode recoveryClaimMode,
            @InjectClusterClient ClusterClient<?> client,
            @InjectMiniCluster MiniCluster miniCluster)
            throws Exception {
        final Configuration config = createConfiguration();

        final JobGraph initialJob = createJobGraph(config);
        final List<String> lastCheckpointFiles =
                submitAndCheckpoint(client, miniCluster, initialJob);
        final String savepointPath = stopWithSavepoint(client, miniCluster, initialJob);
        final List<String> savepointFiles =
                assertSavepointReusesCheckpointFiles(savepointPath, lastCheckpointFiles);

        final JobGraph restoredJob =
                restore(client, miniCluster, config, savepointPath, recoveryClaimMode);
        final String checkpointPath = miniCluster.triggerCheckpoint(restoredJob.getJobID()).get();
        client.cancel(restoredJob.getJobID()).get();
        miniCluster.requestJobResult(restoredJob.getJobID()).get();

        final List<String> checkpointFiles = sharedStateFilePaths(checkpointPath);
        assertThat(checkpointFiles).isNotEmpty();
        if (recoveryClaimMode == RecoveryClaimMode.NO_CLAIM) {
            // The first checkpoint is a full one, so the restored job does not depend on the
            // savepoint.
            final String restoredJobPrefix = jobCheckpointsPrefix(restoredJob.getJobID());
            assertThat(checkpointFiles)
                    .allSatisfy(path -> assertThat(path).startsWith(restoredJobPrefix));
        } else {
            // The restored job continues to use all files of the savepoint.
            assertThat(checkpointFiles).containsAll(savepointFiles);
        }
        if (recoveryClaimMode != RecoveryClaimMode.CLAIM) {
            // The restored job does not own the savepoint, so the savepoint stays complete.
            assertThat(savepointFiles)
                    .allSatisfy(path -> assertThat(new File(URI.create(path))).exists());
        }
    }

    /**
     * A task fails when the savepoint is complete, so the job does not stop cleanly. The failure
     * reports the savepoint to the caller, so the savepoint must stay restorable.
     */
    @Test
    void testIncrementalFinalSavepointIsRestorableAfterDirtyStop(
            @InjectClusterClient ClusterClient<?> client,
            @InjectMiniCluster MiniCluster miniCluster)
            throws Exception {
        final Configuration config = createConfiguration();
        // The job must go to FAILED although its restart strategy permits a restart: after a
        // restart, later checkpoints could discard the files of the savepoint.
        config.set(RestartStrategyOptions.RESTART_STRATEGY, "fixed-delay");
        config.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS, 3);
        config.set(
                RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_DELAY, Duration.ofMillis(10));
        try {
            final JobGraph initialJob = createJobGraph(config);
            final List<String> lastCheckpointFiles =
                    submitAndCheckpoint(client, miniCluster, initialJob);
            StatefulCounter.failOnCheckpointComplete = true;
            final CompletableFuture<String> stopFuture =
                    client.stopWithSavepoint(
                            initialJob.getJobID(),
                            false,
                            savepointsDir.toUri().toString(),
                            SavepointFormatType.NATIVE);
            final Optional<StopWithSavepointStoppingException> stopFailure =
                    ExceptionUtils.findThrowable(
                            catchThrowable(stopFuture::get),
                            StopWithSavepointStoppingException.class);
            assertThat(stopFailure).isPresent();
            final String savepointPath = stopFailure.get().getSavepointPath();
            miniCluster.requestJobResult(initialJob.getJobID()).get();
            assertThat(client.getJobStatus(initialJob.getJobID()).get())
                    .isEqualTo(JobStatus.FAILED);
            StatefulCounter.failOnCheckpointComplete = false;

            assertSavepointReusesCheckpointFiles(savepointPath, lastCheckpointFiles);

            final JobGraph restoredJob =
                    restore(client, miniCluster, config, savepointPath, RecoveryClaimMode.CLAIM);
            miniCluster.triggerCheckpoint(restoredJob.getJobID()).get();
            client.cancel(restoredJob.getJobID()).get();
            miniCluster.requestJobResult(restoredJob.getJobID()).get();
        } finally {
            StatefulCounter.failOnCheckpointComplete = false;
        }
    }

    /**
     * The option is only in the cluster configuration. The JobManager and the TaskManagers must
     * still agree on it: the tasks send placeholders for the reused files, and the JobManager must
     * resolve them.
     */
    @Test
    void testEnableIncrementalFinalSavepointFromClusterConfiguration(
            @InjectClusterClient ClusterClient<?> client,
            @InjectMiniCluster MiniCluster miniCluster)
            throws Exception {
        final Configuration config = createConfiguration();
        config.removeConfig(CheckpointingOptions.INCREMENTAL_FINAL_SAVEPOINT);

        final JobGraph job = createJobGraph(config);
        final List<String> lastCheckpointFiles = submitAndCheckpoint(client, miniCluster, job);
        final String savepointPath = stopWithSavepoint(client, miniCluster, job);

        assertSavepointReusesCheckpointFiles(savepointPath, lastCheckpointFiles);
    }

    /**
     * A job that has the option off can restore from an incremental final savepoint. The final
     * savepoint of that job is then a self-contained one.
     */
    @ParameterizedTest
    @EnumSource(
            value = RecoveryClaimMode.class,
            names = {"CLAIM", "NO_CLAIM"})
    void testRecoverFromIncrementalFinalSavepointWithOptionDisabled(
            RecoveryClaimMode recoveryClaimMode,
            @InjectClusterClient ClusterClient<?> client,
            @InjectMiniCluster MiniCluster miniCluster)
            throws Exception {
        final Configuration config = createConfiguration();

        final JobGraph initialJob = createJobGraph(config);
        final List<String> lastCheckpointFiles =
                submitAndCheckpoint(client, miniCluster, initialJob);
        final String savepointPath = stopWithSavepoint(client, miniCluster, initialJob);
        assertSavepointReusesCheckpointFiles(savepointPath, lastCheckpointFiles);

        final Configuration disabledConfig = new Configuration(config);
        disabledConfig.set(CheckpointingOptions.INCREMENTAL_FINAL_SAVEPOINT, false);
        final JobGraph restoredJob =
                restore(client, miniCluster, disabledConfig, savepointPath, recoveryClaimMode);
        miniCluster.triggerCheckpoint(restoredJob.getJobID()).get();
        final String fullSavepointPath = stopWithSavepoint(client, miniCluster, restoredJob);

        final String fullSavepointPrefix =
                new org.apache.flink.core.fs.Path(fullSavepointPath) + "/";
        assertThat(sharedStateFilePaths(fullSavepointPath))
                .isNotEmpty()
                .allSatisfy(
                        path -> {
                            assertThat(path).startsWith(fullSavepointPrefix);
                            assertThat(new File(URI.create(path))).exists();
                        });
    }

    /**
     * The cluster for the tests of a subclass. The configuration of the cluster has the option, so
     * a job gets it also when the configuration of the job does not have it.
     */
    static MiniClusterExtension createMiniClusterExtension(
            JobManagerOptions.SchedulerType schedulerType) {
        final Configuration config = new Configuration();
        config.set(JobManagerOptions.SCHEDULER, schedulerType);
        config.set(CheckpointingOptions.INCREMENTAL_FINAL_SAVEPOINT, true);
        return new MiniClusterExtension(
                new MiniClusterResourceConfiguration.Builder()
                        .setConfiguration(config)
                        .setNumberTaskManagers(1)
                        .setNumberSlotsPerTaskManager(PARALLELISM)
                        .build());
    }

    /** The configuration of a job. The directories are different for each test. */
    private Configuration createConfiguration() {
        final Configuration config = new Configuration();
        config.set(StateBackendOptions.STATE_BACKEND, "rocksdb");
        config.set(CheckpointingOptions.INCREMENTAL_CHECKPOINTS, true);
        config.set(CheckpointingOptions.INCREMENTAL_FINAL_SAVEPOINT, true);
        config.set(StateChangelogOptions.ENABLE_STATE_CHANGE_LOG, false);
        config.set(CheckpointingOptions.FILE_MERGING_ENABLED, false);
        // Without compaction, the files of the checkpoint are still in use at the savepoint.
        config.set(
                RocksDBOptions.OPTIONS_FACTORY,
                DisableAutoCompactionOptionsFactory.class.getName());
        config.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY, checkpointsDir.toUri().toString());
        config.set(
                CheckpointingOptions.EXTERNALIZED_CHECKPOINT_RETENTION,
                ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
        // Keep every state file a real file so the assertions see actual paths.
        config.set(CheckpointingOptions.FS_SMALL_FILE_THRESHOLD, MemorySize.ZERO);
        // Fail fast on a broken restore instead of looping through restarts.
        config.set(RestartStrategyOptions.RESTART_STRATEGY, "none");
        return config;
    }

    /** Stops the job with a native savepoint and returns the path of the savepoint. */
    private String stopWithSavepoint(ClusterClient<?> client, MiniCluster miniCluster, JobGraph job)
            throws Exception {
        final String savepointPath =
                client.stopWithSavepoint(
                                job.getJobID(),
                                false,
                                savepointsDir.toUri().toString(),
                                SavepointFormatType.NATIVE)
                        .get();
        miniCluster.requestJobResult(job.getJobID()).get();
        return savepointPath;
    }

    /** Starts a job from the savepoint and waits until all its tasks run. */
    private static JobGraph restore(
            ClusterClient<?> client,
            MiniCluster miniCluster,
            Configuration config,
            String savepointPath,
            RecoveryClaimMode recoveryClaimMode)
            throws Exception {
        final JobGraph job = createJobGraph(config);
        job.setSavepointRestoreSettings(
                SavepointRestoreSettings.forPath(savepointPath, false, recoveryClaimMode));
        client.submitJob(job).get();
        waitForAllTaskRunning(miniCluster, job.getJobID(), false);
        return job;
    }

    /**
     * Submits the job and returns the files of its last checkpoint. A checkpoint that races ahead
     * of the first records has no files, so this takes checkpoints until one has files that the
     * savepoint can reuse.
     */
    private static List<String> submitAndCheckpoint(
            ClusterClient<?> client, MiniCluster miniCluster, JobGraph job) throws Exception {
        client.submitJob(job).get();
        waitForAllTaskRunning(miniCluster, job.getJobID(), false);
        final List<String> lastCheckpointFiles = new ArrayList<>();
        waitUntilCondition(
                () ->
                        lastCheckpointFiles.addAll(
                                sharedStateFilePaths(
                                        miniCluster.triggerCheckpoint(job.getJobID()).get())));
        return lastCheckpointFiles;
    }

    /**
     * Without compaction, the savepoint reuses all files of the last checkpoint and adds only new
     * files, in its own directory. The job is done, but all these files must stay.
     *
     * @return the files of the savepoint
     */
    private static List<String> assertSavepointReusesCheckpointFiles(
            String savepointPath, List<String> lastCheckpointFiles) throws Exception {
        final String savepointPrefix = new org.apache.flink.core.fs.Path(savepointPath) + "/";
        final List<String> savepointFiles = sharedStateFilePaths(savepointPath);
        assertThat(savepointFiles)
                .containsAll(lastCheckpointFiles)
                .allSatisfy(path -> assertThat(new File(URI.create(path))).exists());
        assertThat(savepointFiles)
                .filteredOn(path -> !lastCheckpointFiles.contains(path))
                .allSatisfy(path -> assertThat(path).startsWith(savepointPrefix));
        return savepointFiles;
    }

    /** The prefix of all checkpoint files of the given job. */
    private String jobCheckpointsPrefix(JobID jobId) {
        return new org.apache.flink.core.fs.Path(
                        new org.apache.flink.core.fs.Path(checkpointsDir.toUri()),
                        jobId.toHexString())
                + "/";
    }

    /** All absolute file paths referenced by the keyed shared state of the snapshot. */
    private static List<String> sharedStateFilePaths(String snapshotPath) throws Exception {
        final CheckpointMetadata metadata = loadCheckpointMetadata(snapshotPath);
        return metadata.getOperatorStates().stream()
                .flatMap(operatorState -> operatorState.getStates().stream())
                .flatMap(subtaskState -> subtaskState.getManagedKeyedState().stream())
                .filter(IncrementalRemoteKeyedStateHandle.class::isInstance)
                .map(IncrementalRemoteKeyedStateHandle.class::cast)
                .flatMap(handle -> handle.getSharedState().stream())
                .map(HandleAndLocalPath::getHandle)
                .filter(FileStateHandle.class::isInstance)
                .map(handle -> ((FileStateHandle) handle).getFilePath().toString())
                .collect(Collectors.toList());
    }

    private static JobGraph createJobGraph(Configuration config) {
        final StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment(config);
        env.setParallelism(PARALLELISM);

        // The throttle is chained to the source, so barriers never queue behind a record backlog.
        // Not the full Long range: splitting that overflows in NumberSequenceIterator#split.
        env.fromSequence(0, Long.MAX_VALUE - 1)
                .map(new Throttler())
                .keyBy(value -> Math.floorMod(value, NUM_KEYS))
                .map(new StatefulCounter())
                .uid("stateful-counter")
                .sinkTo(new DiscardingSink<>());

        return env.getStreamGraph().getJobGraph();
    }

    /** Paces the source so checkpoint barriers do not queue behind a large record backlog. */
    private static final class Throttler implements MapFunction<Long, Long> {

        private static final long THROTTLE_MILLIS = 1;

        @Override
        public Long map(Long value) throws Exception {
            Thread.sleep(THROTTLE_MILLIS);
            return value;
        }
    }

    /** Gives the job keyed RocksDB state, without it there would be no files to share. */
    private static final class StatefulCounter extends RichMapFunction<Long, Long>
            implements CheckpointedFunction, CheckpointListener {

        /**
         * Makes the tasks fail when the next checkpoint or savepoint that they take is complete.
         */
        private static volatile boolean failOnCheckpointComplete;

        private static final long NO_CHECKPOINT = -1L;

        /**
         * The checkpoint whose completion makes this task fail. A late completion notification of
         * an earlier checkpoint must not make the task fail.
         */
        private long checkpointToFailOn = NO_CHECKPOINT;

        private ValueState<Long> counter;

        @Override
        public void open(OpenContext openContext) throws Exception {
            counter =
                    getRuntimeContext()
                            .getState(
                                    new ValueStateDescriptor<>(
                                            "counter", BasicTypeInfo.LONG_TYPE_INFO));
        }

        @Override
        public Long map(Long value) throws Exception {
            long next = Optional.ofNullable(counter.value()).orElse(0L) + value;
            counter.update(next);
            return next;
        }

        @Override
        public void snapshotState(FunctionSnapshotContext context) {
            if (failOnCheckpointComplete) {
                checkpointToFailOn = context.getCheckpointId();
            }
        }

        @Override
        public void initializeState(FunctionInitializationContext context) {}

        @Override
        public void notifyCheckpointComplete(long checkpointId) {
            if (checkpointId == checkpointToFailOn) {
                throw new ExpectedTestException();
            }
        }
    }

    /**
     * Disables RocksDB auto-compaction. Referenced by class name through {@link
     * RocksDBOptions#OPTIONS_FACTORY}, so it must stay public with a no-arg constructor.
     */
    public static final class DisableAutoCompactionOptionsFactory implements RocksDBOptionsFactory {

        private static final long serialVersionUID = 1L;

        @Override
        public DBOptions createDBOptions(
                DBOptions currentOptions, Collection<AutoCloseable> handlesToClose) {
            return currentOptions;
        }

        @Override
        public ColumnFamilyOptions createColumnOptions(
                ColumnFamilyOptions currentOptions, Collection<AutoCloseable> handlesToClose) {
            return currentOptions.setDisableAutoCompactions(true);
        }
    }
}
