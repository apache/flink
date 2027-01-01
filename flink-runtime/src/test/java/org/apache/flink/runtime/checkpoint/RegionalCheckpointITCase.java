/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.runtime.checkpoint;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.RegionalCheckpointInfo;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.source.lib.NumberSequenceSource;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.SavepointRestoreSettings;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.state.CheckpointStreamFactory;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.runtime.testutils.InternalMiniClusterExtension;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.operators.OperatorSnapshotFutures;
import org.apache.flink.streaming.api.operators.StreamMap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.FutureTask;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

/** Exercises the checkpoint RPCs, source coordinator and recovery from externalized metadata. */
class RegionalCheckpointITCase {
    @RegisterExtension
    static final InternalMiniClusterExtension CLUSTER =
            new InternalMiniClusterExtension(
                    new MiniClusterResourceConfiguration.Builder()
                            .setNumberTaskManagers(1)
                            .setNumberSlotsPerTaskManager(2)
                            .build());

    private static final AtomicBoolean FAIL_NEXT = new AtomicBoolean();
    private static final BlockingQueue<String> EVENTS = new LinkedBlockingQueue<>();
    private static final BlockingQueue<RegionalCheckpointInfo> NOTIFICATIONS =
            new LinkedBlockingQueue<>();

    @Test
    @Timeout(120)
    void restoresEachForwardPartitionAtItsOwnCheckpoint(@TempDir Path directory) throws Exception {
        MiniCluster cluster = CLUSTER.getMiniCluster();
        JobGraph job = createJob(directory);
        FAIL_NEXT.set(false);
        EVENTS.clear();
        NOTIFICATIONS.clear();
        cluster.submitJob(job).get();
        String path;
        try {
            assertEvents("started 0", "started 1");
            cluster.triggerCheckpoint(job.getJobID()).get();
            assertEvents("global 0 1", "global 1 1");
            FAIL_NEXT.set(true);
            path = cluster.triggerCheckpoint(job.getJobID()).get();
            assertEvents("fallback 0 2 1", "regional 1 2");
            RegionalCheckpointInfo info = NOTIFICATIONS.poll(30, TimeUnit.SECONDS);
            assertThat(info).isNotNull();
            Set<String> fallback = info.getFallbackCheckpointSubtasks().get(1L);
            assertThat(fallback).hasSize(2);
            job.getVertices()
                    .forEach(
                            vertex ->
                                    assertThat(fallback)
                                            .contains(
                                                    vertex.getOperatorIDs()
                                                                    .get(0)
                                                                    .getGeneratedOperatorID()
                                                                    .toHexString()
                                                            + "#0"));
        } finally {
            cluster.cancelJob(job.getJobID()).get();
            cluster.requestJobResult(job.getJobID()).get();
        }
        JobGraph restored = createJob(directory);
        restored.setSavepointRestoreSettings(SavepointRestoreSettings.forPath(path));
        cluster.submitJob(restored).get();
        try {
            assertEvents("restored 0 1 gap 0", "restored 1 2 gap 0");
        } finally {
            cluster.cancelJob(restored.getJobID()).get();
            cluster.requestJobResult(restored.getJobID()).get();
        }
    }

    private static JobGraph createJob(Path directory) throws Exception {
        Configuration config = new Configuration();
        config.set(CheckpointingOptions.REGIONAL_CHECKPOINT_ENABLED, true);
        config.set(CheckpointingOptions.MIN_PAUSE_BETWEEN_CHECKPOINTS, Duration.ofMinutes(5));
        config.set(CheckpointingOptions.REGIONAL_CHECKPOINT_MAX_FAILURE_RATIO, 0.5);
        // Exercise cross-directory file handles even when each partition has only a few bytes.
        config.set(CheckpointingOptions.FS_SMALL_FILE_THRESHOLD, MemorySize.ZERO);
        config.set(CheckpointingOptions.CHECKPOINT_STORAGE, "filesystem");
        config.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY, directory.toUri().toString());
        config.set(
                CheckpointingOptions.EXTERNALIZED_CHECKPOINT_RETENTION,
                ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
        config.set(RestartStrategyOptions.RESTART_STRATEGY, "none");
        try (StreamExecutionEnvironment env = new StreamExecutionEnvironment(config)) {
            env.setParallelism(2);
            env.disableOperatorChaining();
            env.enableCheckpointing(TimeUnit.HOURS.toMillis(1));
            env.fromSource(
                            new NumberSequenceSource(0, Long.MAX_VALUE - 1),
                            WatermarkStrategy.noWatermarks(),
                            "numbers")
                    .uid("numbers")
                    .forward()
                    .transform("observe", Types.LONG, new DecliningMap())
                    .uid("observe");
            return env.getStreamGraph().getJobGraph();
        }
    }

    private static void assertEvents(String first, String second) throws Exception {
        assertThat(
                        Arrays.asList(
                                EVENTS.poll(30, TimeUnit.SECONDS),
                                EVENTS.poll(30, TimeUnit.SECONDS)))
                .containsExactlyInAnyOrder(first, second);
    }

    private static class DecliningMap extends StreamMap<Long, Long> {
        private static final long serialVersionUID = 1L;

        DecliningMap() {
            super(new ObservingFunction());
        }

        @Override
        public OperatorSnapshotFutures snapshotState(
                long id, long timestamp, CheckpointOptions options, CheckpointStreamFactory factory)
                throws Exception {
            OperatorSnapshotFutures futures = super.snapshotState(id, timestamp, options, factory);
            if (getRuntimeContext().getTaskInfo().getIndexOfThisSubtask() == 0
                    && FAIL_NEXT.compareAndSet(true, false)) {
                // A failure in the async snapshot declines the checkpoint without failing the task.
                futures.setOperatorStateRawFuture(
                        new FutureTask<>(
                                () -> {
                                    throw new IOException("Injected asynchronous snapshot failure");
                                }));
            }
            return futures;
        }
    }

    private static class ObservingFunction extends RichMapFunction<Long, Long>
            implements CheckpointedFunction, CheckpointListener {
        private static final long serialVersionUID = 1L;
        private transient ListState<Long> markers;
        private long checkpoint;
        private long previous;
        private boolean started;

        @Override
        public Long map(Long number) {
            if (!started) {
                started = true;
                EVENTS.add(
                        checkpoint == 0
                                ? "started " + index()
                                : "restored "
                                        + index()
                                        + " "
                                        + checkpoint
                                        + " gap "
                                        + (number - previous - 1));
            }
            previous = number;
            return number;
        }

        @Override
        public void initializeState(FunctionInitializationContext context) throws Exception {
            markers =
                    context.getOperatorStateStore()
                            .getListState(new ListStateDescriptor<>("markers", Types.LONG));
            if (context.isRestored()) {
                Iterator<Long> values = markers.get().iterator();
                checkpoint = values.next();
                previous = values.next();
            }
        }

        @Override
        public void snapshotState(FunctionSnapshotContext context) throws Exception {
            markers.update(List.of(context.getCheckpointId(), previous));
        }

        @Override
        public void notifyCheckpointComplete(long id) {
            EVENTS.add("legacy " + index() + " " + id);
        }

        @Override
        public void notifyRegionalCheckpointComplete(long id, RegionalCheckpointInfo info) {
            if (!info.isGlobalCheckpoint()) {
                NOTIFICATIONS.add(info);
            }
            EVENTS.add((info.isGlobalCheckpoint() ? "global " : "regional ") + index() + " " + id);
        }

        @Override
        public void notifyRegionalCheckpointFallback(long id, long fallbackId) {
            EVENTS.add("fallback " + index() + " " + id + " " + fallbackId);
        }

        private int index() {
            return getRuntimeContext().getTaskInfo().getIndexOfThisSubtask();
        }
    }
}
