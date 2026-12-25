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

package org.apache.flink.test.scheduling;

import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.configuration.BatchExecutionOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExecutionOptions;
import org.apache.flink.configuration.HighAvailabilityOptions;
import org.apache.flink.configuration.JobManagerOptions;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.jobmaster.JobResult;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.minicluster.MiniClusterConfiguration;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.flink.streaming.api.graph.ExecutionPlan;
import org.apache.flink.streaming.api.graph.StreamGraph;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Under the adaptive batch scheduler an override of -1 keeps the parallelism the job sets for the
 * vertex, and leaves a vertex for which the job sets none to the scheduler.
 */
class ParallelismOverridesAdaptiveBatchITCase {

    private static final String MAP_UID = "adaptive-batch-map";
    private static final JobVertexID MAP_VERTEX_ID =
            ParallelismOverridesTestUtils.vertexIdOfChainHead(MAP_UID);

    private static final int PLAN_PARALLELISM = 4;

    /** The scheduler decides its minimum for this little data. */
    private static final int DECIDED_PARALLELISM = 3;

    @TempDir Path haStorage;

    @Test
    void testMinusOneKeepsTheParallelismAJobGraphSets() throws Exception {
        assertThat(runMap(streamGraph(PLAN_PARALLELISM).getJobGraph(), false))
                .isEqualTo(PLAN_PARALLELISM);
    }

    @Test
    void testMinusOneKeepsTheParallelismAStreamGraphSets() throws Exception {
        // FLINK-41865: the scheduler applies the map to a StreamGraph only with batch job recovery.
        assertThat(runMap(streamGraph(PLAN_PARALLELISM), true)).isEqualTo(PLAN_PARALLELISM);
    }

    @Test
    void testMinusOneLeavesAnUnsetParallelismOfAJobGraphToTheScheduler() throws Exception {
        assertThat(runMap(streamGraph(ExecutionConfig.PARALLELISM_DEFAULT).getJobGraph(), false))
                .isEqualTo(DECIDED_PARALLELISM);
    }

    @Test
    void testMinusOneLeavesAnUnsetParallelismOfAStreamGraphToTheScheduler() throws Exception {
        assertThat(runMap(streamGraph(ExecutionConfig.PARALLELISM_DEFAULT), true))
                .isEqualTo(DECIDED_PARALLELISM);
    }

    private int runMap(ExecutionPlan plan, boolean batchJobRecovery) throws Exception {
        final Configuration configuration = new Configuration();
        configuration.set(
                JobManagerOptions.SCHEDULER, JobManagerOptions.SchedulerType.AdaptiveBatch);
        configuration.set(RestOptions.BIND_PORT, "0");
        configuration.set(
                BatchExecutionOptions.ADAPTIVE_AUTO_PARALLELISM_MIN_PARALLELISM,
                DECIDED_PARALLELISM);
        configuration.set(BatchExecutionOptions.ADAPTIVE_AUTO_PARALLELISM_MAX_PARALLELISM, 8);
        configuration.set(
                PipelineOptions.PARALLELISM_OVERRIDES,
                Collections.singletonMap(MAP_VERTEX_ID.toHexString(), "-1"));
        if (batchJobRecovery) {
            configuration.set(BatchExecutionOptions.JOB_RECOVERY_ENABLED, true);
            configuration.set(HighAvailabilityOptions.HA_STORAGE_PATH, haStorage.toString());
        }
        try (MiniCluster miniCluster =
                new MiniCluster(
                        new MiniClusterConfiguration.Builder()
                                .setConfiguration(configuration)
                                .setNumTaskManagers(1)
                                .setNumSlotsPerTaskManager(8)
                                .build())) {
            miniCluster.start();
            final JobID jobId = miniCluster.submitJob(plan).get().getJobID();
            final JobResult result = miniCluster.requestJobResult(jobId).get();
            assertThat(result.getSerializedThrowable()).isEmpty();
            return miniCluster
                    .getArchivedExecutionGraph(jobId)
                    .get()
                    .getAllVertices()
                    .get(MAP_VERTEX_ID)
                    .getParallelism();
        }
    }

    private static StreamGraph streamGraph(int mapParallelism) {
        final Configuration configuration = new Configuration();
        configuration.set(ExecutionOptions.RUNTIME_MODE, RuntimeExecutionMode.BATCH);
        final StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment(configuration);
        env.disableOperatorChaining();
        final SingleOutputStreamOperator<Long> map =
                env.fromSequence(0, 999).setParallelism(1).rebalance().map(v -> v + 1);
        if (mapParallelism != ExecutionConfig.PARALLELISM_DEFAULT) {
            map.setParallelism(mapParallelism);
        }
        map.uid(MAP_UID).name("map").rebalance().sinkTo(new DiscardingSink<>()).setParallelism(2);
        final StreamGraph streamGraph = env.getStreamGraph();
        streamGraph.setJobId(JobID.generate());
        return streamGraph;
    }
}
