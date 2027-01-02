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

package org.apache.flink.table.planner.plan.nodes.exec.stream;

import org.apache.flink.FlinkVersion;
import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.streaming.api.transformations.PartitionTransformation;
import org.apache.flink.streaming.api.transformations.UnionTransformation;
import org.apache.flink.streaming.runtime.partitioner.GlobalPartitioner;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.planner.delegation.PlannerBase;
import org.apache.flink.table.planner.plan.nodes.exec.ExecEdge;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNode;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeConfig;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeContext;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeMetadata;
import org.apache.flink.table.planner.plan.nodes.exec.InputProperty;
import org.apache.flink.table.planner.plan.nodes.exec.common.CommonExecUnion;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.RowKind;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonInclude;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonProperty;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.List;

import static org.apache.flink.util.Preconditions.checkArgument;

/**
 * Stream {@link ExecNode} that is not a physical node and just union the inputs' records into one
 * node.
 */
// Version 1: Initial version without input changelog modes.
@ExecNodeMetadata(
        name = "stream-exec-union",
        version = 1,
        minPlanVersion = FlinkVersion.v1_15,
        minStateVersion = FlinkVersion.v1_15)
// Version 2: Persists input changelog modes for routing inputs with different parallelism.
@ExecNodeMetadata(
        name = "stream-exec-union",
        version = 2,
        minPlanVersion = FlinkVersion.v2_5,
        minStateVersion = FlinkVersion.v1_15)
public class StreamExecUnion extends CommonExecUnion implements StreamExecNode<RowData> {

    private static final String FIELD_NAME_INPUT_CHANGELOG_MODES = "inputChangelogModes";

    @Nullable
    @JsonProperty(FIELD_NAME_INPUT_CHANGELOG_MODES)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private final List<ChangelogMode> inputChangelogModes;

    public StreamExecUnion(
            ReadableConfig tableConfig,
            List<InputProperty> inputProperties,
            List<ChangelogMode> inputChangelogModes,
            RowType outputType,
            String description) {
        this(
                ExecNodeContext.newNodeId(),
                ExecNodeContext.newContext(StreamExecUnion.class),
                ExecNodeContext.newPersistedConfig(StreamExecUnion.class, tableConfig),
                inputProperties,
                inputChangelogModes,
                outputType,
                description);
    }

    @JsonCreator
    public StreamExecUnion(
            @JsonProperty(FIELD_NAME_ID) int id,
            @JsonProperty(FIELD_NAME_TYPE) ExecNodeContext context,
            @JsonProperty(FIELD_NAME_CONFIGURATION) ReadableConfig persistedConfig,
            @JsonProperty(FIELD_NAME_INPUT_PROPERTIES) List<InputProperty> inputProperties,
            @Nullable @JsonProperty(FIELD_NAME_INPUT_CHANGELOG_MODES)
                    List<ChangelogMode> inputChangelogModes,
            @JsonProperty(FIELD_NAME_OUTPUT_TYPE) RowType outputType,
            @JsonProperty(FIELD_NAME_DESCRIPTION) String description) {
        super(id, context, persistedConfig, inputProperties, outputType, description);
        checkArgument(
                getVersion() == 1 || inputChangelogModes != null,
                "Input changelog modes are required for stream-exec-union_2.");
        checkArgument(
                inputChangelogModes == null || inputChangelogModes.size() == inputProperties.size(),
                "The number of input changelog modes must match the number of UNION inputs.");
        this.inputChangelogModes = inputChangelogModes;
    }

    @Override
    protected Transformation<RowData> translateToPlanInternal(
            PlannerBase planner, ExecNodeConfig config) {
        final List<Transformation<RowData>> inputTransforms = new ArrayList<>();
        for (ExecEdge inputEdge : getInputEdges()) {
            inputTransforms.add((Transformation<RowData>) inputEdge.translateToPlan(planner));
        }
        final int defaultParallelism = planner.getExecEnv().getConfig().getParallelism();
        final int unionParallelism =
                effectiveParallelism(inputTransforms.get(0).getParallelism(), defaultParallelism);
        final List<Transformation<RowData>> routedInputs = new ArrayList<>(inputTransforms.size());
        for (int index = 0; index < inputTransforms.size(); index++) {
            final Transformation<RowData> input = inputTransforms.get(index);
            final int inputParallelism =
                    effectiveParallelism(input.getParallelism(), defaultParallelism);
            if (inputChangelogModes != null
                    && unionParallelism > 1
                    && inputParallelism != unionParallelism
                    && !inputChangelogModes.get(index).containsOnly(RowKind.INSERT)) {
                // A changing row must reach the same downstream subtask for each update.
                routedInputs.add(new PartitionTransformation<>(input, new GlobalPartitioner<>()));
            } else {
                routedInputs.add(input);
            }
        }
        return new UnionTransformation<>(routedInputs);
    }

    @Override
    protected boolean hasSingletonExchangeInput(Transformation<?> transformation) {
        // The union does not create a StreamNode. A GLOBAL edge on one input does not require
        // the other inputs to run with parallelism one.
        return false;
    }

    private static int effectiveParallelism(int parallelism, int defaultParallelism) {
        return parallelism == ExecutionConfig.PARALLELISM_DEFAULT
                ? defaultParallelism
                : parallelism;
    }
}
