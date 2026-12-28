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

package org.apache.flink.state.api.output;

import org.apache.flink.annotation.Internal;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.memory.ManagedMemoryUseCase;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.state.api.runtime.SavepointEnvironment;
import org.apache.flink.state.api.runtime.StateBackendManagedMemory;
import org.apache.flink.streaming.api.graph.StreamConfig;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.operators.StreamingRuntimeContext;
import org.apache.flink.streaming.runtime.streamrecord.StreamElement;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.util.ExceptionUtils;
import org.apache.flink.util.FlinkException;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;

/**
 * The runtime for a {@link BootstrapStreamTask}.
 *
 * <p>The task is executed processing the data in a particular partition instead of the pulling from
 * the network stack. After all data has been processed the runner will output the {@link
 * OperatorSubtaskState} from the snapshot of the bounded task.
 *
 * @param <IN> Type of the input to the partition
 */
@Internal
@SuppressWarnings({"rawtypes", "unchecked"})
public class BootstrapStreamTaskRunner<IN>
        extends AbstractStreamOperator<TaggedOperatorSubtaskState>
        implements OneInputStreamOperator<IN, TaggedOperatorSubtaskState>, BoundedOneInput {

    private static final long serialVersionUID = 1L;

    private final StreamConfig streamConfig;

    private final int maxParallelism;

    private transient Thread task;

    private transient BlockingQueue<StreamElement> input;

    /** The failure of the nested task thread, which must fail this operator and with it the job. */
    private transient volatile Throwable taskFailure;

    /**
     * Create a new {@link BootstrapStreamTaskRunner}.
     *
     * @param streamConfig The internal configuration for the task.
     * @param maxParallelism The max parallelism of the operator.
     */
    public BootstrapStreamTaskRunner(StreamConfig streamConfig, int maxParallelism) {
        this.streamConfig = streamConfig;
        this.maxParallelism = maxParallelism;
    }

    @Override
    public void open() throws Exception {
        this.input = new ArrayBlockingQueue<>(16);

        SavepointEnvironment env =
                new SavepointEnvironment.Builder(
                                getRuntimeContext(), getExecutionConfig(), maxParallelism)
                        .setConfiguration(getNestedTaskConfiguration())
                        .build();

        this.task =
                new Thread(
                        () -> {
                            BootstrapStreamTask boundedStreamTask;
                            try {
                                boundedStreamTask = new BootstrapStreamTask(env, input, output);
                            } catch (Throwable t) {
                                taskFailure =
                                        new RuntimeException(
                                                "Failed to construct bootstrap stream task", t);
                                failContainingTask(taskFailure);
                                // The failure is recorded first, so the operator thread fails the
                                // task with it either way. The rethrow only reaches the uncaught
                                // exception handler of the process, which decides whether the JVM
                                // goes down (cluster.uncaught-exception-handling).
                                ExceptionUtils.rethrowIfFatalError(t);
                                return;
                            }

                            Throwable error = null;
                            try {
                                boundedStreamTask.invoke();
                            } catch (Throwable t) {
                                error = t;
                                taskFailure = t;
                                failContainingTask(t);
                            }

                            try {
                                boundedStreamTask.cleanUp(error);
                            } catch (Throwable t) {
                                if (taskFailure == null) {
                                    taskFailure = new RuntimeException("Failed to cleanup task", t);
                                    failContainingTask(taskFailure);
                                } else {
                                    taskFailure.addSuppressed(t);
                                }
                                ExceptionUtils.rethrowIfFatalError(t);
                            }

                            if (error != null) {
                                ExceptionUtils.rethrowIfFatalError(error);
                            }
                        });
        this.task.setName(
                streamConfig.getOperatorName()
                        + "-bootstrap-thread-"
                        + getRuntimeContext().getTaskInfo().getIndexOfThisSubtask());
        this.task.start();
    }

    /**
     * The configuration of the nested task, in which the keyed state backend requests the fraction
     * of the managed memory this runner is assigned instead of all managed memory of the slot. A
     * nested operator without keyed state creates no keyed state backend, so it requests no managed
     * memory.
     */
    private Configuration getNestedTaskConfiguration() {
        final Configuration nestedConfiguration =
                new Configuration(streamConfig.getConfiguration());
        final StreamConfig nestedConfig = new StreamConfig(nestedConfiguration);
        final StreamingRuntimeContext context = getRuntimeContext();

        final boolean stateBackendUsesManagedMemory =
                StateBackendManagedMemory.usesManagedMemory(
                        nestedConfiguration,
                        nestedConfig.getStateBackend(context.getUserCodeClassLoader()),
                        context.getUserCodeClassLoader());
        final boolean keyed =
                nestedConfig.getStateKeySerializer(context.getUserCodeClassLoader()) != null;
        if (stateBackendUsesManagedMemory && keyed) {
            nestedConfig.setManagedMemoryFractionOperatorOfUseCase(
                    ManagedMemoryUseCase.STATE_BACKEND,
                    StateBackendManagedMemory.getAssignedFraction(
                            context, "the state bootstrap task"));
        }
        return nestedConfiguration;
    }

    @Override
    public void processElement(StreamRecord<IN> element) throws Exception {
        // A plain put is enough: a failure of the nested task thread fails and cancels this task,
        // which interrupts a put that waits on the full queue.
        input.put(element);
    }

    @Override
    public void endInput() throws Exception {
        input.put(EndOfDataMarker.INSTANCE);
        task.join();
        failIfTaskFailed();
    }

    /**
     * Fails the task of this operator from the nested task thread, so a producer blocked on the
     * full queue is released instead of waiting for a consumer that is gone.
     */
    private void failContainingTask(Throwable failure) {
        getContainingTask().handleAsyncException("The nested bootstrap task failed", failure);
    }

    private void failIfTaskFailed() throws FlinkException {
        final Throwable failure = taskFailure;
        if (failure != null) {
            throw new FlinkException("The nested bootstrap task failed", failure);
        }
    }
}
