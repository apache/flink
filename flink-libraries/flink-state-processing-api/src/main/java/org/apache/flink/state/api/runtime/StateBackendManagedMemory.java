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

package org.apache.flink.state.api.runtime;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExecutionOptions;
import org.apache.flink.configuration.IllegalConfigurationException;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.core.memory.ManagedMemoryUseCase;
import org.apache.flink.runtime.state.StateBackend;
import org.apache.flink.runtime.state.StateBackendLoader;
import org.apache.flink.streaming.api.operators.StreamingRuntimeContext;
import org.apache.flink.util.DynamicCodeLoadingException;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.Optional;

import static org.apache.flink.util.Preconditions.checkState;

/**
 * Shares the managed memory of a slot between the state reader or writer and the other operators.
 *
 * <p>An operator that needs managed memory declares a use case when the job graph is generated:
 * {@link ManagedMemoryUseCase#OPERATOR} with a weight, or {@link
 * ManagedMemoryUseCase#STATE_BACKEND} for the state backends of the slot. The job graph generator
 * splits the managed memory of the slot between the declared use cases and operators and records
 * the fraction of each operator, which the operator has to request instead of all managed memory.
 *
 * <p>All RocksDB instances of a slot that use managed memory share one block of it, which the first
 * instance allocates with its own fraction and the others join. The reader or writer therefore
 * declares the use case of the block its state backend ends up in: {@code STATE_BACKEND} if the job
 * keeps its own keyed state in the same kind of state backend, so that the block is planned once
 * for all of them, and an {@code OPERATOR} weight for a block of its own otherwise.
 */
@Internal
public final class StateBackendManagedMemory {

    /**
     * The managed memory weight of the reader or writer, in mebibytes like the weights of the other
     * operators. It matches their defaults, e.g. 128 MB for sorting or hashing in batch SQL, so the
     * reader or writer gets the same share of the slot as one of them.
     */
    private static final int MANAGED_MEMORY_WEIGHT = 128;

    private StateBackendManagedMemory() {}

    /**
     * Declares the need of the operator of the transformation for managed memory if its state
     * backend uses managed memory.
     *
     * <p>The decision is taken with the configuration at the time the reader or writer is created.
     * If the execution mode or the state backend of the job is changed afterwards, the declared use
     * case may have no managed memory at runtime, see {@link #getAssignedFraction}.
     *
     * @param transformation The transformation of the operator that reads or writes state.
     * @param jobConfig The configuration of the job, which holds its execution mode and its own
     *     state backend.
     * @param config The configuration the state backend of the reader or writer is read from if
     *     there is no explicit one: for a writer the configuration of the job plus the one set with
     *     {@code SavepointWriter#withConfiguration}, as the nested task sees it.
     * @param stateBackend The state backend of the reader or writer, or null to use the one of
     *     {@code config}.
     */
    public static void declare(
            Transformation<?> transformation,
            ReadableConfig jobConfig,
            ReadableConfig config,
            @Nullable StateBackend stateBackend) {
        final ClassLoader classLoader = getUserCodeClassLoader();
        if (!usesManagedMemory(config, stateBackend, classLoader)) {
            return;
        }
        if (sharesTheMemoryOfTheJobStateBackend(jobConfig, config, stateBackend, classLoader)) {
            transformation.declareManagedMemoryUseCaseAtSlotScope(
                    ManagedMemoryUseCase.STATE_BACKEND);
        } else {
            transformation.declareManagedMemoryUseCaseAtOperatorScope(
                    ManagedMemoryUseCase.OPERATOR, MANAGED_MEMORY_WEIGHT);
        }
    }

    /**
     * Returns whether the state backend of the reader or writer allocates its managed memory from
     * the same block as the keyed state backend of the job.
     *
     * <p>Only a streaming job keeps its keyed state in the configured state backend: a batch job
     * uses the batch state backend by default, which needs no managed memory, and with {@link
     * RuntimeExecutionMode#AUTOMATIC} the mode is not known yet. Different kinds of state backends
     * allocate different blocks. When in doubt the reader or writer keeps a block of its own, which
     * can leave managed memory unused but never runs out of it.
     */
    private static boolean sharesTheMemoryOfTheJobStateBackend(
            ReadableConfig jobConfig,
            ReadableConfig config,
            @Nullable StateBackend stateBackend,
            ClassLoader classLoader) {
        if (jobConfig.get(ExecutionOptions.RUNTIME_MODE) != RuntimeExecutionMode.STREAMING) {
            return false;
        }
        try {
            final StateBackend jobStateBackend =
                    StateBackendLoader.loadStateBackendFromConfig(jobConfig, classLoader, null);
            final StateBackend ownStateBackend =
                    stateBackend != null
                            ? stateBackend
                            : StateBackendLoader.loadStateBackendFromConfig(
                                    config, classLoader, null);
            return jobStateBackend.useManagedMemory()
                    && jobStateBackend.getClass().equals(ownStateBackend.getClass());
        } catch (IllegalConfigurationException | DynamicCodeLoadingException | IOException e) {
            return false;
        }
    }

    /**
     * Returns whether the state backend uses managed memory. The declaration at job graph
     * generation time and the writer at runtime must decide with this one function, on the same
     * configuration: if they disagree, the runtime does not apply the share the declaration
     * reserved.
     *
     * @param config The configuration the state backend is read from if there is no explicit one.
     * @param stateBackend The explicit state backend, which wins over the configuration, or null.
     * @param classLoader The user code class loader, to load a {@code StateBackendFactory} of the
     *     user jar.
     */
    public static boolean usesManagedMemory(
            ReadableConfig config, @Nullable StateBackend stateBackend, ClassLoader classLoader) {
        return stateBackend != null
                ? stateBackend.useManagedMemory()
                : StateBackendLoader.stateBackendFromApplicationOrConfigOrDefaultUseManagedMemory(
                        Configuration.fromMap(config.toMap()), Optional.empty(), classLoader);
    }

    /**
     * During job graph generation the user code class loader is the context class loader. A {@code
     * StateBackendFactory} of the user jar is invisible to the class loader of the framework.
     */
    private static ClassLoader getUserCodeClassLoader() {
        final ClassLoader contextClassLoader = Thread.currentThread().getContextClassLoader();
        return contextClassLoader != null
                ? contextClassLoader
                : StateBackendManagedMemory.class.getClassLoader();
    }

    /**
     * Returns the fraction of the slot's managed memory the state backend of the operator may use,
     * which the job graph generator assigned for the use case the operator declared. The operator
     * declared one of the two use cases, the fraction of the other one is 0.
     *
     * @throws IllegalStateException if no fraction was assigned. The state backend uses managed
     *     memory, so a missing share is a configuration error, and requesting all managed memory of
     *     the slot instead would fail or starve the other operators of the slot.
     */
    public static double getAssignedFraction(StreamingRuntimeContext context, String consumer) {
        final double fraction =
                Math.max(
                        context.getManagedMemoryFractionOfSlot(ManagedMemoryUseCase.OPERATOR),
                        context.getManagedMemoryFractionOfSlot(ManagedMemoryUseCase.STATE_BACKEND));
        checkState(
                fraction > 0.0,
                "No managed memory is assigned to %s although its state backend uses managed "
                        + "memory. Either the weight of its use case in '%s' is 0, or the "
                        + "execution mode or the state backend of the job was changed after %s "
                        + "was created.",
                consumer,
                TaskManagerOptions.MANAGED_MEMORY_CONSUMER_WEIGHTS.key(),
                consumer);
        return fraction;
    }
}
