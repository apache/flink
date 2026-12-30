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

package org.apache.flink.runtime.scheduler.adaptive;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.runtime.JobException;
import org.apache.flink.runtime.checkpoint.CheckpointCoordinator;
import org.apache.flink.runtime.checkpoint.CheckpointScheduling;
import org.apache.flink.runtime.checkpoint.CheckpointStatsListener;
import org.apache.flink.runtime.checkpoint.CompletedCheckpoint;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.executiongraph.AccessExecutionGraph;
import org.apache.flink.runtime.executiongraph.AccessExecutionJobVertex;
import org.apache.flink.runtime.executiongraph.ArchivedExecutionGraph;
import org.apache.flink.runtime.executiongraph.ExecutionGraph;
import org.apache.flink.runtime.executiongraph.ExecutionJobVertex;
import org.apache.flink.runtime.executiongraph.ExecutionVertex;
import org.apache.flink.runtime.scheduler.ExecutionGraphHandler;
import org.apache.flink.runtime.scheduler.OperatorCoordinatorHandler;
import org.apache.flink.runtime.scheduler.adaptive.allocator.VertexParallelism;
import org.apache.flink.runtime.scheduler.adaptive.timeline.RescaleTimeline;
import org.apache.flink.runtime.scheduler.adaptive.timeline.TerminatedReason;
import org.apache.flink.runtime.scheduler.exceptionhistory.ExceptionHistoryEntry;
import org.apache.flink.runtime.scheduler.stopwithsavepoint.StopWithSavepointTerminationManager;
import org.apache.flink.util.ExceptionUtils;
import org.apache.flink.util.Preconditions;
import org.apache.flink.util.concurrent.FutureUtils;

import org.slf4j.Logger;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.Collectors;

/** State which represents a running job with an {@link ExecutionGraph} and assigned slots. */
class Executing extends StateWithExecutionGraph
        implements ResourceListener, StateTransitionManager.Context, CheckpointStatsListener {

    private final Context context;

    private final StateTransitionManager stateTransitionManager;
    private final int rescaleOnFailedCheckpointCount;
    private final boolean activeCheckpointTriggerEnabled;
    // A savepoint may block the request even when no retry timer is scheduled.
    // Both fields are owned by the scheduler main thread.
    private boolean activeCheckpointRequested;
    @Nullable private ScheduledFuture<?> activeCheckpointTrigger;
    // null indicates that there was no change event observed, yet
    @Nullable private AtomicInteger failedCheckpointCountdown;

    Executing(
            ExecutionGraph executionGraph,
            ExecutionGraphHandler executionGraphHandler,
            OperatorCoordinatorHandler operatorCoordinatorHandler,
            Logger logger,
            Context context,
            ClassLoader userCodeClassLoader,
            List<ExceptionHistoryEntry> failureCollection,
            Function<StateTransitionManager.Context, StateTransitionManager>
                    stateTransitionManagerFactory,
            int rescaleOnFailedCheckpointCount,
            boolean activeCheckpointTriggerEnabled) {
        super(
                context,
                executionGraph,
                executionGraphHandler,
                operatorCoordinatorHandler,
                logger,
                userCodeClassLoader,
                failureCollection);
        this.context = context;
        Preconditions.checkState(
                executionGraph.getState() == JobStatus.RUNNING, "Assuming running execution graph");

        this.stateTransitionManager = stateTransitionManagerFactory.apply(this);

        Preconditions.checkArgument(
                rescaleOnFailedCheckpointCount > 0,
                "The rescaleOnFailedCheckpointCount should be larger than 0.");
        this.rescaleOnFailedCheckpointCount = rescaleOnFailedCheckpointCount;
        this.activeCheckpointTriggerEnabled = activeCheckpointTriggerEnabled;
        this.failedCheckpointCountdown = null;

        recordRescaleForJobIntoExecuting(logger, context);

        deploy();

        // check if new resources have come available in the meantime
        context.runIfState(
                this,
                () -> {
                    stateTransitionManager.onChange(true);
                    stateTransitionManager.onTrigger();
                },
                Duration.ZERO);
    }

    private void recordRescaleForJobIntoExecuting(Logger logger, Context context) {
        // When "AdaptiveScheduler -> stopWithSavepoint" fails, the job is not stopped, but
        // instead transitions back to the "Executing" state. In this case, there is no
        // parallelism change, hence we ignore it for rescale.
        if (context.getState() instanceof StopWithSavepoint) {
            logger.warn(
                    "The state switching is caused by {}->{}, the parallelisms would be not changed, so the rescale record is ignored.",
                    StopWithSavepoint.class.getSimpleName(),
                    Executing.class.getSimpleName());
        } else {
            context.getRescaleTimeline()
                    .updateRescale(
                            rescale ->
                                    rescale.addSchedulerState(this)
                                            .setTerminatedReason(TerminatedReason.SUCCEEDED)
                                            .setEndToNow()
                                            .log());
        }
    }

    @Override
    public State schedulerState() {
        return this;
    }

    @Override
    public RescaleTimeline getRescaleTimeline() {
        return context.getRescaleTimeline();
    }

    @Override
    public boolean hasSufficientResources() {
        return parallelismChanged() && context.hasSufficientResources();
    }

    @Override
    public boolean hasDesiredResources() {
        return parallelismChanged() && context.hasDesiredResources();
    }

    private boolean parallelismChanged() {
        final VertexParallelism currentParallelism =
                extractCurrentVertexParallelism(getExecutionGraph());
        return context.getAvailableVertexParallelism()
                .map(
                        availableParallelism ->
                                availableParallelism.getVertices().stream()
                                        .anyMatch(
                                                vertex ->
                                                        currentParallelism.getParallelism(vertex)
                                                                != availableParallelism
                                                                        .getParallelism(vertex)))
                .orElse(false);
    }

    private static VertexParallelism extractCurrentVertexParallelism(
            AccessExecutionGraph executionGraph) {
        return new VertexParallelism(
                executionGraph.getAllVertices().values().stream()
                        .collect(
                                Collectors.toMap(
                                        AccessExecutionJobVertex::getJobVertexId,
                                        AccessExecutionJobVertex::getParallelism)));
    }

    @Override
    public ScheduledFuture<?> scheduleOperation(Runnable callback, Duration delay) {
        return context.runIfState(this, callback, delay);
    }

    @Override
    public void requestActiveCheckpointTrigger() {
        if (!activeCheckpointTriggerEnabled) {
            return;
        }
        final CheckpointCoordinator checkpointCoordinator =
                getExecutionGraph().getCheckpointCoordinator();
        if (checkpointCoordinator == null
                || !checkpointCoordinator.isPeriodicCheckpointingConfigured()) {
            getLogger()
                    .debug(
                            "Skipping active checkpoint trigger for rescale: checkpointing not configured.");
            return;
        }

        activeCheckpointRequested = true;
        final Optional<Duration> triggerDelay =
                checkpointCoordinator.getActiveCheckpointTriggerDelay();
        if (triggerDelay.isEmpty()) {
            getLogger()
                    .debug("Deferring active rescale checkpoint while a snapshot is in progress.");
            return;
        }
        scheduleActiveCheckpointTriggerRetry(triggerDelay.get());
    }

    private void scheduleActiveCheckpointTriggerRetry(Duration delay) {
        if (activeCheckpointTrigger != null) {
            return;
        }
        if (!delay.isZero()) {
            getLogger()
                    .debug(
                            "Min pause not satisfied, scheduling active checkpoint trigger retry in {} ms.",
                            delay.toMillis());
        }
        activeCheckpointTrigger =
                context.runIfState(this, this::tryFireActiveCheckpointAfterRetry, delay);
    }

    private void tryFireActiveCheckpointAfterRetry() {
        activeCheckpointTrigger = null;

        // Parallelism is the only guard re-evaluated here: it can change between the request
        // and the scheduled fire (e.g. resources changed again, or the parallelism was reverted
        // back to the current value while we waited for min-pause). The null check and
        // periodic-checkpoint config are invariants validated at request time.
        if (!parallelismChanged()) {
            activeCheckpointRequested = false;
            getLogger()
                    .debug("Active checkpoint trigger for rescale dropped: parallelism unchanged.");
            return;
        }
        final CheckpointCoordinator checkpointCoordinator =
                Preconditions.checkNotNull(
                        getExecutionGraph().getCheckpointCoordinator(),
                        "Checkpoint coordinator was non-null when the trigger was scheduled; "
                                + "an Executing state never drops its coordinator.");
        final Optional<Duration> triggerDelay =
                checkpointCoordinator.getActiveCheckpointTriggerDelay();
        if (triggerDelay.isEmpty()) {
            getLogger().debug("A snapshot is still in progress at the rescale checkpoint retry.");
        } else if (triggerDelay.get().isZero()) {
            activeCheckpointRequested = false;
            fireActiveCheckpointTrigger(checkpointCoordinator);
        } else {
            getLogger()
                    .debug(
                            "A snapshot completed while the rescale checkpoint trigger was scheduled.");
        }
    }

    private void fireActiveCheckpointTrigger(CheckpointCoordinator checkpointCoordinator) {
        Preconditions.checkState(
                activeCheckpointTriggerEnabled,
                "Active checkpoint trigger fired while the feature is disabled.");
        final JobID jobId = getExecutionGraph().getJobID();
        getLogger().info("Actively triggering checkpoint to expedite rescaling, job {}.", jobId);
        // isPeriodic=false: min-pause is enforced above via getActiveCheckpointTriggerDelay.
        FutureUtils.assertNoException(
                checkpointCoordinator
                        .triggerCheckpoint(false)
                        .handle(
                                (completedCheckpoint, throwable) -> {
                                    if (throwable != null) {
                                        getLogger()
                                                .warn(
                                                        "Active checkpoint trigger for rescale failed.",
                                                        throwable);
                                    } else {
                                        getLogger()
                                                .info(
                                                        "Active checkpoint for rescale completed successfully: {}.",
                                                        completedCheckpoint.getCheckpointID());
                                    }
                                    return null;
                                }));
    }

    @Override
    public void transitionToSubsequentState() {
        Optional<VertexParallelism> availableVertexParallelism =
                context.getAvailableVertexParallelism();
        if (availableVertexParallelism.isEmpty()) {
            IllegalStateException exception =
                    new IllegalStateException("Resources must be available when rescaling.");
            recordRescaleForNoResourcesEnough(exception);
            throw exception;
        }
        context.goToRestarting(
                getExecutionGraph(),
                getExecutionGraphHandler(),
                getOperatorCoordinatorHandler(),
                Duration.ofMillis(0L),
                availableVertexParallelism.get(),
                getFailures());
    }

    private void recordRescaleForNoResourcesEnough(IllegalStateException exception) {
        context.getRescaleTimeline()
                .updateRescale(
                        rescale ->
                                rescale.setStringifiedException(
                                        ExceptionUtils.stringifyException(exception)));
    }

    @Override
    public JobStatus getJobStatus() {
        return JobStatus.RUNNING;
    }

    @Override
    public void cancel() {
        context.goToCanceling(
                getExecutionGraph(),
                getExecutionGraphHandler(),
                getOperatorCoordinatorHandler(),
                getFailures());
    }

    @Override
    void onFailure(Throwable cause, CompletableFuture<Map<String, String>> failureLabels) {
        FailureResultUtil.restartOrFail(
                context.howToHandleFailure(cause, failureLabels), context, this);
    }

    @Override
    void onGloballyTerminalState(JobStatus globallyTerminalState) {
        context.goToFinished(ArchivedExecutionGraph.createFrom(getExecutionGraph()));
    }

    @Override
    public void onLeave(Class<? extends State> newState) {
        clearActiveCheckpointRequest();
        stateTransitionManager.close();
        super.onLeave(newState);
    }

    private void deploy() {
        for (ExecutionJobVertex executionJobVertex :
                getExecutionGraph().getVerticesTopologically()) {
            for (ExecutionVertex executionVertex : executionJobVertex.getTaskVertices()) {
                if (executionVertex.getExecutionState() == ExecutionState.CREATED
                        || executionVertex.getExecutionState() == ExecutionState.SCHEDULED) {
                    deploySafely(executionVertex);
                }
            }
        }
    }

    private void deploySafely(ExecutionVertex executionVertex) {
        try {
            executionVertex.deploy();
        } catch (JobException e) {
            handleDeploymentFailure(executionVertex, e);
        }
    }

    private void handleDeploymentFailure(ExecutionVertex executionVertex, JobException e) {
        executionVertex.markFailed(e);
    }

    @Override
    public void onNewResourcesAvailable() {
        stateTransitionManager.onChange(true);
        initializeFailedCheckpointCountdownIfUnset();
    }

    @Override
    public void onNewResourceRequirements() {
        stateTransitionManager.onChange(false);
        initializeFailedCheckpointCountdownIfUnset();
    }

    @Override
    public void onSavepointFinished(boolean completed) {
        // A savepoint is not in the automatic recovery store. Recheck a previously requested
        // checkpoint only after the coordinator has finished handling the savepoint.
        if (!activeCheckpointRequested || getExecutionGraph().getState() != JobStatus.RUNNING) {
            return;
        }
        final CheckpointCoordinator coordinator = getExecutionGraph().getCheckpointCoordinator();
        if (coordinator != null) {
            coordinator.scheduleRescaleRetryAfterSavepoint(
                    context.getMainThreadExecutor(),
                    () -> context.runIfState(this, this::retryAfterSavepoint));
        }
    }

    private void retryAfterSavepoint() {
        if (!activeCheckpointRequested || getExecutionGraph().getState() != JobStatus.RUNNING) {
            return;
        }
        // A completed savepoint can move the end of the minimum pause.
        clearActiveCheckpointRequest();
        requestActiveCheckpointTrigger();
    }

    private void clearActiveCheckpointRequest() {
        activeCheckpointRequested = false;
        if (activeCheckpointTrigger != null) {
            activeCheckpointTrigger.cancel(false);
            activeCheckpointTrigger = null;
        }
    }

    @Override
    public void onCompletedCheckpoint() {
        clearActiveCheckpointRequest();
        triggerPotentialRescale();
    }

    @Override
    public void onFailedCheckpoint() {
        clearActiveCheckpointRequest();
        if (this.failedCheckpointCountdown != null
                && this.failedCheckpointCountdown.decrementAndGet() <= 0) {
            triggerPotentialRescale();
        }
    }

    private void triggerPotentialRescale() {
        stateTransitionManager.onTrigger();
        this.failedCheckpointCountdown = null;
    }

    private void initializeFailedCheckpointCountdownIfUnset() {
        if (failedCheckpointCountdown == null) {
            this.failedCheckpointCountdown = new AtomicInteger(this.rescaleOnFailedCheckpointCount);
        }
    }

    CompletableFuture<String> stopWithSavepoint(
            @Nullable final String targetDirectory,
            boolean terminate,
            SavepointFormatType formatType) {
        final ExecutionGraph executionGraph = getExecutionGraph();

        StopWithSavepointTerminationManager.checkSavepointActionPreconditions(
                executionGraph.getCheckpointCoordinator(),
                targetDirectory,
                executionGraph.getJobID(),
                getLogger());

        getLogger().info("Triggering stop-with-savepoint for job {}.", executionGraph.getJobID());

        CheckpointScheduling schedulingProvider = new CheckpointSchedulingProvider(executionGraph);

        schedulingProvider.stopCheckpointScheduler();

        final CompletableFuture<String> savepointFuture =
                Objects.requireNonNull(executionGraph.getCheckpointCoordinator())
                        .triggerSynchronousSavepoint(terminate, targetDirectory, formatType)
                        .thenApply(CompletedCheckpoint::getExternalPointer);
        return context.goToStopWithSavepoint(
                executionGraph,
                getExecutionGraphHandler(),
                getOperatorCoordinatorHandler(),
                schedulingProvider,
                savepointFuture,
                getFailures());
    }

    /** Context of the {@link Executing} state. */
    interface Context
            extends StateWithExecutionGraph.Context,
                    StateTransitions.ToCancelling,
                    StateTransitions.ToFailing,
                    StateTransitions.ToRestarting,
                    StateTransitions.ToStopWithSavepoint {

        /**
         * Asks how to handle the failure.
         *
         * @param failure failure describing the failure cause
         * @param failureLabels future of labels from error classification.
         * @return {@link FailureResult} which describes how to handle the failure
         */
        FailureResult howToHandleFailure(
                Throwable failure, CompletableFuture<Map<String, String>> failureLabels);

        /**
         * Returns the {@link VertexParallelism} that can be provided by the currently available
         * slots.
         */
        Optional<VertexParallelism> getAvailableVertexParallelism();

        /**
         * Runs the given action after a delay if the state at this time equals the expected state.
         *
         * @param expectedState expectedState describes the required state at the time of running
         *     the action
         * @param action action to run if the expected state equals the actual state
         * @param delay delay after which to run the action
         * @return a ScheduledFuture representing pending completion of the task
         */
        ScheduledFuture<?> runIfState(State expectedState, Runnable action, Duration delay);

        /**
         * Returns {@code true} if the available resources meet the desired resources for the job;
         * otherwise {@code false}.
         */
        boolean hasDesiredResources();

        /**
         * Checks if we currently have sufficient resources for executing the job.
         *
         * @return {@code true} if we have sufficient resources; otherwise {@code false}
         */
        boolean hasSufficientResources();

        /**
         * Get the state of the current context.
         *
         * @return the state of transition of the current context.
         */
        State getState();
    }

    static class Factory implements StateFactory<Executing> {

        private final Context context;
        private final Logger log;
        private final ExecutionGraph executionGraph;
        private final ExecutionGraphHandler executionGraphHandler;
        private final OperatorCoordinatorHandler operatorCoordinatorHandler;
        private final ClassLoader userCodeClassLoader;
        private final List<ExceptionHistoryEntry> failureCollection;
        private final Function<StateTransitionManager.Context, StateTransitionManager>
                stateTransitionManagerFactory;
        private final int rescaleOnFailedCheckpointCount;
        private final boolean activeCheckpointTriggerEnabled;

        Factory(
                ExecutionGraph executionGraph,
                ExecutionGraphHandler executionGraphHandler,
                OperatorCoordinatorHandler operatorCoordinatorHandler,
                Logger log,
                Context context,
                ClassLoader userCodeClassLoader,
                List<ExceptionHistoryEntry> failureCollection,
                Function<StateTransitionManager.Context, StateTransitionManager>
                        stateTransitionManagerFactory,
                int rescaleOnFailedCheckpointCount,
                boolean activeCheckpointTriggerEnabled) {
            this.context = context;
            this.log = log;
            this.executionGraph = executionGraph;
            this.executionGraphHandler = executionGraphHandler;
            this.operatorCoordinatorHandler = operatorCoordinatorHandler;
            this.userCodeClassLoader = userCodeClassLoader;
            this.failureCollection = failureCollection;
            this.stateTransitionManagerFactory = stateTransitionManagerFactory;
            this.rescaleOnFailedCheckpointCount = rescaleOnFailedCheckpointCount;
            this.activeCheckpointTriggerEnabled = activeCheckpointTriggerEnabled;
        }

        public Class<Executing> getStateClass() {
            return Executing.class;
        }

        public Executing getState() {
            return new Executing(
                    executionGraph,
                    executionGraphHandler,
                    operatorCoordinatorHandler,
                    log,
                    context,
                    userCodeClassLoader,
                    failureCollection,
                    stateTransitionManagerFactory,
                    rescaleOnFailedCheckpointCount,
                    activeCheckpointTriggerEnabled);
        }
    }
}
