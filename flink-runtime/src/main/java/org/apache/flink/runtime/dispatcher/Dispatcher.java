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

package org.apache.flink.runtime.dispatcher;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.ApplicationID;
import org.apache.flink.api.common.ApplicationState;
import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.BlobServerOptions;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.ClusterOptions;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.DeploymentOptions;
import org.apache.flink.configuration.HighAvailabilityOptions;
import org.apache.flink.configuration.JobManagerOptions;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.configuration.ThreadDumpMode;
import org.apache.flink.configuration.WebOptions;
import org.apache.flink.core.execution.CheckpointType;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.core.failure.FailureEnricher;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.runtime.application.AbstractApplication;
import org.apache.flink.runtime.application.ApplicationStatusListener;
import org.apache.flink.runtime.application.ArchivedApplication;
import org.apache.flink.runtime.application.SingleJobApplication;
import org.apache.flink.runtime.blob.BlobServer;
import org.apache.flink.runtime.checkpoint.CheckpointStatsSnapshot;
import org.apache.flink.runtime.checkpoint.Checkpoints;
import org.apache.flink.runtime.checkpoint.CompletedCheckpoint;
import org.apache.flink.runtime.client.DuplicateApplicationSubmissionException;
import org.apache.flink.runtime.client.DuplicateJobSubmissionException;
import org.apache.flink.runtime.client.JobSubmissionException;
import org.apache.flink.runtime.clusterframework.ApplicationStatus;
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.dispatcher.cleanup.ApplicationResourceCleaner;
import org.apache.flink.runtime.dispatcher.cleanup.ApplicationResourceCleanerFactory;
import org.apache.flink.runtime.dispatcher.cleanup.CleanupRunnerFactory;
import org.apache.flink.runtime.dispatcher.cleanup.DispatcherApplicationResourceCleanerFactory;
import org.apache.flink.runtime.dispatcher.cleanup.DispatcherResourceCleanerFactory;
import org.apache.flink.runtime.dispatcher.cleanup.ResourceCleaner;
import org.apache.flink.runtime.dispatcher.cleanup.ResourceCleanerFactory;
import org.apache.flink.runtime.entrypoint.ClusterEntryPointExceptionUtils;
import org.apache.flink.runtime.executiongraph.AccessExecutionGraph;
import org.apache.flink.runtime.executiongraph.ArchivedExecutionGraph;
import org.apache.flink.runtime.executiongraph.ArchivedExecutionJobVertex;
import org.apache.flink.runtime.executiongraph.ErrorInfo;
import org.apache.flink.runtime.executiongraph.JobStatusListener;
import org.apache.flink.runtime.heartbeat.HeartbeatServices;
import org.apache.flink.runtime.highavailability.ApplicationResult;
import org.apache.flink.runtime.highavailability.ApplicationResultEntry;
import org.apache.flink.runtime.highavailability.ApplicationResultStore;
import org.apache.flink.runtime.highavailability.HighAvailabilityServices;
import org.apache.flink.runtime.highavailability.JobResultEntry;
import org.apache.flink.runtime.highavailability.JobResultStore;
import org.apache.flink.runtime.highavailability.JobResultStoreOptions;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobResourceRequirements;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.jobgraph.JobVertexParallelismOverrides;
import org.apache.flink.runtime.jobmanager.ApplicationStoreEntry;
import org.apache.flink.runtime.jobmanager.ApplicationWriter;
import org.apache.flink.runtime.jobmanager.ExecutionPlanWriter;
import org.apache.flink.runtime.jobmaster.JobManagerRunner;
import org.apache.flink.runtime.jobmaster.JobManagerRunnerResult;
import org.apache.flink.runtime.jobmaster.JobManagerSharedServices;
import org.apache.flink.runtime.jobmaster.JobMasterGateway;
import org.apache.flink.runtime.jobmaster.JobResult;
import org.apache.flink.runtime.jobmaster.factories.DefaultJobManagerJobMetricGroupFactory;
import org.apache.flink.runtime.messages.Acknowledge;
import org.apache.flink.runtime.messages.FlinkApplicationNotFoundException;
import org.apache.flink.runtime.messages.FlinkApplicationTerminatedWithoutCancellationException;
import org.apache.flink.runtime.messages.FlinkJobNotFoundException;
import org.apache.flink.runtime.messages.FlinkJobTerminatedWithoutCancellationException;
import org.apache.flink.runtime.messages.webmonitor.ApplicationDetails;
import org.apache.flink.runtime.messages.webmonitor.ClusterOverview;
import org.apache.flink.runtime.messages.webmonitor.JobDetails;
import org.apache.flink.runtime.messages.webmonitor.JobsOverview;
import org.apache.flink.runtime.messages.webmonitor.MultipleApplicationsDetails;
import org.apache.flink.runtime.messages.webmonitor.MultipleJobsDetails;
import org.apache.flink.runtime.metrics.MetricNames;
import org.apache.flink.runtime.metrics.groups.JobManagerMetricGroup;
import org.apache.flink.runtime.operators.coordination.CoordinationRequest;
import org.apache.flink.runtime.operators.coordination.CoordinationResponse;
import org.apache.flink.runtime.resourcemanager.ResourceManagerGateway;
import org.apache.flink.runtime.resourcemanager.ResourceOverview;
import org.apache.flink.runtime.rest.handler.RestHandlerException;
import org.apache.flink.runtime.rest.handler.async.OperationResult;
import org.apache.flink.runtime.rest.handler.job.AsynchronousJobOperationKey;
import org.apache.flink.runtime.rest.messages.ThreadDumpInfo;
import org.apache.flink.runtime.rpc.FatalErrorHandler;
import org.apache.flink.runtime.rpc.FencedRpcEndpoint;
import org.apache.flink.runtime.rpc.RpcService;
import org.apache.flink.runtime.rpc.RpcServiceUtils;
import org.apache.flink.runtime.scheduler.ExecutionGraphInfo;
import org.apache.flink.runtime.shuffle.ShuffleMasterSnapshotUtil;
import org.apache.flink.runtime.webmonitor.retriever.GatewayRetriever;
import org.apache.flink.streaming.api.graph.ExecutionPlan;
import org.apache.flink.streaming.api.graph.StreamingJobGraphGenerator;
import org.apache.flink.util.CollectionUtil;
import org.apache.flink.util.ExceptionUtils;
import org.apache.flink.util.FlinkException;
import org.apache.flink.util.JobMdcRegistry;
import org.apache.flink.util.MdcUtils;
import org.apache.flink.util.MdcUtils.MdcCloseable;
import org.apache.flink.util.Preconditions;
import org.apache.flink.util.SerializedThrowable;
import org.apache.flink.util.SerializedValue;
import org.apache.flink.util.concurrent.FutureUtils;
import org.apache.flink.util.function.FunctionUtils;
import org.apache.flink.util.function.ThrowingConsumer;

import org.apache.flink.shaded.netty4.io.netty.handler.codec.http.HttpResponseStatus;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;

import java.io.IOException;
import java.net.InetAddress;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.flink.util.Preconditions.checkNotNull;
import static org.apache.flink.util.Preconditions.checkState;

/**
 * Base class for the Dispatcher component. The Dispatcher component is responsible for receiving
 * job submissions, persisting them, spawning JobManagers to execute the jobs and to recover them in
 * case of a master failure. Furthermore, it knows about the state of the Flink session cluster.
 */
public abstract class Dispatcher extends FencedRpcEndpoint<DispatcherId>
        implements DispatcherGateway, ApplicationStatusListener {

    @VisibleForTesting @Internal
    public static final ConfigOption<Duration> CLIENT_ALIVENESS_CHECK_DURATION =
            ConfigOptions.key("$internal.dispatcher.client-aliveness-check.interval")
                    .durationType()
                    .defaultValue(Duration.ofMinutes(1));

    public static final String DISPATCHER_NAME = "dispatcher";

    private static final int INITIAL_JOB_MANAGER_RUNNER_REGISTRY_CAPACITY = 16;

    private final Configuration configuration;

    private final ExecutionPlanWriter executionPlanWriter;
    private final JobResultStore jobResultStore;
    private final ApplicationWriter applicationWriter;
    private final ApplicationResultStore applicationResultStore;

    private final HighAvailabilityServices highAvailabilityServices;
    private final GatewayRetriever<ResourceManagerGateway> resourceManagerGatewayRetriever;
    private final JobManagerSharedServices jobManagerSharedServices;
    private final HeartbeatServices heartbeatServices;
    private final BlobServer blobServer;

    private final FatalErrorHandler fatalErrorHandler;
    private final Collection<FailureEnricher> failureEnrichers;

    private final OnMainThreadJobManagerRunnerRegistry jobManagerRunnerRegistry;

    /**
     * Map of applications that were suspended in a previous execution attempt, which must be
     * recovered in the current execution attempt.
     */
    private final Map<ApplicationID, AbstractApplication> suspendedApplications = new HashMap<>();

    private final Collection<ApplicationResult> recoveredDirtyApplicationResults;

    /**
     * Map of jobs that were suspended in a previous application execution attempt, which may be
     * recovered or deprecated in the current execution attempt.
     */
    private final Map<JobID, ExecutionPlan> suspendedJobs = new HashMap<>();

    /**
     * Map of jobs by application that were suspended in a previous application execution attempt,
     * which may be recovered or deprecated in the current execution attempt.
     */
    private final Map<ApplicationID, Set<JobID>> suspendedJobIdsByApplicationId = new HashMap<>();

    private final Map<ApplicationID, Collection<JobResult>>
            recoveredDirtyJobResultsByApplicationId = new HashMap<>();

    private final DispatcherBootstrapFactory dispatcherBootstrapFactory;

    private final ArchivedApplicationStore archivedApplicationStore;

    private final JobManagerRunnerFactory jobManagerRunnerFactory;
    private final CleanupRunnerFactory cleanupRunnerFactory;

    private final JobManagerMetricGroup jobManagerMetricGroup;

    private final HistoryServerArchivist historyServerArchivist;

    private final Executor ioExecutor;

    @Nullable private final String metricServiceQueryAddress;

    private final Map<JobID, CompletableFuture<Void>> jobManagerRunnerTerminationFutures;
    private final Set<JobID> submittedAndWaitingTerminationJobIDs;

    protected final CompletableFuture<ApplicationStatus> shutDownFuture;

    private DispatcherBootstrap dispatcherBootstrap;

    private final DispatcherCachedOperationsHandler dispatcherCachedOperationsHandler;

    private final ResourceCleaner localResourceCleaner;
    private final ResourceCleaner globalResourceCleaner;

    private final ApplicationResourceCleaner applicationResourceCleaner;

    private final Duration webTimeout;

    private final Map<JobID, Long> jobClientExpiredTimestamp = new HashMap<>();
    private final Map<JobID, Long> uninitializedJobClientHeartbeatTimeout = new HashMap<>();
    private final long jobClientAlivenessCheckInterval;
    private ScheduledFuture<?> jobClientAlivenessCheck;

    /**
     * Simple data-structure to keep track of pending {@link JobResourceRequirements} updates, so we
     * can prevent race conditions.
     */
    private final Set<JobID> pendingJobResourceRequirementsUpdates = new HashSet<>();

    private final Map<ApplicationID, AbstractApplication> applications = new HashMap<>();

    /** ExecutionGraphInfo for the terminated job whose application is not terminated yet. */
    private final Map<JobID, ExecutionGraphInfo> partialExecutionGraphInfoStore = new HashMap<>();

    /** Futures to control the termination workflow for applications and jobs. */
    private final Map<JobID, CompletableFuture<?>> jobCreateDirtyResultFutures = new HashMap<>();

    private final Map<JobID, CompletableFuture<?>> jobMarkResultCleanFutures = new HashMap<>();
    private final Map<ApplicationID, CompletableFuture<?>> applicationCreateDirtyResultFutures =
            new HashMap<>();

    private final Map<ApplicationID, CompletableFuture<?>> applicationTerminationFutures =
            new HashMap<>();

    private final Map<JobID, ApplicationID> jobIdsToApplicationIds = new HashMap<>();

    /** Enum to distinguish between initial job submission and re-submission for recovery. */
    protected enum ExecutionType {
        SUBMISSION,
        RECOVERY
    }

    public Dispatcher(
            RpcService rpcService,
            DispatcherId fencingToken,
            Collection<ExecutionPlan> recoveredJobs,
            Collection<JobResult> recoveredDirtyJobs,
            Collection<AbstractApplication> recoveredApplications,
            Collection<ApplicationResult> recoveredDirtyApplicationResults,
            DispatcherBootstrapFactory dispatcherBootstrapFactory,
            DispatcherServices dispatcherServices)
            throws Exception {
        this(
                rpcService,
                fencingToken,
                recoveredJobs,
                recoveredDirtyJobs,
                recoveredApplications,
                recoveredDirtyApplicationResults,
                dispatcherBootstrapFactory,
                dispatcherServices,
                new DefaultJobManagerRunnerRegistry(INITIAL_JOB_MANAGER_RUNNER_REGISTRY_CAPACITY));
    }

    private Dispatcher(
            RpcService rpcService,
            DispatcherId fencingToken,
            Collection<ExecutionPlan> recoveredJobs,
            Collection<JobResult> recoveredDirtyJobs,
            Collection<AbstractApplication> recoveredApplications,
            Collection<ApplicationResult> recoveredDirtyApplicationResults,
            DispatcherBootstrapFactory dispatcherBootstrapFactory,
            DispatcherServices dispatcherServices,
            JobManagerRunnerRegistry jobManagerRunnerRegistry)
            throws Exception {
        this(
                rpcService,
                fencingToken,
                recoveredJobs,
                recoveredDirtyJobs,
                recoveredApplications,
                recoveredDirtyApplicationResults,
                dispatcherBootstrapFactory,
                dispatcherServices,
                jobManagerRunnerRegistry,
                new DispatcherResourceCleanerFactory(jobManagerRunnerRegistry, dispatcherServices),
                new DispatcherApplicationResourceCleanerFactory(dispatcherServices));
    }

    @VisibleForTesting
    protected Dispatcher(
            RpcService rpcService,
            DispatcherId fencingToken,
            Collection<ExecutionPlan> recoveredJobs,
            Collection<JobResult> recoveredDirtyJobs,
            Collection<AbstractApplication> recoveredApplications,
            Collection<ApplicationResult> recoveredDirtyApplicationResults,
            DispatcherBootstrapFactory dispatcherBootstrapFactory,
            DispatcherServices dispatcherServices,
            JobManagerRunnerRegistry jobManagerRunnerRegistry,
            ResourceCleanerFactory resourceCleanerFactory,
            ApplicationResourceCleanerFactory applicationResourceCleanerFactory)
            throws Exception {
        super(rpcService, RpcServiceUtils.createRandomName(DISPATCHER_NAME), fencingToken);
        assertRecoveredJobsAndDirtyJobResults(recoveredJobs, recoveredDirtyJobs);
        assertRecoveredApplicationsAndDirtyApplicationResults(
                recoveredApplications, recoveredDirtyApplicationResults);

        this.configuration = dispatcherServices.getConfiguration();
        this.highAvailabilityServices = dispatcherServices.getHighAvailabilityServices();
        this.resourceManagerGatewayRetriever =
                dispatcherServices.getResourceManagerGatewayRetriever();
        this.heartbeatServices = dispatcherServices.getHeartbeatServices();
        this.blobServer = dispatcherServices.getBlobServer();
        this.fatalErrorHandler = dispatcherServices.getFatalErrorHandler();
        this.failureEnrichers = dispatcherServices.getFailureEnrichers();
        this.executionPlanWriter = dispatcherServices.getExecutionPlanWriter();
        this.jobResultStore = dispatcherServices.getJobResultStore();
        this.applicationWriter = dispatcherServices.getApplicationWriter();
        this.applicationResultStore = dispatcherServices.getApplicationResultStore();
        this.jobManagerMetricGroup = dispatcherServices.getJobManagerMetricGroup();
        this.metricServiceQueryAddress = dispatcherServices.getMetricQueryServiceAddress();
        this.ioExecutor = dispatcherServices.getIoExecutor();

        this.jobManagerSharedServices =
                JobManagerSharedServices.fromConfiguration(
                        configuration, blobServer, fatalErrorHandler);

        this.jobManagerRunnerRegistry =
                new OnMainThreadJobManagerRunnerRegistry(
                        jobManagerRunnerRegistry, this.getMainThreadExecutor());

        this.historyServerArchivist = dispatcherServices.getHistoryServerArchivist();

        this.archivedApplicationStore = dispatcherServices.getArchivedApplicationStore();

        this.jobManagerRunnerFactory = dispatcherServices.getJobManagerRunnerFactory();
        this.cleanupRunnerFactory = dispatcherServices.getCleanupRunnerFactory();

        this.jobManagerRunnerTerminationFutures =
                CollectionUtil.newHashMapWithExpectedSize(
                        INITIAL_JOB_MANAGER_RUNNER_REGISTRY_CAPACITY);
        this.submittedAndWaitingTerminationJobIDs = new HashSet<>();

        this.shutDownFuture = new CompletableFuture<>();

        this.dispatcherBootstrapFactory = checkNotNull(dispatcherBootstrapFactory);

        this.recoveredDirtyApplicationResults = new ArrayList<>(recoveredDirtyApplicationResults);

        for (AbstractApplication application : recoveredApplications) {
            this.suspendedApplications.put(application.getApplicationId(), application);
        }

        for (ExecutionPlan executionPlan : recoveredJobs) {
            final JobID jobId = executionPlan.getJobID();
            final ApplicationID applicationId =
                    executionPlan
                            .getApplicationId()
                            .orElseThrow(
                                    () ->
                                            new IllegalStateException(
                                                    "Application ID is missing in the recovered execution plan. This suggests the job was submitted through an unsupported or incomplete path."));
            this.suspendedJobs.put(jobId, executionPlan);
            this.suspendedJobIdsByApplicationId
                    .computeIfAbsent(applicationId, ignored -> new HashSet<>())
                    .add(jobId);
        }

        for (JobResult jobResult : recoveredDirtyJobs) {
            final ApplicationID applicationId =
                    jobResult
                            .getApplicationId()
                            .orElseThrow(
                                    () ->
                                            new IllegalStateException(
                                                    "Application ID is missing in the recovered job result. This suggests the job was submitted through an unsupported or incomplete path."));
            this.recoveredDirtyJobResultsByApplicationId
                    .computeIfAbsent(applicationId, ignored -> new ArrayList<>())
                    .add(jobResult);
        }

        this.blobServer.retainJobs(
                recoveredJobs.stream().map(ExecutionPlan::getJobID).collect(Collectors.toSet()),
                dispatcherServices.getIoExecutor());

        this.blobServer.retainApplications(
                recoveredApplications.stream()
                        .map(AbstractApplication::getApplicationId)
                        .collect(Collectors.toSet()),
                dispatcherServices.getIoExecutor());

        this.dispatcherCachedOperationsHandler =
                new DispatcherCachedOperationsHandler(
                        dispatcherServices.getOperationCaches(),
                        this::triggerCheckpointAndGetCheckpointID,
                        this::triggerSavepointAndGetLocation,
                        this::stopWithSavepointAndGetLocation);

        this.localResourceCleaner =
                resourceCleanerFactory.createLocalResourceCleaner(this.getMainThreadExecutor());
        this.globalResourceCleaner =
                resourceCleanerFactory.createGlobalResourceCleaner(this.getMainThreadExecutor());
        this.applicationResourceCleaner =
                applicationResourceCleanerFactory.createApplicationResourceCleaner(
                        this.getMainThreadExecutor());

        this.webTimeout = configuration.get(WebOptions.TIMEOUT);

        this.jobClientAlivenessCheckInterval =
                configuration.get(CLIENT_ALIVENESS_CHECK_DURATION).toMillis();
    }

    // ------------------------------------------------------
    // Getters
    // ------------------------------------------------------

    public CompletableFuture<ApplicationStatus> getShutDownFuture() {
        return shutDownFuture;
    }

    // ------------------------------------------------------
    // Lifecycle methods
    // ------------------------------------------------------

    @Override
    public void onStart() throws Exception {
        try {
            startDispatcherServices();
        } catch (Throwable t) {
            final DispatcherException exception =
                    new DispatcherException(
                            String.format("Could not start the Dispatcher %s", getAddress()), t);
            onFatalError(exception);
            throw exception;
        }

        this.dispatcherBootstrap =
                this.dispatcherBootstrapFactory.create(
                        getSelfGateway(DispatcherGateway.class),
                        this.getRpcService().getScheduledExecutor(),
                        this::onFatalError);

        startApplicationsCleanup();

        if (dispatcherBootstrap instanceof ApplicationBootstrap) {
            // Application Mode
            maybeSubmitApplicationInApplicationMode();
        } else {
            // Session Mode
            recoverApplicationsAndJobsInSessionMode();
            recoverSingleJobApplicationsFromJobResultStore();
        }

        checkState(recoveredDirtyJobResultsByApplicationId.isEmpty());
        recoveredDirtyApplicationResults.clear();
        suspendedApplications.clear();
    }

    private void startDispatcherServices() throws Exception {
        try {
            ShuffleMasterSnapshotUtil.restoreOrSnapshotShuffleMaster(
                    jobManagerSharedServices.getShuffleMaster(),
                    configuration,
                    jobManagerSharedServices.getIoExecutor());
            registerDispatcherMetrics(jobManagerMetricGroup);
        } catch (Exception e) {
            handleStartDispatcherServicesException(e);
        }
    }

    private static void assertRecoveredJobsAndDirtyJobResults(
            Collection<ExecutionPlan> recoveredJobs,
            Collection<JobResult> recoveredDirtyJobResults) {
        final Set<JobID> jobIdsOfFinishedJobs =
                recoveredDirtyJobResults.stream()
                        .map(JobResult::getJobId)
                        .collect(Collectors.toSet());

        final boolean noRecoveredExecutionPlanHasDirtyJobResult =
                recoveredJobs.stream()
                        .noneMatch(
                                recoveredExecutionPlan ->
                                        jobIdsOfFinishedJobs.contains(
                                                recoveredExecutionPlan.getJobID()));

        Preconditions.checkArgument(
                noRecoveredExecutionPlanHasDirtyJobResult,
                "There should be no overlap between the recovered ExecutionPlans and the passed dirty JobResults based on their job ID.");
    }

    private static void assertRecoveredApplicationsAndDirtyApplicationResults(
            Collection<AbstractApplication> recoveredApplications,
            Collection<ApplicationResult> recoveredDirtyApplicationResults) {
        final Set<ApplicationID> applicationIdsOfFinishedApplications =
                recoveredDirtyApplicationResults.stream()
                        .map(ApplicationResult::getApplicationId)
                        .collect(Collectors.toSet());

        final boolean noRecoveredApplicationHasDirtyApplicationResult =
                recoveredApplications.stream()
                        .noneMatch(
                                recoveredApplication ->
                                        applicationIdsOfFinishedApplications.contains(
                                                recoveredApplication.getApplicationId()));

        Preconditions.checkArgument(
                noRecoveredApplicationHasDirtyApplicationResult,
                "There should be no overlap between the recovered Applications and the passed dirty ApplicationResults based on their application ID.");
    }

    /**
     * Runs a recovered job in HA mode.
     *
     * <p>This method handles the recovery of a job after a JobManager failover. For jobs that were
     * submitted in a {@link SingleJobApplication}, only the job itself ({@link ExecutionPlan}) is
     * persisted in HA storage. Therefore, such jobs need to be wrapped into a new {@link
     * SingleJobApplication} during recovery (indicated by {@code wrapIntoApplication=true}). For
     * all other cases, it is assumed that the job's associated application already exists so no
     * wrapping is necessary (indicated by {@code wrapIntoApplication=false}).
     *
     * @param recoveredJob the job to be recovered
     * @param wrapIntoApplication whether to wrap the recovered job into a {@link
     *     SingleJobApplication}
     */
    private void runRecoveredJob(
            final ExecutionPlan recoveredJob, final boolean wrapIntoApplication) {
        checkNotNull(recoveredJob);

        initJobClientExpiredTime(recoveredJob);

        final JobID jobId = recoveredJob.getJobID();
        JobMdcRegistry.registerOrClear(jobId, recoveredJob.getJobConfiguration());
        try (MdcCloseable ignored = MdcUtils.withContext(MdcUtils.asContextData(jobId))) {
            if (wrapIntoApplication) {
                internalSubmitApplication(new SingleJobApplication(recoveredJob, true)).get();
            }
            runJob(
                    createJobMasterRunner(recoveredJob),
                    ExecutionType.RECOVERY,
                    recoveredJob.getApplicationId().orElse(null));
        } catch (Throwable throwable) {
            JobMdcRegistry.unregister(recoveredJob.getJobID());
            onFatalError(
                    new DispatcherException(
                            String.format("Could not start recovered job %s.", jobId), throwable));
        }
    }

    private void initJobClientExpiredTime(ExecutionPlan executionPlan) {
        JobID jobID = executionPlan.getJobID();
        long initialClientHeartbeatTimeout = executionPlan.getInitialClientHeartbeatTimeout();
        if (initialClientHeartbeatTimeout > 0) {
            log.info(
                    "Begin to detect the client's aliveness for job {}. The heartbeat timeout is {}",
                    jobID,
                    initialClientHeartbeatTimeout);
            uninitializedJobClientHeartbeatTimeout.put(jobID, initialClientHeartbeatTimeout);

            if (jobClientAlivenessCheck == null) {
                // Use the client heartbeat timeout as the check interval.
                jobClientAlivenessCheck =
                        this.getRpcService()
                                .getScheduledExecutor()
                                .scheduleWithFixedDelay(
                                        () ->
                                                getMainThreadExecutor(jobID)
                                                        .execute(this::checkJobClientAliveness),
                                        0L,
                                        jobClientAlivenessCheckInterval,
                                        TimeUnit.MILLISECONDS);
            }
        }
    }

    private void runJobWithCleanupRunner(final JobResult jobResult) {
        runJobWithCleanupRunner(jobResult, true);
    }

    private void runJobWithCleanupRunner(
            final JobResult jobResult, final boolean associateJobWithApplication) {
        checkNotNull(jobResult);
        try {
            runJob(
                    createJobCleanupRunner(jobResult),
                    ExecutionType.RECOVERY,
                    jobResult.getApplicationId().orElse(null),
                    associateJobWithApplication);
        } catch (Throwable throwable) {
            onFatalError(
                    new DispatcherException(
                            String.format(
                                    "Could not start cleanup retry for job %s.",
                                    jobResult.getJobId()),
                            throwable));
        }
    }

    private void startApplicationsCleanup() {
        for (ApplicationResult applicationResult : recoveredDirtyApplicationResults) {
            try {
                startApplicationCleanup(applicationResult);
            } catch (Throwable throwable) {
                onFatalError(
                        new DispatcherException(
                                String.format(
                                        "Could not start cleanup for application %s.",
                                        applicationResult.getApplicationId()),
                                throwable));
            }
        }
    }

    private void startApplicationCleanup(ApplicationResult applicationResult) {
        ApplicationID applicationId = applicationResult.getApplicationId();

        Collection<JobResult> dirtyJobResults =
                recoveredDirtyJobResultsByApplicationId.remove(applicationId);
        if (dirtyJobResults == null) {
            dirtyJobResults = Collections.emptyList();
        }
        for (JobResult jobResult : dirtyJobResults) {
            runJobWithCleanupRunner(jobResult, false);
        }

        ArchivedApplication sparseArchivedApplication =
                createSparseArchivedApplication(applicationResult, dirtyJobResults);
        writeToArchivedApplicationStore(sparseArchivedApplication);

        // the dirty result already exists
        // create a completed future to make sure the jobs can be marked clean
        applicationCreateDirtyResultFutures.put(applicationId, FutureUtils.completedVoidFuture());
        applicationTerminationFutures.put(applicationId, new CompletableFuture<>());

        removeApplication(applicationId, sparseArchivedApplication.getJobs().keySet());
    }

    private static ArchivedApplication createSparseArchivedApplication(
            ApplicationResult applicationResult, Collection<JobResult> dirtyJobResults) {
        ApplicationState applicationState = applicationResult.getApplicationState();

        Map<JobID, ExecutionGraphInfo> jobs = new HashMap<>();
        for (JobResult jobResult : dirtyJobResults) {
            jobs.put(
                    jobResult.getJobId(),
                    new ExecutionGraphInfo(
                            ArchivedExecutionGraph.createSparseArchivedExecutionGraph(
                                    jobResult, -1)));
        }

        long[] stateTimestamps = new long[ApplicationState.values().length];
        stateTimestamps[ApplicationState.CREATED.ordinal()] = applicationResult.getStartTime();
        stateTimestamps[applicationState.ordinal()] = applicationResult.getEndTime();

        return new ArchivedApplication(
                applicationResult.getApplicationId(),
                applicationResult.getApplicationName(),
                applicationState,
                stateTimestamps,
                jobs,
                Collections.emptyList());
    }

    private void recoverApplicationsAndJobsInSessionMode() {
        for (AbstractApplication suspendedApplication : suspendedApplications.values()) {
            // defer starting recovered jobs, as they might be skipped based on user logic
            try {
                internalSubmitApplication(suspendedApplication).get();
            } catch (Throwable throwable) {
                onFatalError(
                        new DispatcherException(
                                String.format(
                                        "Could not start recovered application %s.",
                                        suspendedApplication.getApplicationId()),
                                throwable));
                return;
            }
        }

        // start suspended jobs that do not belong to any application (previously submitted in a
        // SingleJobApplication) by wrapping them into a SingleJobApplication
        Iterator<Map.Entry<JobID, ExecutionPlan>> jobIterator = suspendedJobs.entrySet().iterator();
        while (jobIterator.hasNext()) {
            Map.Entry<JobID, ExecutionPlan> entry = jobIterator.next();
            ExecutionPlan recoveredJob = entry.getValue();
            ApplicationID applicationId = recoveredJob.getApplicationId().orElse(null);
            if (!suspendedApplications.containsKey(applicationId)) {
                runRecoveredJob(recoveredJob, true);
                jobIterator.remove();
                suspendedJobIdsByApplicationId.remove(applicationId);
            }
        }
    }

    /**
     * Attempt the termination of the {@link SingleJobApplication}s only having a dirty job result
     * entry. In case of leader change crashed after writing to {@link JobResultStore} but before
     * writing to {@link ApplicationResultStore}.
     */
    private void recoverSingleJobApplicationsFromJobResultStore() throws Exception {
        for (ApplicationID applicationId :
                new ArrayList<>(recoveredDirtyJobResultsByApplicationId.keySet())) {
            final Collection<JobResult> dirtyJobResults =
                    recoveredDirtyJobResultsByApplicationId.get(applicationId);
            if (dirtyJobResults.size() != 1) {
                continue;
            }
            final JobResult jobResult = dirtyJobResults.iterator().next();
            final Optional<JobStatus> jobStatus = jobResult.getJobStatus();
            if (!jobStatus.isPresent()) {
                log.warn(
                        "The dirty result of the job {} has no job status. Cannot complete its application {}.",
                        jobResult.getJobId(),
                        applicationId);
                continue;
            }

            final ApplicationResult applicationResult =
                    new ApplicationResult.Builder()
                            .applicationId(applicationId)
                            .applicationState(ApplicationState.fromJobStatus(jobStatus.get()))
                            .applicationName(jobResult.getJobName())
                            .startTime(jobResult.getStartTime())
                            .endTime(jobResult.getEndTime())
                            .build();
            log.info(
                    "The application {} of the terminated job {} has no result entry. Completing the application as {}.",
                    applicationId,
                    jobResult.getJobId(),
                    applicationResult.getApplicationState());

            // the JobManager may have failed before it archived the application to the history
            // server; an existing archive is not overwritten
            historyServerArchivist
                    .archiveApplication(
                            createSparseArchivedApplication(applicationResult, dirtyJobResults))
                    .exceptionally(
                            throwable -> {
                                log.info(
                                        "Could not archive completed application ({}) to the history server.",
                                        applicationId,
                                        throwable);
                                return null;
                            })
                    .get();
            applicationResultStore
                    .createDirtyResultAsync(new ApplicationResultEntry(applicationResult))
                    .get();
            startApplicationCleanup(applicationResult);
        }
    }

    private void maybeSubmitApplicationInApplicationMode() {
        checkState(suspendedApplications.isEmpty());
        checkState(recoveredDirtyApplicationResults.size() <= 1);

        AbstractApplication application =
                ((ApplicationBootstrap) dispatcherBootstrap).getApplication();
        ApplicationID applicationId = application.getApplicationId();
        boolean shutDownOnApplicationFinish =
                configuration.get(DeploymentOptions.SHUTDOWN_ON_APPLICATION_FINISH);
        if (!recoveredDirtyApplicationResults.isEmpty()) {
            // the application is already terminated but needs to be cleaned up
            ApplicationResult applicationResult =
                    recoveredDirtyApplicationResults.iterator().next();
            checkState(applicationId.equals(applicationResult.getApplicationId()));

            if (shutDownOnApplicationFinish) {
                shutDownCluster(
                        ApplicationStatus.fromApplicationState(
                                applicationResult.getApplicationState()));
            }
        } else {
            // check whether the application was submitted and is already cleaned up
            ApplicationResult applicationResult = null;
            try {
                applicationResult =
                        applicationResultStore.getCleanApplicationResultAsync(applicationId).get();
            } catch (Throwable throwable) {
                onFatalError(
                        new DispatcherException(
                                String.format(
                                        "Could not get clean application result for application %s.",
                                        applicationId),
                                throwable));
                return;
            }

            if (applicationResult == null) {
                try {
                    internalSubmitApplication(application).get();
                } catch (Throwable throwable) {
                    onFatalError(
                            new DispatcherException(
                                    String.format("Could not start application %s.", applicationId),
                                    throwable));
                }
            } else {
                if (shutDownOnApplicationFinish) {
                    shutDownCluster(
                            ApplicationStatus.fromApplicationState(
                                    applicationResult.getApplicationState()));
                }
            }
        }
    }

    private void handleStartDispatcherServicesException(Exception e) throws Exception {
        try {
            stopDispatcherServices();
        } catch (Exception exception) {
            e.addSuppressed(exception);
        }

        throw e;
    }

    @Override
    public CompletableFuture<Void> onStop() {
        log.info("Stopping dispatcher {}.", getAddress());

        if (jobClientAlivenessCheck != null) {
            jobClientAlivenessCheck.cancel(false);
            jobClientAlivenessCheck = null;
        }

        final CompletableFuture<Void> allJobsTerminationFuture =
                terminateRunningJobsAndGetTerminationFuture();

        terminateRunningApplications();

        return FutureUtils.runAfterwards(
                allJobsTerminationFuture,
                () -> {
                    dispatcherBootstrap.stop();
                    stopDispatcherServices();

                    log.info("Stopped dispatcher {}.", getAddress());
                });
    }

    private void stopDispatcherServices() throws Exception {
        Exception exception = null;
        try {
            jobManagerSharedServices.shutdown();
        } catch (Exception e) {
            exception = e;
        }

        jobManagerMetricGroup.close();

        ExceptionUtils.tryRethrowException(exception);
    }

    // ------------------------------------------------------
    // RPCs
    // ------------------------------------------------------

    @Override
    public CompletableFuture<Acknowledge> submitJob(ExecutionPlan executionPlan, Duration timeout) {
        final JobID jobID = executionPlan.getJobID();
        try (MdcCloseable ignored =
                MdcUtils.withContext(
                        MdcUtils.asContextData(jobID, executionPlan.getJobConfiguration()))) {
            log.info("Received job submission '{}' ({}).", executionPlan.getName(), jobID);
        }
        return isInGloballyTerminalState(jobID)
                .thenComposeAsync(
                        isTerminated -> {
                            if (isTerminated) {
                                log.warn(
                                        "Ignoring job submission '{}' ({}) because the job already "
                                                + "reached a globally-terminal state (i.e. {}) in a "
                                                + "previous execution.",
                                        executionPlan.getName(),
                                        jobID,
                                        Arrays.stream(JobStatus.values())
                                                .filter(JobStatus::isGloballyTerminalState)
                                                .map(JobStatus::name)
                                                .collect(Collectors.joining(", ")));
                                return FutureUtils.completedExceptionally(
                                        DuplicateJobSubmissionException.ofGloballyTerminated(
                                                jobID));
                            } else if (jobManagerRunnerRegistry.isRegistered(jobID)
                                    || submittedAndWaitingTerminationJobIDs.contains(jobID)
                                    || suspendedJobs.containsKey(jobID)) {
                                // job with the given jobID is not terminated, yet
                                return FutureUtils.completedExceptionally(
                                        DuplicateJobSubmissionException.of(jobID));
                            } else if (executionPlan.isPartialResourceConfigured()) {
                                return FutureUtils.completedExceptionally(
                                        new JobSubmissionException(
                                                jobID,
                                                "Currently jobs is not supported if parts of the vertices "
                                                        + "have resources configured. The limitation will be "
                                                        + "removed in future versions."));
                            } else if (executionPlan.getApplicationId().isEmpty()
                                    || !applications.containsKey(
                                            executionPlan.getApplicationId().get())) {
                                return FutureUtils.completedExceptionally(
                                        new JobSubmissionException(
                                                jobID,
                                                "Failed to find the associated application for the job. This suggests the job is submitted through an unsupported or incomplete path."));
                            } else {
                                return internalSubmitJob(executionPlan);
                            }
                        },
                        getMainThreadExecutor(jobID));
    }

    @Override
    public CompletableFuture<Acknowledge> recoverJob(JobID jobId, Duration timeout) {
        try (MdcCloseable ignored = MdcUtils.withContext(MdcUtils.asContextData(jobId))) {
            log.info("Received job recovery request for job {}.", jobId);
        }
        final ExecutionPlan executionPlan = suspendedJobs.remove(jobId);
        if (executionPlan == null) {
            return FutureUtils.completedExceptionally(
                    new JobSubmissionException(jobId, "Cannot find the recovered job."));
        }

        final ApplicationID applicationId = executionPlan.getApplicationId().orElse(null);
        if (applicationId == null || !suspendedJobIdsByApplicationId.containsKey(applicationId)) {
            return FutureUtils.completedExceptionally(
                    new JobSubmissionException(
                            jobId,
                            "Cannot find the associated application for the recovered job."));
        }

        runRecoveredJob(executionPlan, false);

        Set<JobID> jobIds = suspendedJobIdsByApplicationId.get(applicationId);
        jobIds.remove(jobId);
        if (jobIds.isEmpty()) {
            suspendedJobIdsByApplicationId.remove(applicationId);
        }

        return CompletableFuture.completedFuture(Acknowledge.get());
    }

    @Override
    public CompletableFuture<Acknowledge> submitFailedJob(
            JobID jobId, String jobName, Throwable exception) {
        final ArchivedExecutionGraph archivedExecutionGraph =
                ArchivedExecutionGraph.createSparseArchivedExecutionGraph(
                        jobId,
                        jobName,
                        JobStatus.FAILED,
                        null,
                        exception,
                        null,
                        System.currentTimeMillis());
        ExecutionGraphInfo executionGraphInfo = new ExecutionGraphInfo(archivedExecutionGraph);
        writeToExecutionGraphInfoStore(executionGraphInfo);
        return archiveExecutionGraphToHistoryServer(executionGraphInfo);
    }

    @Override
    public CompletableFuture<Acknowledge> submitApplication(
            AbstractApplication application, Duration timeout) {
        final ApplicationID applicationId = application.getApplicationId();
        log.info(
                "Received application submission '{}' ({}).", application.getName(), applicationId);
        return applicationResultStore
                .hasApplicationResultEntryAsync(applicationId)
                .thenComposeAsync(
                        isTerminated -> {
                            if (isTerminated) {
                                log.warn(
                                        "Ignoring application submission '{}' ({}) because the application already "
                                                + "reached a terminal state.",
                                        application.getName(),
                                        applicationId);
                                return FutureUtils.completedExceptionally(
                                        new DuplicateApplicationSubmissionException(applicationId));
                            } else if (applications.containsKey(applicationId)
                                    || archivedApplicationStore.get(applicationId).isPresent()) {
                                log.warn("Application with id {} already exists.", applicationId);
                                return FutureUtils.completedExceptionally(
                                        new DuplicateApplicationSubmissionException(applicationId));
                            }

                            Optional<ApplicationStoreEntry> optionalApplicationStoreEntry =
                                    application.getApplicationStoreEntry();
                            if (optionalApplicationStoreEntry.isPresent()) {
                                try {
                                    applicationWriter.putApplication(
                                            optionalApplicationStoreEntry.get());
                                } catch (Exception e) {
                                    String msg =
                                            String.format(
                                                    "Could not persist application %s to the ApplicationStore.",
                                                    applicationId);
                                    log.warn(msg, e);
                                    return FutureUtils.completedExceptionally(
                                            new RuntimeException(msg, e));
                                }
                            }

                            return internalSubmitApplication(application);
                        },
                        getMainThreadExecutor());
    }

    /** This method must be called from the main thread. */
    private CompletableFuture<Acknowledge> internalSubmitApplication(
            AbstractApplication application) {
        final ApplicationID applicationId = application.getApplicationId();
        log.info("Submitting application '{}' ({}).", application.getName(), applicationId);

        applications.put(applicationId, application);
        application.registerStatusListener(this);
        applicationCreateDirtyResultFutures.put(applicationId, new CompletableFuture<>());
        applicationTerminationFutures.put(applicationId, new CompletableFuture<>());

        // cleanup dirty job results by creating a JobManagerRunner during application submission to
        // ensure that the JobClient is available when the application execution skips resubmitting
        // already-terminated jobs and retrieve the JobClient directly.
        Collection<JobResult> dirtyJobResults =
                recoveredDirtyJobResultsByApplicationId.remove(applicationId);
        if (dirtyJobResults != null) {
            dirtyJobResults.forEach(this::runJobWithCleanupRunner);
        }

        return application.execute(
                getSelfGateway(DispatcherGateway.class),
                getRpcService().getScheduledExecutor(),
                getMainThreadExecutor(),
                this::onFatalError);
    }

    @Override
    public void notifyApplicationStatusChange(
            ApplicationID applicationId, ApplicationState newStatus) {
        if (newStatus.isTerminalState()) {
            checkState(
                    applications.containsKey(applicationId),
                    "Application %s does not exist.",
                    applicationId);
            checkState(
                    !applicationTerminationFutures.get(applicationId).isDone(),
                    "The application (" + applicationId + ") has already terminated.");

            AbstractApplication application = applications.get(applicationId);

            // Step 1: cleanup remaining suspended jobs for the application
            cleanupRemainingSuspendedJobs(applicationId);

            // Step 2: finalize the archived application after all jobs are marked as terminated
            CompletableFuture<ArchivedApplication> applicationArchivingFuture =
                    FutureUtils.waitForAll(
                                    application.getJobs().stream()
                                            .map(jobCreateDirtyResultFutures::get)
                                            .collect(Collectors.toList()))
                            .thenComposeAsync(
                                    ignored -> {
                                        final ArchivedApplication archivedApplication =
                                                finalizeArchivedApplication(application, newStatus);
                                        applications.remove(applicationId);
                                        application
                                                .getJobs()
                                                .forEach(jobCreateDirtyResultFutures::remove);

                                        writeToArchivedApplicationStore(archivedApplication);

                                        return historyServerArchivist
                                                .archiveApplication(archivedApplication)
                                                .exceptionally(
                                                        throwable -> {
                                                            log.info(
                                                                    "Could not archive completed application ({}) to the history server.",
                                                                    applicationId,
                                                                    throwable);
                                                            return null;
                                                        })
                                                .thenApply(ack -> archivedApplication);
                                    },
                                    getMainThreadExecutor());

            // Step 3: create a dirty result for the application
            CompletableFuture<?> applicationDirtyResultFuture =
                    applicationArchivingFuture.thenCompose(
                            this::registerGloballyTerminatedApplicationInApplicationResultStore);

            // Step 4: perform application cleanup and mark result clean after all cleanup
            // (including job cleanup) is done
            applicationDirtyResultFuture.thenComposeAsync(
                    ignored -> removeApplication(applicationId, application.getJobs()),
                    getMainThreadExecutor());
        }
    }

    private void cleanupRemainingSuspendedJobs(ApplicationID applicationId) {
        Set<JobID> remainingSuspendedJobIds = suspendedJobIdsByApplicationId.remove(applicationId);
        if (remainingSuspendedJobIds != null) {
            for (JobID jobId : remainingSuspendedJobIds) {
                final ExecutionPlan executionPlan = suspendedJobs.remove(jobId);
                checkNotNull(executionPlan);

                final JobResult jobResult =
                        new JobResult.Builder()
                                .jobId(jobId)
                                .jobStatus(JobStatus.FAILED)
                                .netRuntime(0)
                                .serializedThrowable(
                                        new SerializedThrowable(
                                                new FlinkException("Job recovery is not needed.")))
                                .jobName(executionPlan.getName())
                                .applicationId(applicationId)
                                .build();
                runJobWithCleanupRunner(jobResult);
            }
        }
    }

    private ArchivedApplication finalizeArchivedApplication(
            AbstractApplication application, ApplicationState status) {
        final ApplicationID applicationId = application.getApplicationId();

        log.info("Archiving application ({}) with terminal state {}.", applicationId, status);

        long[] stateTimestamps = new long[ApplicationState.values().length];
        for (ApplicationState applicationState : ApplicationState.values()) {
            final int ordinal = applicationState.ordinal();
            stateTimestamps[ordinal] = application.getStatusTimestamp(applicationState);
        }

        final Map<JobID, ExecutionGraphInfo> jobs = new HashMap<>(application.getJobs().size());

        for (JobID jobId : application.getJobs()) {
            ExecutionGraphInfo executionGraphInfo =
                    checkNotNull(
                            partialExecutionGraphInfoStore.remove(jobId),
                            "ExecutionGraphInfo for job %s does not exist.",
                            jobId);
            jobs.put(jobId, executionGraphInfo);
        }

        // record job exception for SingleJobApplication
        if (application instanceof SingleJobApplication) {
            jobs.values()
                    .forEach(
                            executionGraphInfo -> {
                                ErrorInfo errorInfo =
                                        executionGraphInfo
                                                .getArchivedExecutionGraph()
                                                .getFailureInfo();
                                if (errorInfo != null) {
                                    application.addExceptionHistoryEntry(
                                            errorInfo.getException(),
                                            executionGraphInfo.getJobId());
                                }
                            });
        }

        return new ArchivedApplication(
                applicationId,
                application.getName(),
                status,
                stateTimestamps,
                jobs,
                application.getExceptionHistory());
    }

    private void writeToArchivedApplicationStore(ArchivedApplication archivedApplication) {
        try {
            archivedApplicationStore.put(archivedApplication);
        } catch (IOException e) {
            log.info(
                    "Could not store completed application {}({}).",
                    archivedApplication.getApplicationName(),
                    archivedApplication.getApplicationId(),
                    e);
        }
    }

    private CompletableFuture<?> registerGloballyTerminatedApplicationInApplicationResultStore(
            ArchivedApplication application) {
        final ApplicationID applicationId = application.getApplicationId();

        return applicationResultStore
                .hasCleanApplicationResultEntryAsync(applicationId)
                .thenCompose(
                        hasCleanResult -> {
                            if (hasCleanResult) {
                                log.warn(
                                        "Application {} is already marked as clean but clean up was triggered again.",
                                        applicationId);
                                return FutureUtils.completedVoidFuture();
                            }

                            return applicationResultStore
                                    .hasDirtyApplicationResultEntryAsync(applicationId)
                                    .thenCompose(
                                            hasDirtyResult -> {
                                                if (hasDirtyResult) {
                                                    return FutureUtils.completedVoidFuture();
                                                }

                                                return applicationResultStore
                                                        .createDirtyResultAsync(
                                                                new ApplicationResultEntry(
                                                                        ApplicationResult
                                                                                .createFrom(
                                                                                        application)));
                                            });
                        })
                .handleAsync(
                        (ignored, error) -> {
                            if (error != null) {
                                fatalErrorHandler.onFatalError(
                                        new FlinkException(
                                                String.format(
                                                        "The application %s couldn't be marked as pre-cleanup finished in ApplicationResultStore.",
                                                        applicationId),
                                                error));
                            } else {
                                applicationCreateDirtyResultFutures
                                        .get(applicationId)
                                        .complete(null);
                            }
                            return null;
                        },
                        getMainThreadExecutor());
    }

    private CompletableFuture<Void> removeApplication(
            ApplicationID applicationId, Collection<JobID> jobs) {
        return applicationResourceCleaner
                .cleanupAsync(applicationId)
                .thenCompose(
                        unused ->
                                FutureUtils.waitForAll(
                                        jobs.stream()
                                                .map(jobMarkResultCleanFutures::get)
                                                .collect(Collectors.toList())))
                .thenCompose(
                        unused -> {
                            jobs.forEach(jobMarkResultCleanFutures::remove);
                            return applicationResultStore.markResultAsCleanAsync(applicationId);
                        })
                .handle(
                        (ignored, t) -> {
                            if (t == null) {
                                log.debug(
                                        "Cleanup for the application {} has finished. Application has been marked as clean.",
                                        applicationId);
                            } else {
                                log.warn(
                                        "Could not properly mark application {} result as clean.",
                                        applicationId,
                                        t);
                            }
                            return null;
                        })
                .thenRunAsync(
                        () -> applicationTerminationFutures.remove(applicationId).complete(null),
                        getMainThreadExecutor());
    }

    @VisibleForTesting
    Map<ApplicationID, AbstractApplication> getApplications() {
        return applications;
    }

    @VisibleForTesting
    CompletableFuture<?> getApplicationTerminationFuture(ApplicationID applicationId) {
        return applicationTerminationFutures.get(applicationId);
    }

    @VisibleForTesting
    Map<JobID, ExecutionPlan> getSuspendedJobs() {
        return suspendedJobs;
    }

    @VisibleForTesting
    Map<ApplicationID, Set<JobID>> getSuspendedJobIdsByApplicationId() {
        return suspendedJobIdsByApplicationId;
    }

    @VisibleForTesting
    Map<ApplicationID, Collection<JobResult>> getRecoveredDirtyJobResultsByApplicationId() {
        return recoveredDirtyJobResultsByApplicationId;
    }

    /**
     * Checks whether the given job has already been executed.
     *
     * @param jobId identifying the submitted job
     * @return a successfully completed future with {@code true} if the job has already finished,
     *     either successfully or as a failure
     */
    private CompletableFuture<Boolean> isInGloballyTerminalState(JobID jobId) {
        return jobResultStore.hasJobResultEntryAsync(jobId);
    }

    private CompletableFuture<Acknowledge> internalSubmitJob(ExecutionPlan executionPlan) {
        final JobID jobId = executionPlan.getJobID();

        final Map<String, String> parallelismOverrides =
                JobVertexParallelismOverrides.merge(
                        configuration, executionPlan.getJobConfiguration());
        if (!parallelismOverrides.isEmpty()) {
            final Map<JobVertexID, String> overridesByJobVertexId =
                    JobVertexParallelismOverrides.byJobVertexId(parallelismOverrides);
            log.info(
                    "Resolved {} for job {} to {}.",
                    PipelineOptions.PARALLELISM_OVERRIDES.key(),
                    jobId,
                    overridesByJobVertexId);
            try {
                // The job's own entries are checked for both plan types, so the client gets the
                // same error either way; a cluster entry only fails a job that has its vertex.
                JobVertexParallelismOverrides.checkValues(
                        executionPlan
                                .getJobConfiguration()
                                .get(PipelineOptions.PARALLELISM_OVERRIDES));
                if (executionPlan instanceof JobGraph) {
                    applyParallelismOverrides((JobGraph) executionPlan, overridesByJobVertexId);
                }
            } catch (IllegalArgumentException e) {
                return FutureUtils.completedExceptionally(
                        new JobSubmissionException(jobId, e.getMessage(), e));
            }
            if (!(executionPlan instanceof JobGraph)) {
                // The generator applies the map in the job master; keeping it in the plan makes a
                // recovery replay the same overrides as for a JobGraph changed here.
                executionPlan
                        .getJobConfiguration()
                        .set(
                                PipelineOptions.PARALLELISM_OVERRIDES,
                                JobVertexParallelismOverrides.toConfigurationValue(
                                        overridesByJobVertexId));
            }
        }

        final String jobName = executionPlan.getName();
        final ApplicationID applicationId = executionPlan.getApplicationId().orElse(null);

        JobMdcRegistry.registerOrClear(jobId, executionPlan.getJobConfiguration());
        log.info(
                "Submitting job '{}' ({}) with associated application ({}).",
                jobName,
                jobId,
                applicationId);

        // track as an outstanding job
        submittedAndWaitingTerminationJobIDs.add(jobId);

        return waitForTerminatingJob(jobId, executionPlan, this::persistAndRunJob)
                .handle((ignored, throwable) -> handleTermination(jobId, throwable))
                .thenCompose(Function.identity())
                .whenComplete(
                        (ignored, throwable) ->
                                // job is done processing, whether failed or finished
                                submittedAndWaitingTerminationJobIDs.remove(jobId));
    }

    private void associateJobWithApplication(JobID jobId, ApplicationID applicationId) {
        checkNotNull(applicationId);
        checkState(applications.containsKey(applicationId));

        applications.get(applicationId).addJob(jobId);
    }

    private CompletableFuture<Acknowledge> handleTermination(
            JobID jobId, @Nullable Throwable terminationThrowable) {
        if (terminationThrowable != null) {
            return globalResourceCleaner
                    .cleanupAsync(jobId)
                    .handleAsync(
                            (ignored, cleanupThrowable) -> {
                                if (cleanupThrowable != null) {
                                    log.warn(
                                            "Cleanup didn't succeed after job submission failed for job {}.",
                                            jobId,
                                            cleanupThrowable);
                                    terminationThrowable.addSuppressed(cleanupThrowable);
                                }
                                ClusterEntryPointExceptionUtils.tryEnrichClusterEntryPointError(
                                        terminationThrowable);
                                final Throwable strippedThrowable =
                                        ExceptionUtils.stripCompletionException(
                                                terminationThrowable);
                                log.error("Failed to submit job {}.", jobId, strippedThrowable);
                                JobMdcRegistry.unregister(jobId);
                                throw new CompletionException(
                                        new JobSubmissionException(
                                                jobId, "Failed to submit job.", strippedThrowable));
                            },
                            getMainThreadExecutor(jobId));
        }
        return CompletableFuture.completedFuture(Acknowledge.get());
    }

    private void persistAndRunJob(ExecutionPlan executionPlan) throws Exception {
        executionPlanWriter.putExecutionPlan(executionPlan);
        initJobClientExpiredTime(executionPlan);
        runJob(
                createJobMasterRunner(executionPlan),
                ExecutionType.SUBMISSION,
                executionPlan.getApplicationId().orElse(null));
    }

    private JobManagerRunner createJobMasterRunner(ExecutionPlan executionPlan) throws Exception {
        checkState(!jobManagerRunnerRegistry.isRegistered(executionPlan.getJobID()));

        JobStatusListener jobStatusListener = null;
        Optional<AbstractApplication> optionalApplication =
                executionPlan.getApplicationId().map(applications::get);
        if (optionalApplication.isPresent()) {
            AbstractApplication application = optionalApplication.get();
            if (application instanceof SingleJobApplication) {
                jobStatusListener = (JobStatusListener) application;
            }
        }

        return jobManagerRunnerFactory.createJobManagerRunner(
                executionPlan,
                configuration,
                getRpcService(),
                highAvailabilityServices,
                heartbeatServices,
                jobManagerSharedServices,
                new DefaultJobManagerJobMetricGroupFactory(jobManagerMetricGroup),
                fatalErrorHandler,
                failureEnrichers,
                jobStatusListener,
                System.currentTimeMillis());
    }

    private JobManagerRunner createJobCleanupRunner(JobResult dirtyJobResult) throws Exception {
        checkState(!jobManagerRunnerRegistry.isRegistered(dirtyJobResult.getJobId()));
        return cleanupRunnerFactory.create(
                dirtyJobResult,
                highAvailabilityServices.getCheckpointRecoveryFactory(),
                configuration,
                getIoExecutor(dirtyJobResult.getJobId()));
    }

    private void runJob(
            JobManagerRunner jobManagerRunner,
            ExecutionType executionType,
            ApplicationID applicationId)
            throws Exception {
        runJob(jobManagerRunner, executionType, applicationId, true);
    }

    private void runJob(
            JobManagerRunner jobManagerRunner,
            ExecutionType executionType,
            ApplicationID applicationId,
            boolean associateJobWithApplication)
            throws Exception {
        jobManagerRunner.start();
        jobManagerRunnerRegistry.register(jobManagerRunner);

        final JobID jobId = jobManagerRunner.getJobID();

        jobCreateDirtyResultFutures.put(jobId, new CompletableFuture<>());
        jobMarkResultCleanFutures.put(jobId, new CompletableFuture<>());
        jobIdsToApplicationIds.put(jobId, applicationId);

        if (associateJobWithApplication) {
            associateJobWithApplication(jobId, applicationId);
        }

        final CompletableFuture<CleanupJobState> cleanupJobStateFuture =
                jobManagerRunner
                        .getResultFuture()
                        .handleAsync(
                                (jobManagerRunnerResult, throwable) -> {
                                    checkState(
                                            jobManagerRunnerRegistry.isRegistered(jobId)
                                                    && jobManagerRunnerRegistry.get(jobId)
                                                            == jobManagerRunner,
                                            "The job entry in runningJobs must be bound to the lifetime of the JobManagerRunner.");

                                    if (jobManagerRunnerResult != null) {
                                        return handleJobManagerRunnerResult(
                                                jobManagerRunnerResult, executionType);
                                    } else {
                                        return CompletableFuture.completedFuture(
                                                jobManagerRunnerFailed(
                                                        jobId, JobStatus.FAILED, throwable));
                                    }
                                },
                                getMainThreadExecutor(jobId))
                        .thenCompose(Function.identity());

        final CompletableFuture<Void> jobTerminationFuture =
                cleanupJobStateFuture.thenCompose(
                        cleanupJobState ->
                                removeJob(jobId, cleanupJobState)
                                        .exceptionally(
                                                throwable ->
                                                        logCleanupErrorWarning(jobId, throwable)));

        FutureUtils.handleUncaughtException(
                jobTerminationFuture,
                (thread, throwable) -> fatalErrorHandler.onFatalError(throwable));
        registerJobManagerRunnerTerminationFuture(jobId, jobTerminationFuture);
        jobTerminationFuture.whenComplete(
                (ignored, ignoredThrowable) -> JobMdcRegistry.unregister(jobId));
    }

    @Nullable
    private Void logCleanupErrorWarning(JobID jobId, Throwable cleanupError) {
        log.warn(
                "The cleanup of job {} failed. The job's artifacts in the different directories ('{}', '{}', '{}') and its JobResultStore entry in '{}' (in HA mode) should be checked for manual cleanup.",
                jobId,
                configuration.get(HighAvailabilityOptions.HA_STORAGE_PATH),
                configuration.get(BlobServerOptions.STORAGE_DIRECTORY),
                configuration.get(CheckpointingOptions.CHECKPOINTS_DIRECTORY),
                configuration.get(JobResultStoreOptions.STORAGE_PATH),
                cleanupError);
        return null;
    }

    private CompletableFuture<CleanupJobState> handleJobManagerRunnerResult(
            JobManagerRunnerResult jobManagerRunnerResult, ExecutionType executionType) {
        if (jobManagerRunnerResult.isInitializationFailure()
                && executionType == ExecutionType.RECOVERY) {
            // fail fatally to make the Dispatcher fail-over and recover all jobs once more (which
            // can only happen in HA mode)
            return CompletableFuture.completedFuture(
                    jobManagerRunnerFailed(
                            jobManagerRunnerResult.getExecutionGraphInfo().getJobId(),
                            JobStatus.INITIALIZING,
                            jobManagerRunnerResult.getInitializationFailure()));
        }
        return jobReachedTerminalState(jobManagerRunnerResult.getExecutionGraphInfo());
    }

    private static class CleanupJobState {

        private final boolean globalCleanup;
        private final JobStatus jobStatus;

        public static CleanupJobState localCleanup(JobStatus jobStatus) {
            return new CleanupJobState(false, jobStatus);
        }

        public static CleanupJobState globalCleanup(JobStatus jobStatus) {
            return new CleanupJobState(true, jobStatus);
        }

        private CleanupJobState(boolean globalCleanup, JobStatus jobStatus) {
            this.globalCleanup = globalCleanup;
            this.jobStatus = jobStatus;
        }

        public boolean isGlobalCleanup() {
            return globalCleanup;
        }

        public JobStatus getJobStatus() {
            return jobStatus;
        }
    }

    private CleanupJobState jobManagerRunnerFailed(
            JobID jobId, JobStatus jobStatus, Throwable throwable) {
        jobMasterFailed(jobId, throwable);
        return CleanupJobState.localCleanup(jobStatus);
    }

    @Override
    public CompletableFuture<Collection<JobID>> listJobs(Duration timeout) {
        return CompletableFuture.completedFuture(
                Collections.unmodifiableSet(jobManagerRunnerRegistry.getRunningJobIds()));
    }

    @Override
    public CompletableFuture<Acknowledge> disposeSavepoint(String savepointPath, Duration timeout) {
        final ClassLoader classLoader = Thread.currentThread().getContextClassLoader();

        return CompletableFuture.supplyAsync(
                () -> {
                    log.info("Disposing savepoint {}.", savepointPath);

                    try {
                        Checkpoints.disposeSavepoint(
                                savepointPath, configuration, classLoader, log);
                    } catch (IOException | FlinkException e) {
                        throw new CompletionException(
                                new FlinkException(
                                        String.format(
                                                "Could not dispose savepoint %s.", savepointPath),
                                        e));
                    }

                    return Acknowledge.get();
                },
                jobManagerSharedServices.getIoExecutor());
    }

    @Override
    public CompletableFuture<Acknowledge> cancelJob(JobID jobId, Duration timeout) {
        Optional<JobManagerRunner> maybeJob = getJobManagerRunner(jobId);

        if (maybeJob.isPresent()) {
            return maybeJob.get().cancel(timeout);
        }

        final Optional<ExecutionGraphInfo> optionalExecutionGraphInfo =
                getExecutionGraphInfoFromStore(jobId);
        if (optionalExecutionGraphInfo.isPresent()) {
            final ExecutionGraphInfo executionGraphInfo = optionalExecutionGraphInfo.get();
            final JobStatus jobStatus = executionGraphInfo.getArchivedExecutionGraph().getState();
            if (jobStatus == JobStatus.CANCELED) {
                return CompletableFuture.completedFuture(Acknowledge.get());
            } else {
                return FutureUtils.completedExceptionally(
                        new FlinkJobTerminatedWithoutCancellationException(jobId, jobStatus));
            }
        }

        log.debug("Dispatcher is unable to cancel job {}: not found", jobId);
        return FutureUtils.completedExceptionally(new FlinkJobNotFoundException(jobId));
    }

    @Override
    public CompletableFuture<Acknowledge> cancelApplication(
            ApplicationID applicationId, Duration timeout) {
        if (!applications.containsKey(applicationId)) {
            return FutureUtils.completedExceptionally(
                    new FlinkApplicationNotFoundException(applicationId));
        }
        AbstractApplication application = applications.get(applicationId);
        ApplicationState current = application.getApplicationStatus();
        if (current.isTerminalState()) {
            if (current == ApplicationState.CANCELED) {
                return CompletableFuture.completedFuture(Acknowledge.get());
            } else {
                return FutureUtils.completedExceptionally(
                        new FlinkApplicationTerminatedWithoutCancellationException(
                                applicationId, current));
            }
        }
        applications.get(applicationId).cancel();
        return CompletableFuture.completedFuture(Acknowledge.get());
    }

    @Override
    public CompletableFuture<ClusterOverview> requestClusterOverview(Duration timeout) {
        CompletableFuture<ResourceOverview> taskManagerOverviewFuture =
                runResourceManagerCommand(
                        resourceManagerGateway ->
                                resourceManagerGateway.requestResourceOverview(timeout));

        CompletableFuture<Collection<JobStatus>> allJobsFuture =
                FutureUtils.combineAll(
                        queryJobMastersForInformation(
                                jobManagerRunner -> jobManagerRunner.requestJobStatus(timeout)));

        final JobsOverview completedJobsOverview = getCompletedJobsOverview();

        return allJobsFuture.thenCombine(
                taskManagerOverviewFuture,
                (Collection<JobStatus> runningJobsStatus, ResourceOverview resourceOverview) -> {
                    final JobsOverview allJobsOverview =
                            JobsOverview.create(runningJobsStatus).combine(completedJobsOverview);
                    return new ClusterOverview(resourceOverview, allJobsOverview);
                });
    }

    private JobsOverview getCompletedJobsOverview() {
        Collection<JobStatus> allJobStatus =
                getPartialExecutionGraphInfo()
                        .map(ExecutionGraphInfo::getArchivedExecutionGraph)
                        .map(ArchivedExecutionGraph::getState)
                        .collect(Collectors.toList());
        return JobsOverview.create(allJobStatus)
                .combine(archivedApplicationStore.getJobsOverview());
    }

    @Override
    public CompletableFuture<MultipleJobsDetails> requestMultipleJobDetails(Duration timeout) {
        CompletableFuture<Collection<JobDetails>> combinedJobDetails =
                FutureUtils.combineAll(
                        queryJobMastersForInformation(
                                jobManagerRunner -> jobManagerRunner.requestJobDetails(timeout)));

        final Collection<JobDetails> completedJobDetails = getCompletedJobDetails();

        return combinedJobDetails.thenApply(
                (Collection<JobDetails> runningJobDetails) -> {
                    final Map<JobID, JobDetails> deduplicatedJobs = new HashMap<>();

                    completedJobDetails.forEach(job -> deduplicatedJobs.put(job.getJobId(), job));
                    runningJobDetails.forEach(job -> deduplicatedJobs.put(job.getJobId(), job));
                    Collection<JobDetails> orderedDeduplicatedJobs =
                            deduplicatedJobs.values().stream()
                                    .sorted(
                                            (jd1, jd2) ->
                                                    jd1.getStartTime() == jd2.getStartTime()
                                                            ? jd1.getJobId()
                                                                    .compareTo(jd2.getJobId())
                                                            : Long.compare(
                                                                    jd2.getStartTime(),
                                                                    jd1.getStartTime()))
                                    .collect(Collectors.toList());

                    return new MultipleJobsDetails(orderedDeduplicatedJobs);
                });
    }

    private Collection<JobDetails> getCompletedJobDetails() {
        return Stream.concat(
                        getPartialExecutionGraphInfo().map(JobDetails::createDetailsForJob),
                        archivedApplicationStore.getJobDetails().stream())
                .collect(Collectors.toList());
    }

    private Stream<ExecutionGraphInfo> getPartialExecutionGraphInfo() {
        return partialExecutionGraphInfoStore.values().stream();
    }

    @Override
    public CompletableFuture<MultipleApplicationsDetails> requestMultipleApplicationDetails(
            Duration timeout) {
        List<CompletableFuture<ApplicationDetails>> applicationDetailsFutures =
                applications.values().stream()
                        .map(
                                application ->
                                        requestApplication(application, timeout)
                                                .thenApply(
                                                        ApplicationDetails
                                                                ::fromArchivedApplication))
                        .collect(Collectors.toList());

        final Collection<ApplicationDetails> completedApplicationDetails =
                archivedApplicationStore.getApplicationDetails();

        return FutureUtils.combineAll(applicationDetailsFutures)
                .thenCompose(
                        runningApplicationDetails -> {
                            Collection<ApplicationDetails> combinedApplicationDetails =
                                    Stream.concat(
                                                    runningApplicationDetails.stream(),
                                                    completedApplicationDetails.stream())
                                            .collect(Collectors.toList());
                            return CompletableFuture.completedFuture(
                                    new MultipleApplicationsDetails(combinedApplicationDetails));
                        });
    }

    @Override
    public CompletableFuture<ArchivedApplication> requestApplication(
            ApplicationID applicationId, Duration timeout) {
        if (applications.containsKey(applicationId)) {
            return requestApplication(applications.get(applicationId), timeout);
        }

        // is it a completed application?
        return archivedApplicationStore
                .get(applicationId)
                .map(CompletableFuture::completedFuture)
                .orElseGet(
                        () ->
                                FutureUtils.completedExceptionally(
                                        new FlinkApplicationNotFoundException(applicationId)));
    }

    private CompletableFuture<ArchivedApplication> requestApplication(
            AbstractApplication application, Duration timeout) {
        long[] stateTimestamps = new long[ApplicationState.values().length];
        for (ApplicationState applicationState : ApplicationState.values()) {
            final int ordinal = applicationState.ordinal();
            stateTimestamps[ordinal] = application.getStatusTimestamp(applicationState);
        }

        List<CompletableFuture<ExecutionGraphInfo>> jobFutures =
                application.getJobs().stream()
                        .map(jobId -> requestExecutionGraphInfo(jobId, timeout))
                        .collect(Collectors.toList());

        return FutureUtils.combineAll(jobFutures)
                .thenCompose(
                        combinedJobs ->
                                CompletableFuture.completedFuture(
                                        new ArchivedApplication(
                                                application.getApplicationId(),
                                                application.getName(),
                                                application.getApplicationStatus(),
                                                stateTimestamps,
                                                combinedJobs.stream()
                                                        .collect(
                                                                Collectors.toMap(
                                                                        ExecutionGraphInfo
                                                                                ::getJobId,
                                                                        executionGraphInfo ->
                                                                                executionGraphInfo)),
                                                application.getExceptionHistory())));
    }

    @Override
    public CompletableFuture<JobStatus> requestJobStatus(JobID jobId, Duration timeout) {
        Optional<JobManagerRunner> maybeJob = getJobManagerRunner(jobId);
        return maybeJob.map(job -> job.requestJobStatus(timeout))
                .orElseGet(
                        () -> {
                            // is it a completed job?
                            final Optional<JobDetails> optionalJobDetails =
                                    getExecutionGraphInfoFromStore(jobId)
                                            .map(JobDetails::createDetailsForJob);
                            return optionalJobDetails
                                    .map(
                                            jobDetails ->
                                                    CompletableFuture.completedFuture(
                                                            jobDetails.getStatus()))
                                    .orElseGet(
                                            () ->
                                                    FutureUtils.completedExceptionally(
                                                            new FlinkJobNotFoundException(jobId)));
                        });
    }

    @Override
    public CompletableFuture<ExecutionGraphInfo> requestExecutionGraphInfo(
            JobID jobId, Duration timeout) {
        Optional<JobManagerRunner> maybeJob = getJobManagerRunner(jobId);
        return maybeJob.map(job -> job.requestJob(timeout))
                .orElse(FutureUtils.completedExceptionally(new FlinkJobNotFoundException(jobId)))
                .exceptionally(t -> getExecutionGraphInfoFromStore(t, jobId));
    }

    private ExecutionGraphInfo getExecutionGraphInfoFromStore(Throwable t, JobID jobId) {
        // check whether it is a completed job
        Optional<ExecutionGraphInfo> optionalExecutionGraphInfo =
                getExecutionGraphInfoFromStore(jobId);
        if (optionalExecutionGraphInfo.isPresent()) {
            return optionalExecutionGraphInfo.get();
        }

        throw new CompletionException(ExceptionUtils.stripCompletionException(t));
    }

    private Optional<ExecutionGraphInfo> getExecutionGraphInfoFromStore(JobID jobId) {
        final ExecutionGraphInfo executionGraphInfo = partialExecutionGraphInfoStore.get(jobId);
        if (executionGraphInfo != null) {
            return Optional.of(executionGraphInfo);
        }

        // check whether the job belongs to a completed application
        return archivedApplicationStore.getExecutionGraphInfo(jobId);
    }

    @Override
    public CompletableFuture<CheckpointStatsSnapshot> requestCheckpointStats(
            JobID jobId, Duration timeout) {
        return performOperationOnJobMasterGateway(
                        jobId, gateway -> gateway.requestCheckpointStats(timeout))
                .exceptionally(
                        t ->
                                getExecutionGraphInfoFromStore(t, jobId)
                                        .getArchivedExecutionGraph()
                                        .getCheckpointStatsSnapshot());
    }

    @Override
    public CompletableFuture<JobResult> requestJobResult(JobID jobId, Duration timeout) {
        if (!jobManagerRunnerRegistry.isRegistered(jobId)) {
            final Optional<ExecutionGraphInfo> optionalExecutionGraphInfo =
                    getExecutionGraphInfoFromStore(jobId);

            return optionalExecutionGraphInfo
                    .map(
                            executionGraphInfo ->
                                    CompletableFuture.completedFuture(
                                            JobResult.createFrom(
                                                    executionGraphInfo
                                                            .getArchivedExecutionGraph())))
                    .orElseGet(
                            () ->
                                    FutureUtils.completedExceptionally(
                                            new FlinkJobNotFoundException(jobId)));
        }

        final JobManagerRunner jobManagerRunner = jobManagerRunnerRegistry.get(jobId);
        return jobManagerRunner
                .getResultFuture()
                .thenApply(
                        jobManagerRunnerResult ->
                                JobResult.createFrom(
                                        jobManagerRunnerResult
                                                .getExecutionGraphInfo()
                                                .getArchivedExecutionGraph()));
    }

    @Override
    public CompletableFuture<Collection<String>> requestMetricQueryServiceAddresses(
            Duration timeout) {
        if (metricServiceQueryAddress != null) {
            return CompletableFuture.completedFuture(
                    Collections.singleton(metricServiceQueryAddress));
        } else {
            return CompletableFuture.completedFuture(Collections.emptyList());
        }
    }

    @Override
    public CompletableFuture<Collection<Tuple2<ResourceID, String>>>
            requestTaskManagerMetricQueryServiceAddresses(Duration timeout) {
        return runResourceManagerCommand(
                resourceManagerGateway ->
                        resourceManagerGateway.requestTaskManagerMetricQueryServiceAddresses(
                                timeout));
    }

    @Override
    public CompletableFuture<ThreadDumpInfo> requestThreadDump(
            ThreadDumpMode mode, Duration timeout) {
        final int stackTraceMaxDepth =
                configuration.get(ClusterOptions.THREAD_DUMP_STACKTRACE_MAX_DEPTH);
        final ThreadDumpMode resolvedMode =
                mode != null ? mode : configuration.get(ClusterOptions.THREAD_DUMP_DEFAULT_MODE);
        return CompletableFuture.supplyAsync(
                () -> ThreadDumpInfo.dumpAndCreate(stackTraceMaxDepth, resolvedMode), ioExecutor);
    }

    @Override
    public CompletableFuture<Integer> getBlobServerPort(Duration timeout) {
        return CompletableFuture.completedFuture(blobServer.getPort());
    }

    @Override
    public CompletableFuture<InetAddress> getBlobServerAddress(Duration timeout) {
        return CompletableFuture.completedFuture(blobServer.getAddress());
    }

    @Override
    public CompletableFuture<String> triggerCheckpoint(JobID jobID, Duration timeout) {
        return performOperationOnJobMasterGateway(
                jobID, gateway -> gateway.triggerCheckpoint(timeout));
    }

    @Override
    public CompletableFuture<Acknowledge> triggerCheckpoint(
            AsynchronousJobOperationKey operationKey,
            CheckpointType checkpointType,
            Duration timeout) {
        return dispatcherCachedOperationsHandler.triggerCheckpoint(
                operationKey, checkpointType, timeout);
    }

    @Override
    public CompletableFuture<OperationResult<Long>> getTriggeredCheckpointStatus(
            AsynchronousJobOperationKey operationKey) {
        return dispatcherCachedOperationsHandler.getCheckpointStatus(operationKey);
    }

    @Override
    public CompletableFuture<Long> triggerCheckpointAndGetCheckpointID(
            final JobID jobID, final CheckpointType checkpointType, final Duration timeout) {
        return performOperationOnJobMasterGateway(
                jobID,
                gateway ->
                        gateway.triggerCheckpoint(checkpointType, timeout)
                                .thenApply(CompletedCheckpoint::getCheckpointID));
    }

    @Override
    public CompletableFuture<Acknowledge> triggerSavepoint(
            final AsynchronousJobOperationKey operationKey,
            final String targetDirectory,
            SavepointFormatType formatType,
            final TriggerSavepointMode savepointMode,
            final Duration timeout) {
        return dispatcherCachedOperationsHandler.triggerSavepoint(
                operationKey, targetDirectory, formatType, savepointMode, timeout);
    }

    @Override
    public CompletableFuture<String> triggerSavepointAndGetLocation(
            JobID jobId,
            String targetDirectory,
            SavepointFormatType formatType,
            TriggerSavepointMode savepointMode,
            Duration timeout) {
        return performOperationOnJobMasterGateway(
                jobId,
                gateway ->
                        gateway.triggerSavepoint(
                                targetDirectory,
                                savepointMode.isTerminalMode(),
                                formatType,
                                timeout));
    }

    @Override
    public CompletableFuture<OperationResult<String>> getTriggeredSavepointStatus(
            AsynchronousJobOperationKey operationKey) {
        return dispatcherCachedOperationsHandler.getSavepointStatus(operationKey);
    }

    @Override
    public CompletableFuture<Acknowledge> stopWithSavepoint(
            AsynchronousJobOperationKey operationKey,
            String targetDirectory,
            SavepointFormatType formatType,
            TriggerSavepointMode savepointMode,
            final Duration timeout) {
        return dispatcherCachedOperationsHandler.stopWithSavepoint(
                operationKey, targetDirectory, formatType, savepointMode, timeout);
    }

    @Override
    public CompletableFuture<String> stopWithSavepointAndGetLocation(
            final JobID jobId,
            final String targetDirectory,
            final SavepointFormatType formatType,
            final TriggerSavepointMode savepointMode,
            final Duration timeout) {
        return performOperationOnJobMasterGateway(
                jobId,
                gateway ->
                        gateway.stopWithSavepoint(
                                targetDirectory,
                                formatType,
                                savepointMode.isTerminalMode(),
                                timeout));
    }

    @Override
    public CompletableFuture<Acknowledge> shutDownCluster() {
        return internalShutDownCluster(ApplicationStatus.SUCCEEDED, false);
    }

    @Override
    public CompletableFuture<Acknowledge> shutDownCluster(
            final ApplicationStatus applicationStatus) {
        return internalShutDownCluster(applicationStatus, true);
    }

    private CompletableFuture<Acknowledge> internalShutDownCluster(
            final ApplicationStatus applicationStatus, final boolean waitForAllTerminationFutures) {
        final CompletableFuture<Void> allJobsTerminationFuture =
                waitForAllTerminationFutures
                        ? FutureUtils.completeAll(jobManagerRunnerTerminationFutures.values())
                        : CompletableFuture.completedFuture(null);

        final CompletableFuture<Void> allApplicationsTerminationFuture =
                waitForAllTerminationFutures
                        ? FutureUtils.completeAll(applicationTerminationFutures.values())
                        : CompletableFuture.completedFuture(null);

        FutureUtils.runAfterwards(
                allJobsTerminationFuture,
                () ->
                        FutureUtils.runAfterwards(
                                allApplicationsTerminationFuture,
                                () -> shutDownFuture.complete(applicationStatus)));
        return CompletableFuture.completedFuture(Acknowledge.get());
    }

    @Override
    public CompletableFuture<CoordinationResponse> deliverCoordinationRequestToCoordinator(
            JobID jobId,
            String operatorUid,
            SerializedValue<CoordinationRequest> serializedRequest,
            Duration timeout) {
        // Convert operatorUid to OperatorID for querying.
        // This approach is feasible because an operator's OperatorID is derived from its UID, when
        // available.
        return performOperationOnJobMasterGateway(
                jobId,
                gateway ->
                        gateway.deliverCoordinationRequestToCoordinator(
                                StreamingJobGraphGenerator.generateOperatorID(operatorUid),
                                serializedRequest,
                                timeout));
    }

    @Override
    public CompletableFuture<Void> reportJobClientHeartbeat(
            JobID jobId, long expiredTimestamp, Duration timeout) {
        if (!getJobManagerRunner(jobId).isPresent()) {
            log.warn("Fail to find job {} for client.", jobId);
        } else {
            log.debug(
                    "Job {} receives client's heartbeat which expiredTimestamp is {}.",
                    jobId,
                    expiredTimestamp);
            jobClientExpiredTimestamp.put(jobId, expiredTimestamp);
        }
        return FutureUtils.completedVoidFuture();
    }

    private void checkJobClientAliveness() {
        setClientHeartbeatTimeoutForInitializedJob();

        long currentTimestamp = System.currentTimeMillis();
        Iterator<Map.Entry<JobID, Long>> iterator = jobClientExpiredTimestamp.entrySet().iterator();
        while (iterator.hasNext()) {
            Map.Entry<JobID, Long> entry = iterator.next();
            JobID jobID = entry.getKey();
            long expiredTimestamp = entry.getValue();

            if (!getJobManagerRunner(jobID).isPresent()) {
                iterator.remove();
            } else if (expiredTimestamp <= currentTimestamp) {
                log.warn(
                        "The heartbeat from the job client is timeout and cancel the job {}. "
                                + "You can adjust the heartbeat interval "
                                + "by 'client.heartbeat.interval' and the timeout "
                                + "by 'client.heartbeat.timeout'",
                        jobID);
                cancelJob(jobID, webTimeout);
            }
        }
    }

    @Override
    public CompletableFuture<JobResourceRequirements> requestJobResourceRequirements(JobID jobId) {
        return performOperationOnJobMasterGateway(
                jobId, JobMasterGateway::requestJobResourceRequirements);
    }

    @Override
    public CompletableFuture<Acknowledge> updateJobResourceRequirements(
            JobID jobId, JobResourceRequirements jobResourceRequirements) {
        if (!pendingJobResourceRequirementsUpdates.add(jobId)) {
            return FutureUtils.completedExceptionally(
                    new RestHandlerException(
                            "Another update to the job [%s] resource requirements is in progress.",
                            HttpResponseStatus.CONFLICT));
        }
        return performOperationOnJobMasterGateway(jobId, gateway -> gateway.requestJob(webTimeout))
                .thenApply(
                        job -> {
                            final Map<JobVertexID, Integer> maxParallelismPerJobVertex =
                                    new HashMap<>();
                            for (ArchivedExecutionJobVertex vertex :
                                    job.getArchivedExecutionGraph().getVerticesTopologically()) {
                                maxParallelismPerJobVertex.put(
                                        vertex.getJobVertexId(), vertex.getMaxParallelism());
                            }
                            return maxParallelismPerJobVertex;
                        })
                .thenAccept(
                        maxParallelismPerJobVertex ->
                                validateMaxParallelism(
                                        jobResourceRequirements, maxParallelismPerJobVertex))
                .thenRunAsync(
                        () -> {
                            try {
                                executionPlanWriter.putJobResourceRequirements(
                                        jobId, jobResourceRequirements);
                            } catch (Exception e) {
                                throw new CompletionException(
                                        new RestHandlerException(
                                                "The resource requirements could not be persisted and have not been applied. Please retry.",
                                                HttpResponseStatus.INTERNAL_SERVER_ERROR,
                                                e));
                            }
                        },
                        getIoExecutor(jobId))
                .thenComposeAsync(
                        ignored ->
                                performOperationOnJobMasterGateway(
                                        jobId,
                                        jobMasterGateway ->
                                                jobMasterGateway.updateJobResourceRequirements(
                                                        jobResourceRequirements)),
                        getMainThreadExecutor(jobId))
                .whenComplete(
                        (ack, error) -> {
                            if (error != null) {
                                log.debug(
                                        "Failed to update requirements for job {}.", jobId, error);
                            }
                            pendingJobResourceRequirementsUpdates.remove(jobId);
                        });
    }

    private static void validateMaxParallelism(
            JobResourceRequirements jobResourceRequirements,
            Map<JobVertexID, Integer> maxParallelismPerJobVertex) {

        final List<String> validationErrors =
                JobResourceRequirements.validate(
                        jobResourceRequirements, maxParallelismPerJobVertex);

        if (!validationErrors.isEmpty()) {
            throw new CompletionException(
                    new RestHandlerException(
                            validationErrors.stream()
                                    .collect(Collectors.joining(System.lineSeparator())),
                            HttpResponseStatus.BAD_REQUEST));
        }
    }

    private void setClientHeartbeatTimeoutForInitializedJob() {
        Iterator<Map.Entry<JobID, Long>> iterator =
                uninitializedJobClientHeartbeatTimeout.entrySet().iterator();
        while (iterator.hasNext()) {
            Map.Entry<JobID, Long> entry = iterator.next();
            JobID jobID = entry.getKey();
            Optional<JobManagerRunner> jobManagerRunnerOptional = getJobManagerRunner(jobID);
            if (!jobManagerRunnerOptional.isPresent()) {
                iterator.remove();
            } else if (jobManagerRunnerOptional.get().isInitialized()) {
                jobClientExpiredTimestamp.put(jobID, System.currentTimeMillis() + entry.getValue());
                iterator.remove();
            }
        }
    }

    @VisibleForTesting
    void registerJobManagerRunnerTerminationFuture(
            JobID jobId, CompletableFuture<Void> jobManagerRunnerTerminationFuture) {
        checkState(!jobManagerRunnerTerminationFutures.containsKey(jobId));
        jobManagerRunnerTerminationFutures.put(jobId, jobManagerRunnerTerminationFuture);

        // clean up the pending termination future
        jobManagerRunnerTerminationFuture.thenRunAsync(
                () -> {
                    final CompletableFuture<Void> terminationFuture =
                            jobManagerRunnerTerminationFutures.remove(jobId);

                    //noinspection ObjectEquality
                    if (terminationFuture != null
                            && terminationFuture != jobManagerRunnerTerminationFuture) {
                        jobManagerRunnerTerminationFutures.put(jobId, terminationFuture);
                    }
                },
                getMainThreadExecutor(jobId));
    }

    private CompletableFuture<Void> removeJob(JobID jobId, CleanupJobState cleanupJobState) {
        if (cleanupJobState.isGlobalCleanup()) {
            final ApplicationID applicationId = jobIdsToApplicationIds.remove(jobId);
            final CompletableFuture<?> applicationCreateDirtyResultFuture =
                    applicationCreateDirtyResultFutures.get(applicationId);

            // wait for the application dirty result creation before marking the job result as clean
            return globalResourceCleaner
                    .cleanupAsync(jobId)
                    .thenCompose(unused -> applicationCreateDirtyResultFuture)
                    .thenCompose(
                            unused -> {
                                applicationCreateDirtyResultFutures.remove(applicationId);
                                return jobResultStore.markResultAsCleanAsync(jobId);
                            })
                    .handle(
                            (unusedVoid, e) -> {
                                if (e == null) {
                                    log.debug(
                                            "Cleanup for the job '{}' has finished. Job has been marked as clean.",
                                            jobId);
                                    jobMarkResultCleanFutures.get(jobId).complete(null);
                                } else {
                                    log.warn(
                                            "Could not properly mark job {} result as clean.",
                                            jobId,
                                            e);
                                    jobMarkResultCleanFutures.get(jobId).completeExceptionally(e);
                                }
                                return null;
                            })
                    .thenRunAsync(
                            () ->
                                    runPostJobGloballyTerminated(
                                            jobId, cleanupJobState.getJobStatus()),
                            getMainThreadExecutor(jobId));
        } else {
            return localResourceCleaner.cleanupAsync(jobId);
        }
    }

    protected void runPostJobGloballyTerminated(JobID jobId, JobStatus jobStatus) {
        // no-op: we need to provide this method to enable the MiniDispatcher implementation to do
        // stuff after the job is cleaned up
    }

    /** Terminate all currently running {@link JobManagerRunner}s. */
    private void terminateRunningJobs() {
        log.info("Stopping all currently running jobs of dispatcher {}.", getAddress());

        final Set<JobID> jobsToRemove = jobManagerRunnerRegistry.getRunningJobIds();

        for (JobID jobId : jobsToRemove) {
            terminateJob(jobId);
        }
    }

    private void terminateJob(JobID jobId) {
        if (jobManagerRunnerRegistry.isRegistered(jobId)) {
            final JobManagerRunner jobManagerRunner = jobManagerRunnerRegistry.get(jobId);
            jobManagerRunner.closeAsync();
        }
    }

    private CompletableFuture<Void> terminateRunningJobsAndGetTerminationFuture() {
        terminateRunningJobs();
        final Collection<CompletableFuture<Void>> values =
                jobManagerRunnerTerminationFutures.values();
        return FutureUtils.completeAll(values);
    }

    private void terminateRunningApplications() {
        final Set<ApplicationID> applicationsToRemove = applications.keySet();
        log.info(
                "Stopping all currently running applications {} of dispatcher {}.",
                applicationsToRemove,
                getAddress());

        for (ApplicationID applicationId : applicationsToRemove) {
            applications.get(applicationId).dispose();
            applicationCreateDirtyResultFutures.get(applicationId).cancel(false);
            applicationTerminationFutures.get(applicationId).cancel(false);
        }
    }

    protected void onFatalError(Throwable throwable) {
        fatalErrorHandler.onFatalError(throwable);
    }

    @VisibleForTesting
    protected CompletableFuture<CleanupJobState> jobReachedTerminalState(
            ExecutionGraphInfo executionGraphInfo) {
        final ArchivedExecutionGraph archivedExecutionGraph =
                executionGraphInfo.getArchivedExecutionGraph();
        final JobStatus terminalJobStatus = archivedExecutionGraph.getState();
        Preconditions.checkArgument(
                terminalJobStatus.isTerminalState(),
                "Job %s is in state %s which is not terminal.",
                archivedExecutionGraph.getJobID(),
                terminalJobStatus);

        // the failureInfo contains the reason for why job was failed/suspended, but for
        // finished/canceled jobs it may contain the last cause of a restart (if there were any)
        // for finished/canceled jobs we don't want to print it because it is misleading
        final boolean isFailureInfoRelatedToJobTermination =
                terminalJobStatus == JobStatus.SUSPENDED || terminalJobStatus == JobStatus.FAILED;

        if (archivedExecutionGraph.getFailureInfo() != null
                && isFailureInfoRelatedToJobTermination) {
            log.info(
                    "Job {} reached terminal state {}.\n{}",
                    archivedExecutionGraph.getJobID(),
                    terminalJobStatus,
                    archivedExecutionGraph.getFailureInfo().getExceptionAsString().trim());
        } else {
            log.info(
                    "Job {} reached terminal state {}.",
                    archivedExecutionGraph.getJobID(),
                    terminalJobStatus);
        }

        writeToExecutionGraphInfoStore(executionGraphInfo);

        if (!terminalJobStatus.isGloballyTerminalState()) {
            return CompletableFuture.completedFuture(
                    CleanupJobState.localCleanup(terminalJobStatus));
        }

        // do not create an archive for suspended jobs, as this would eventually lead to
        // multiple archive attempts which we currently do not support
        CompletableFuture<Acknowledge> archiveFuture =
                shouldArchiveToHistoryServer(terminalJobStatus)
                        ? archiveExecutionGraphToHistoryServer(executionGraphInfo)
                        : CompletableFuture.completedFuture(Acknowledge.get());

        return archiveFuture.thenCompose(
                ignored -> registerGloballyTerminatedJobInJobResultStore(executionGraphInfo));
    }

    private CompletableFuture<CleanupJobState> registerGloballyTerminatedJobInJobResultStore(
            ExecutionGraphInfo executionGraphInfo) {
        final JobID jobId = executionGraphInfo.getJobId();

        final AccessExecutionGraph archivedExecutionGraph =
                executionGraphInfo.getArchivedExecutionGraph();

        final JobStatus terminalJobStatus = archivedExecutionGraph.getState();
        Preconditions.checkArgument(
                terminalJobStatus.isGloballyTerminalState(),
                "Job %s is in state %s which is not globally terminal.",
                jobId,
                terminalJobStatus);

        return jobResultStore
                .hasCleanJobResultEntryAsync(jobId)
                .thenCompose(
                        hasCleanJobResultEntry ->
                                createDirtyJobResultEntryIfMissingAsync(
                                        archivedExecutionGraph, hasCleanJobResultEntry))
                .handleAsync(
                        (ignored, error) -> {
                            if (error != null) {
                                fatalErrorHandler.onFatalError(
                                        new FlinkException(
                                                String.format(
                                                        "The job %s couldn't be marked as pre-cleanup finished in JobResultStore.",
                                                        executionGraphInfo.getJobId()),
                                                error));
                            } else {
                                jobCreateDirtyResultFutures.get(jobId).complete(null);
                            }
                            return CleanupJobState.globalCleanup(terminalJobStatus);
                        },
                        getMainThreadExecutor(jobId));
    }

    /**
     * Creates a dirty entry in the {@link #jobResultStore} if there's no entry at all for the given
     * {@code executionGraph} in the {@code JobResultStore}.
     *
     * @param executionGraph The {@link AccessExecutionGraph} for which the {@link JobResult} shall
     *     be persisted.
     * @param hasCleanJobResultEntry The decision the dirty entry check is based on.
     * @return {@code CompletableFuture} that completes as soon as the entry exists.
     */
    private CompletableFuture<Void> createDirtyJobResultEntryIfMissingAsync(
            AccessExecutionGraph executionGraph, boolean hasCleanJobResultEntry) {
        final JobID jobId = executionGraph.getJobID();
        if (hasCleanJobResultEntry) {
            log.warn("Job {} is already marked as clean but clean up was triggered again.", jobId);
            return FutureUtils.completedVoidFuture();
        } else {
            return jobResultStore
                    .hasDirtyJobResultEntryAsync(jobId)
                    .thenCompose(
                            hasDirtyJobResultEntry ->
                                    createDirtyJobResultEntryAsync(
                                            executionGraph, hasDirtyJobResultEntry));
        }
    }

    /**
     * Creates a dirty entry in the {@link #jobResultStore} based on the passed {@code
     * hasDirtyJobResultEntry} flag.
     *
     * @param executionGraph The {@link AccessExecutionGraph} that is used to generate the entry.
     * @param hasDirtyJobResultEntry The decision the entry creation is based on.
     * @return {@code CompletableFuture} that completes as soon as the entry exists.
     */
    private CompletableFuture<Void> createDirtyJobResultEntryAsync(
            AccessExecutionGraph executionGraph, boolean hasDirtyJobResultEntry) {
        if (hasDirtyJobResultEntry) {
            return FutureUtils.completedVoidFuture();
        }

        return jobResultStore.createDirtyResultAsync(
                new JobResultEntry(JobResult.createFrom(executionGraph)));
    }

    /**
     * Writes the ExecutionGraphInfo to the temporary store, which is for jobs whose associated
     * application has not yet reached a terminal state. The ExecutionGraphInfo will be transferred
     * to the ArchivedApplicationStore together with the ArchivedApplication when the application
     * reaches a terminal state.
     *
     * @param executionGraphInfo the execution graph information to be stored temporarily
     */
    private void writeToExecutionGraphInfoStore(ExecutionGraphInfo executionGraphInfo) {
        partialExecutionGraphInfoStore.put(executionGraphInfo.getJobId(), executionGraphInfo);
    }

    /**
     * Checks whether a job that reached the given globally terminal state should be archived to the
     * history server, honoring {@link JobManagerOptions#ARCHIVE_ON_FAILED_JOBS_ONLY}.
     */
    private boolean shouldArchiveToHistoryServer(JobStatus terminalJobStatus) {
        return terminalJobStatus == JobStatus.FAILED
                || !configuration.get(JobManagerOptions.ARCHIVE_ON_FAILED_JOBS_ONLY);
    }

    private CompletableFuture<Acknowledge> archiveExecutionGraphToHistoryServer(
            ExecutionGraphInfo executionGraphInfo) {

        return historyServerArchivist
                .archiveExecutionGraph(
                        executionGraphInfo, executionGraphInfo.getApplicationId().orElse(null))
                .handleAsync(
                        (Acknowledge ignored, Throwable throwable) -> {
                            if (throwable != null) {
                                log.info(
                                        "Could not archive completed job {}({}) to the history server.",
                                        executionGraphInfo.getArchivedExecutionGraph().getJobName(),
                                        executionGraphInfo.getArchivedExecutionGraph().getJobID(),
                                        throwable);
                            }
                            return Acknowledge.get();
                        },
                        getMainThreadExecutor(
                                executionGraphInfo.getArchivedExecutionGraph().getJobID()));
    }

    private void jobMasterFailed(JobID jobId, Throwable cause) {
        // we fail fatally in case of a JobMaster failure in order to restart the
        // dispatcher to recover the jobs again. This only works in HA mode, though
        onFatalError(
                new FlinkException(String.format("JobMaster for job %s failed.", jobId), cause));
    }

    /** Ensures that the JobMasterGateway is available. */
    private CompletableFuture<JobMasterGateway> getJobMasterGateway(JobID jobId) {
        if (!jobManagerRunnerRegistry.isRegistered(jobId)) {
            return FutureUtils.completedExceptionally(new FlinkJobNotFoundException(jobId));
        }

        final JobManagerRunner job = jobManagerRunnerRegistry.get(jobId);
        if (!job.isInitialized()) {
            return FutureUtils.completedExceptionally(
                    new UnavailableDispatcherOperationException(
                            "Unable to get JobMasterGateway for initializing job. "
                                    + "The requested operation is not available while the JobManager is initializing."));
        }
        return job.getJobMasterGateway();
    }

    private <T> CompletableFuture<T> performOperationOnJobMasterGateway(
            JobID jobId, Function<JobMasterGateway, CompletableFuture<T>> operation) {
        return getJobMasterGateway(jobId).thenCompose(operation);
    }

    private CompletableFuture<ResourceManagerGateway> getResourceManagerGateway() {
        return resourceManagerGatewayRetriever.getFuture();
    }

    private Optional<JobManagerRunner> getJobManagerRunner(JobID jobId) {
        return jobManagerRunnerRegistry.isRegistered(jobId)
                ? Optional.of(jobManagerRunnerRegistry.get(jobId))
                : Optional.empty();
    }

    private <T> CompletableFuture<T> runResourceManagerCommand(
            Function<ResourceManagerGateway, CompletableFuture<T>> resourceManagerCommand) {
        return getResourceManagerGateway()
                .thenApply(resourceManagerCommand)
                .thenCompose(Function.identity());
    }

    @Nonnull
    private <T> List<CompletableFuture<T>> queryJobMastersForInformation(
            Function<JobManagerRunner, CompletableFuture<T>> queryFunction) {

        List<CompletableFuture<T>> jobInformation =
                new ArrayList<>(jobManagerRunnerRegistry.size());

        for (JobManagerRunner job : jobManagerRunnerRegistry.getJobManagerRunners()) {
            final CompletableFuture<T> queryResult =
                    queryFunction
                            .apply(job)
                            .exceptionally(
                                    throwable -> {
                                        throw new CompletionException(
                                                new FlinkException(
                                                        String.format(
                                                                "Could not retrieve information about job %s from its JobMaster.",
                                                                job.getJobID()),
                                                        ExceptionUtils.stripCompletionException(
                                                                throwable)));
                                    });
            jobInformation.add(queryResult);
        }
        return jobInformation;
    }

    private CompletableFuture<Void> waitForTerminatingJob(
            JobID jobId, ExecutionPlan executionPlan, ThrowingConsumer<ExecutionPlan, ?> action) {
        final CompletableFuture<Void> jobManagerTerminationFuture =
                getJobTerminationFuture(jobId)
                        .exceptionally(
                                (Throwable throwable) -> {
                                    throw new CompletionException(
                                            new DispatcherException(
                                                    String.format(
                                                            "Termination of previous JobManager for job %s failed. Cannot submit job under the same job id.",
                                                            jobId),
                                                    throwable));
                                });

        return FutureUtils.thenAcceptAsyncIfNotDone(
                jobManagerTerminationFuture,
                getMainThreadExecutor(jobId),
                FunctionUtils.uncheckedConsumer(
                        (ignored) -> {
                            jobManagerRunnerTerminationFutures.remove(jobId);
                            action.accept(executionPlan);
                        }));
    }

    @VisibleForTesting
    CompletableFuture<Void> getJobTerminationFuture(JobID jobId) {
        return jobManagerRunnerTerminationFutures.getOrDefault(
                jobId, CompletableFuture.completedFuture(null));
    }

    private void registerDispatcherMetrics(MetricGroup jobManagerMetricGroup) {
        jobManagerMetricGroup.gauge(
                MetricNames.NUM_RUNNING_JOBS,
                // metrics can be called from anywhere and therefore, have to run without the main
                // thread safeguard being triggered. For metrics, we can afford to be not 100%
                // accurate
                () -> (long) jobManagerRunnerRegistry.getWrappedDelegate().size());
    }

    public CompletableFuture<Void> onRemovedExecutionPlan(JobID jobId) {
        return CompletableFuture.runAsync(() -> terminateJob(jobId), getMainThreadExecutor(jobId));
    }

    private void applyParallelismOverrides(
            JobGraph jobGraph, Map<JobVertexID, String> parallelismOverrides) {
        final Set<JobVertexID> unknownVertices = new HashSet<>(parallelismOverrides.keySet());
        for (JobVertex vertex : jobGraph.getVertices()) {
            if (JobVertexParallelismOverrides.apply(vertex, parallelismOverrides)) {
                unknownVertices.remove(vertex.getID());
            }
        }
        if (!unknownVertices.isEmpty()) {
            log.warn(
                    "Ignoring {} for job vertices {} which are not part of job {}.",
                    PipelineOptions.PARALLELISM_OVERRIDES.key(),
                    unknownVertices,
                    jobGraph.getJobID());
        }
    }

    private Executor getIoExecutor(JobID jobID) {
        // todo: consider caching
        return MdcUtils.scopeToJob(jobID, ioExecutor);
    }
}
