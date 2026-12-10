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

package org.apache.flink.runtime.webmonitor;

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.JobID;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.HistoryServerOptions;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.configuration.RpcOptions;
import org.apache.flink.configuration.SecurityOptions;
import org.apache.flink.runtime.application.ArchivedApplication;
import org.apache.flink.runtime.blob.TransientBlobService;
import org.apache.flink.runtime.checkpoint.CheckpointStatsSnapshot;
import org.apache.flink.runtime.leaderelection.LeaderContender;
import org.apache.flink.runtime.leaderelection.LeaderElection;
import org.apache.flink.runtime.resourcemanager.ResourceManagerGateway;
import org.apache.flink.runtime.rest.RestServerEndpoint;
import org.apache.flink.runtime.rest.handler.AbstractRestHandler;
import org.apache.flink.runtime.rest.handler.RestHandlerConfiguration;
import org.apache.flink.runtime.rest.handler.RestHandlerSpecification;
import org.apache.flink.runtime.rest.handler.application.ApplicationCancellationHandler;
import org.apache.flink.runtime.rest.handler.application.ApplicationDetailsHandler;
import org.apache.flink.runtime.rest.handler.application.ApplicationExceptionsHandler;
import org.apache.flink.runtime.rest.handler.application.ApplicationsOverviewHandler;
import org.apache.flink.runtime.rest.handler.application.JobManagerApplicationConfigurationHandler;
import org.apache.flink.runtime.rest.handler.cluster.ClusterConfigHandler;
import org.apache.flink.runtime.rest.handler.cluster.ClusterOverviewHandler;
import org.apache.flink.runtime.rest.handler.cluster.DashboardConfigHandler;
import org.apache.flink.runtime.rest.handler.cluster.JobManagerCustomLogHandler;
import org.apache.flink.runtime.rest.handler.cluster.JobManagerEnvironmentHandler;
import org.apache.flink.runtime.rest.handler.cluster.JobManagerLogFileHandler;
import org.apache.flink.runtime.rest.handler.cluster.JobManagerLogListHandler;
import org.apache.flink.runtime.rest.handler.cluster.JobManagerLogUrlHandler;
import org.apache.flink.runtime.rest.handler.cluster.JobManagerProfilingFileHandler;
import org.apache.flink.runtime.rest.handler.cluster.JobManagerProfilingHandler;
import org.apache.flink.runtime.rest.handler.cluster.JobManagerProfilingListHandler;
import org.apache.flink.runtime.rest.handler.cluster.JobManagerThreadDumpHandler;
import org.apache.flink.runtime.rest.handler.cluster.ShutdownHandler;
import org.apache.flink.runtime.rest.handler.dataset.ClusterDataSetDeleteHandlers;
import org.apache.flink.runtime.rest.handler.dataset.ClusterDataSetListHandler;
import org.apache.flink.runtime.rest.handler.job.GeneratedLogUrlHandler;
import org.apache.flink.runtime.rest.handler.job.JobAccumulatorsHandler;
import org.apache.flink.runtime.rest.handler.job.JobCancellationHandler;
import org.apache.flink.runtime.rest.handler.job.JobClientHeartbeatHandler;
import org.apache.flink.runtime.rest.handler.job.JobConfigHandler;
import org.apache.flink.runtime.rest.handler.job.JobDetailsHandler;
import org.apache.flink.runtime.rest.handler.job.JobExceptionsHandler;
import org.apache.flink.runtime.rest.handler.job.JobExecutionResultHandler;
import org.apache.flink.runtime.rest.handler.job.JobIdsHandler;
import org.apache.flink.runtime.rest.handler.job.JobManagerJobConfigurationHandler;
import org.apache.flink.runtime.rest.handler.job.JobManagerJobEnvironmentHandler;
import org.apache.flink.runtime.rest.handler.job.JobPlanHandler;
import org.apache.flink.runtime.rest.handler.job.JobResourceRequirementsHandler;
import org.apache.flink.runtime.rest.handler.job.JobResourceRequirementsUpdateHandler;
import org.apache.flink.runtime.rest.handler.job.JobStatusHandler;
import org.apache.flink.runtime.rest.handler.job.JobVertexAccumulatorsHandler;
import org.apache.flink.runtime.rest.handler.job.JobVertexBackPressureHandler;
import org.apache.flink.runtime.rest.handler.job.JobVertexDetailsHandler;
import org.apache.flink.runtime.rest.handler.job.JobVertexFlameGraphHandler;
import org.apache.flink.runtime.rest.handler.job.JobVertexTaskManagersHandler;
import org.apache.flink.runtime.rest.handler.job.JobsOverviewHandler;
import org.apache.flink.runtime.rest.handler.job.SubtaskCurrentAttemptDetailsHandler;
import org.apache.flink.runtime.rest.handler.job.SubtaskExecutionAttemptAccumulatorsHandler;
import org.apache.flink.runtime.rest.handler.job.SubtaskExecutionAttemptDetailsHandler;
import org.apache.flink.runtime.rest.handler.job.SubtasksAllAccumulatorsHandler;
import org.apache.flink.runtime.rest.handler.job.SubtasksTimesHandler;
import org.apache.flink.runtime.rest.handler.job.checkpoints.CheckpointConfigHandler;
import org.apache.flink.runtime.rest.handler.job.checkpoints.CheckpointHandlers;
import org.apache.flink.runtime.rest.handler.job.checkpoints.CheckpointStatisticDetailsHandler;
import org.apache.flink.runtime.rest.handler.job.checkpoints.CheckpointStatsCache;
import org.apache.flink.runtime.rest.handler.job.checkpoints.CheckpointingStatisticsHandler;
import org.apache.flink.runtime.rest.handler.job.checkpoints.TaskCheckpointStatisticDetailsHandler;
import org.apache.flink.runtime.rest.handler.job.coordination.ClientCoordinationHandler;
import org.apache.flink.runtime.rest.handler.job.coordination.ExternalCoordinationHandler;
import org.apache.flink.runtime.rest.handler.job.metrics.AggregatingJobsMetricsHandler;
import org.apache.flink.runtime.rest.handler.job.metrics.AggregatingSubtasksMetricsHandler;
import org.apache.flink.runtime.rest.handler.job.metrics.AggregatingTaskManagersMetricsHandler;
import org.apache.flink.runtime.rest.handler.job.metrics.JobManagerMetricsHandler;
import org.apache.flink.runtime.rest.handler.job.metrics.JobManagerOperatorMetricsHandler;
import org.apache.flink.runtime.rest.handler.job.metrics.JobMetricsHandler;
import org.apache.flink.runtime.rest.handler.job.metrics.JobVertexMetricsHandler;
import org.apache.flink.runtime.rest.handler.job.metrics.JobVertexWatermarksHandler;
import org.apache.flink.runtime.rest.handler.job.metrics.SubtaskMetricsHandler;
import org.apache.flink.runtime.rest.handler.job.metrics.TaskManagerMetricsHandler;
import org.apache.flink.runtime.rest.handler.job.rescales.JobRescaleConfigHandler;
import org.apache.flink.runtime.rest.handler.job.rescales.JobRescaleDetailsHandler;
import org.apache.flink.runtime.rest.handler.job.rescales.JobRescalesHistoryHandler;
import org.apache.flink.runtime.rest.handler.job.rescales.JobRescalesOverviewHandler;
import org.apache.flink.runtime.rest.handler.job.rescales.JobRescalesSummaryHandler;
import org.apache.flink.runtime.rest.handler.job.rescaling.RescalingHandlers;
import org.apache.flink.runtime.rest.handler.job.savepoints.SavepointDisposalHandlers;
import org.apache.flink.runtime.rest.handler.job.savepoints.SavepointHandlers;
import org.apache.flink.runtime.rest.handler.legacy.ExecutionGraphCache;
import org.apache.flink.runtime.rest.handler.legacy.files.StaticFileServerHandler;
import org.apache.flink.runtime.rest.handler.legacy.files.WebContentHandlerSpecification;
import org.apache.flink.runtime.rest.handler.legacy.metrics.MetricFetcher;
import org.apache.flink.runtime.rest.handler.taskmanager.TaskManagerCustomLogHandler;
import org.apache.flink.runtime.rest.handler.taskmanager.TaskManagerDetailsHandler;
import org.apache.flink.runtime.rest.handler.taskmanager.TaskManagerLogFileHandler;
import org.apache.flink.runtime.rest.handler.taskmanager.TaskManagerLogListHandler;
import org.apache.flink.runtime.rest.handler.taskmanager.TaskManagerLogUrlHandler;
import org.apache.flink.runtime.rest.handler.taskmanager.TaskManagerProfilingFileHandler;
import org.apache.flink.runtime.rest.handler.taskmanager.TaskManagerProfilingHandler;
import org.apache.flink.runtime.rest.handler.taskmanager.TaskManagerProfilingListHandler;
import org.apache.flink.runtime.rest.handler.taskmanager.TaskManagerStdoutFileHandler;
import org.apache.flink.runtime.rest.handler.taskmanager.TaskManagerThreadDumpHandler;
import org.apache.flink.runtime.rest.handler.taskmanager.TaskManagersHandler;
import org.apache.flink.runtime.rest.messages.ApplicationCancellationHeaders;
import org.apache.flink.runtime.rest.messages.ApplicationsOverviewHeaders;
import org.apache.flink.runtime.rest.messages.ClusterConfigurationInfoHeaders;
import org.apache.flink.runtime.rest.messages.ClusterOverviewHeaders;
import org.apache.flink.runtime.rest.messages.DashboardConfigurationHeaders;
import org.apache.flink.runtime.rest.messages.JobAccumulatorsHeaders;
import org.apache.flink.runtime.rest.messages.JobCancellationHeaders;
import org.apache.flink.runtime.rest.messages.JobClientHeartbeatHeaders;
import org.apache.flink.runtime.rest.messages.JobConfigHeaders;
import org.apache.flink.runtime.rest.messages.JobExceptionsHeaders;
import org.apache.flink.runtime.rest.messages.JobIdsWithStatusesOverviewHeaders;
import org.apache.flink.runtime.rest.messages.JobManagerEnvironmentHeaders;
import org.apache.flink.runtime.rest.messages.JobManagerLogUrlHeaders;
import org.apache.flink.runtime.rest.messages.JobPlanHeaders;
import org.apache.flink.runtime.rest.messages.JobVertexAccumulatorsHeaders;
import org.apache.flink.runtime.rest.messages.JobVertexBackPressureHeaders;
import org.apache.flink.runtime.rest.messages.JobVertexDetailsHeaders;
import org.apache.flink.runtime.rest.messages.JobVertexTaskManagersHeaders;
import org.apache.flink.runtime.rest.messages.JobsOverviewHeaders;
import org.apache.flink.runtime.rest.messages.SubtasksAllAccumulatorsHeaders;
import org.apache.flink.runtime.rest.messages.SubtasksTimesHeaders;
import org.apache.flink.runtime.rest.messages.TaskManagerLogUrlHeaders;
import org.apache.flink.runtime.rest.messages.TerminationModeQueryParameter;
import org.apache.flink.runtime.rest.messages.YarnCancelJobTerminationHeaders;
import org.apache.flink.runtime.rest.messages.YarnStopJobTerminationHeaders;
import org.apache.flink.runtime.rest.messages.application.ApplicationDetailsHeaders;
import org.apache.flink.runtime.rest.messages.application.ApplicationExceptionsHeaders;
import org.apache.flink.runtime.rest.messages.application.JobManagerApplicationConfigurationHeaders;
import org.apache.flink.runtime.rest.messages.checkpoints.CheckpointConfigHeaders;
import org.apache.flink.runtime.rest.messages.checkpoints.CheckpointStatisticDetailsHeaders;
import org.apache.flink.runtime.rest.messages.checkpoints.CheckpointingStatisticsHeaders;
import org.apache.flink.runtime.rest.messages.checkpoints.TaskCheckpointStatisticsHeaders;
import org.apache.flink.runtime.rest.messages.cluster.JobManagerCustomLogHeaders;
import org.apache.flink.runtime.rest.messages.cluster.JobManagerLogFileHeader;
import org.apache.flink.runtime.rest.messages.cluster.JobManagerLogListHeaders;
import org.apache.flink.runtime.rest.messages.cluster.JobManagerProfilingFileHeaders;
import org.apache.flink.runtime.rest.messages.cluster.JobManagerProfilingHeaders;
import org.apache.flink.runtime.rest.messages.cluster.JobManagerProfilingListHeaders;
import org.apache.flink.runtime.rest.messages.cluster.JobManagerStdoutFileHeader;
import org.apache.flink.runtime.rest.messages.cluster.JobManagerThreadDumpHeaders;
import org.apache.flink.runtime.rest.messages.cluster.ShutdownHeaders;
import org.apache.flink.runtime.rest.messages.job.JobDetailsHeaders;
import org.apache.flink.runtime.rest.messages.job.JobManagerJobConfigurationHeaders;
import org.apache.flink.runtime.rest.messages.job.JobManagerJobEnvironmentHeaders;
import org.apache.flink.runtime.rest.messages.job.JobStatusInfoHeaders;
import org.apache.flink.runtime.rest.messages.job.SubtaskCurrentAttemptDetailsHeaders;
import org.apache.flink.runtime.rest.messages.job.SubtaskExecutionAttemptAccumulatorsHeaders;
import org.apache.flink.runtime.rest.messages.job.SubtaskExecutionAttemptDetailsHeaders;
import org.apache.flink.runtime.rest.messages.job.coordination.ClientCoordinationHeaders;
import org.apache.flink.runtime.rest.messages.job.coordination.ExternalCoordinationHeaders;
import org.apache.flink.runtime.rest.messages.job.rescales.JobRescaleConfigHeaders;
import org.apache.flink.runtime.rest.messages.job.rescales.JobRescaleDetailsHeaders;
import org.apache.flink.runtime.rest.messages.job.rescales.JobRescalesHistoryHeaders;
import org.apache.flink.runtime.rest.messages.job.rescales.JobRescalesOverviewHeaders;
import org.apache.flink.runtime.rest.messages.job.rescales.JobRescalesSummaryHeaders;
import org.apache.flink.runtime.rest.messages.taskmanager.TaskManagerCustomLogHeaders;
import org.apache.flink.runtime.rest.messages.taskmanager.TaskManagerDetailsHeaders;
import org.apache.flink.runtime.rest.messages.taskmanager.TaskManagerLogFileHeaders;
import org.apache.flink.runtime.rest.messages.taskmanager.TaskManagerLogsHeaders;
import org.apache.flink.runtime.rest.messages.taskmanager.TaskManagerProfilingFileHeaders;
import org.apache.flink.runtime.rest.messages.taskmanager.TaskManagerProfilingHeaders;
import org.apache.flink.runtime.rest.messages.taskmanager.TaskManagerProfilingListHeaders;
import org.apache.flink.runtime.rest.messages.taskmanager.TaskManagerStdoutFileHeaders;
import org.apache.flink.runtime.rest.messages.taskmanager.TaskManagerThreadDumpHeaders;
import org.apache.flink.runtime.rest.messages.taskmanager.TaskManagersHeaders;
import org.apache.flink.runtime.rest.util.EnvironmentInfoUtils;
import org.apache.flink.runtime.rpc.FatalErrorHandler;
import org.apache.flink.runtime.scheduler.ExecutionGraphInfo;
import org.apache.flink.runtime.webmonitor.history.ApplicationJsonArchivist;
import org.apache.flink.runtime.webmonitor.history.ArchivedJson;
import org.apache.flink.runtime.webmonitor.history.JsonArchivist;
import org.apache.flink.runtime.webmonitor.retriever.GatewayRetriever;
import org.apache.flink.runtime.webmonitor.threadinfo.ThreadInfoRequestCoordinator;
import org.apache.flink.runtime.webmonitor.threadinfo.VertexThreadInfoTracker;
import org.apache.flink.runtime.webmonitor.threadinfo.VertexThreadInfoTrackerBuilder;
import org.apache.flink.util.ConfigurationException;
import org.apache.flink.util.ExceptionUtils;
import org.apache.flink.util.ExecutorUtils;
import org.apache.flink.util.FileUtils;
import org.apache.flink.util.Preconditions;
import org.apache.flink.util.concurrent.ExecutorThreadFactory;
import org.apache.flink.util.concurrent.FutureUtils;

import org.apache.flink.shaded.guava33.com.google.common.cache.Cache;
import org.apache.flink.shaded.guava33.com.google.common.cache.CacheBuilder;
import org.apache.flink.shaded.netty4.io.netty.channel.ChannelInboundHandler;

import javax.annotation.Nullable;

import java.io.File;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * Rest endpoint which serves the web frontend REST calls.
 *
 * @param <T> type of the leader gateway
 */
public class WebMonitorEndpoint<T extends RestfulGateway> extends RestServerEndpoint
        implements LeaderContender, JsonArchivist, ApplicationJsonArchivist {

    protected final GatewayRetriever<? extends T> leaderRetriever;
    protected final Configuration clusterConfiguration;
    protected final RestHandlerConfiguration restConfiguration;
    private final GatewayRetriever<ResourceManagerGateway> resourceManagerRetriever;
    private final TransientBlobService transientBlobService;
    protected final ScheduledExecutorService executor;

    private final ExecutionGraphCache executionGraphCache;
    private final CheckpointStatsCache checkpointStatsCache;
    private final Cache<JobID, CompletableFuture<CheckpointStatsSnapshot>>
            checkpointStatsSnapshotCache;

    private final MetricFetcher metricFetcher;

    private final LeaderElection leaderElection;

    private final FatalErrorHandler fatalErrorHandler;

    private boolean hasWebUI = false;

    private final Collection<JsonArchivist> jobArchivingHandlers = new ArrayList<>(16);

    private final Collection<ApplicationJsonArchivist> applicationArchivingHandlers =
            new ArrayList<>(16);

    @Nullable private ScheduledFuture<?> executionGraphCleanupTask;

    public WebMonitorEndpoint(
            GatewayRetriever<? extends T> leaderRetriever,
            Configuration clusterConfiguration,
            RestHandlerConfiguration restConfiguration,
            GatewayRetriever<ResourceManagerGateway> resourceManagerRetriever,
            TransientBlobService transientBlobService,
            ScheduledExecutorService executor,
            MetricFetcher metricFetcher,
            LeaderElection leaderElection,
            ExecutionGraphCache executionGraphCache,
            FatalErrorHandler fatalErrorHandler)
            throws IOException, ConfigurationException {
        super(clusterConfiguration);
        this.leaderRetriever = Preconditions.checkNotNull(leaderRetriever);
        this.clusterConfiguration = Preconditions.checkNotNull(clusterConfiguration);
        this.restConfiguration = Preconditions.checkNotNull(restConfiguration);
        this.resourceManagerRetriever = Preconditions.checkNotNull(resourceManagerRetriever);
        this.transientBlobService = Preconditions.checkNotNull(transientBlobService);
        this.executor = Preconditions.checkNotNull(executor);

        this.executionGraphCache = executionGraphCache;

        this.checkpointStatsCache =
                new CheckpointStatsCache(restConfiguration.getCheckpointHistorySize());
        this.checkpointStatsSnapshotCache =
                CacheBuilder.newBuilder()
                        .maximumSize(restConfiguration.getCheckpointCacheSize())
                        .expireAfterWrite(restConfiguration.getCheckpointCacheExpireAfterWrite())
                        .build();

        this.metricFetcher = metricFetcher;

        this.leaderElection = Preconditions.checkNotNull(leaderElection);
        this.fatalErrorHandler = Preconditions.checkNotNull(fatalErrorHandler);
    }

    private VertexThreadInfoTracker initializeThreadInfoTracker(ScheduledExecutorService executor) {
        final Duration askTimeout = clusterConfiguration.get(RpcOptions.ASK_TIMEOUT_DURATION);

        final Duration flameGraphCleanUpInterval =
                clusterConfiguration.get(RestOptions.FLAMEGRAPH_CLEANUP_INTERVAL);
        final ThreadInfoRequestCoordinator threadInfoRequestCoordinator =
                new ThreadInfoRequestCoordinator(executor, askTimeout);

        return VertexThreadInfoTrackerBuilder.newBuilder(
                        resourceManagerRetriever, executor, restConfiguration.getTimeout())
                .setCoordinator(threadInfoRequestCoordinator)
                .setCleanUpInterval(flameGraphCleanUpInterval)
                .setNumSamples(clusterConfiguration.get(RestOptions.FLAMEGRAPH_NUM_SAMPLES))
                .setStatsRefreshInterval(
                        clusterConfiguration.get(RestOptions.FLAMEGRAPH_REFRESH_INTERVAL))
                .setDelayBetweenSamples(clusterConfiguration.get(RestOptions.FLAMEGRAPH_DELAY))
                .setMaxThreadInfoDepth(
                        clusterConfiguration.get(RestOptions.FLAMEGRAPH_STACK_TRACE_DEPTH))
                .build();
    }

    /**
     * Returns the YARN container context if YARN log urls are enabled and the container environment
     * is complete, otherwise empty, in which case the generated log url handlers are used.
     */
    @VisibleForTesting
    protected Optional<EnvironmentInfoUtils.EnvironmentContext> readYarnEnvironmentContext() {
        return EnvironmentInfoUtils.getEnvironmentContext();
    }

    private Optional<EnvironmentInfoUtils.EnvironmentContext> getYarnLogUrlEnvironmentContext() {
        if (!clusterConfiguration.get(
                HistoryServerOptions
                        .HISTORY_SERVER_JOBMANAGER_TASKMANAGER_LOG_ENABLE_CUSTOM_HANDLERS)) {
            return Optional.empty();
        }
        final Optional<EnvironmentInfoUtils.EnvironmentContext> context =
                readYarnEnvironmentContext();
        if (context.isPresent()) {
            log.info(
                    "Serving and archiving YARN NodeManager log urls ({}: true).",
                    HistoryServerOptions
                            .HISTORY_SERVER_JOBMANAGER_TASKMANAGER_LOG_ENABLE_CUSTOM_HANDLERS
                            .key());
        } else {
            log.warn(
                    "{} is enabled, but the YARN container environment variables (CONTAINER_ID, NM_HOST, NM_HTTP_PORT, USER)"
                            + " are not all set. Falling back to the default log url handlers.",
                    HistoryServerOptions
                            .HISTORY_SERVER_JOBMANAGER_TASKMANAGER_LOG_ENABLE_CUSTOM_HANDLERS
                            .key());
        }
        return context;
    }

    @Override
    protected List<Tuple2<RestHandlerSpecification, ChannelInboundHandler>> initializeHandlers(
            final CompletableFuture<String> localAddressFuture) {
        ArrayList<Tuple2<RestHandlerSpecification, ChannelInboundHandler>> handlers =
                new ArrayList<>(30);

        final Collection<Tuple2<RestHandlerSpecification, ChannelInboundHandler>>
                webSubmissionHandlers = initializeWebSubmissionHandlers(localAddressFuture);
        handlers.addAll(webSubmissionHandlers);
        final boolean hasWebSubmissionHandlers = !webSubmissionHandlers.isEmpty();

        final Duration asyncOperationStoreDuration =
                clusterConfiguration.get(RestOptions.ASYNC_OPERATION_STORE_DURATION);
        final Duration timeout = restConfiguration.getTimeout();

        ClusterOverviewHandler clusterOverviewHandler =
                new ClusterOverviewHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        ClusterOverviewHeaders.getInstance());

        DashboardConfigHandler dashboardConfigHandler =
                new DashboardConfigHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        DashboardConfigurationHeaders.getInstance(),
                        restConfiguration.getRefreshInterval(),
                        hasWebSubmissionHandlers,
                        restConfiguration.isWebCancelEnabled(),
                        restConfiguration.isWebRescaleEnabled());

        JobIdsHandler jobIdsHandler =
                new JobIdsHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        JobIdsWithStatusesOverviewHeaders.getInstance());

        JobStatusHandler jobStatusHandler =
                new JobStatusHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        JobStatusInfoHeaders.getInstance());

        JobsOverviewHandler jobsOverviewHandler =
                new JobsOverviewHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        JobsOverviewHeaders.getInstance());

        ApplicationsOverviewHandler applicationsOverviewHandler =
                new ApplicationsOverviewHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        ApplicationsOverviewHeaders.getInstance());

        ClusterConfigHandler clusterConfigurationHandler =
                new ClusterConfigHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        ClusterConfigurationInfoHeaders.getInstance(),
                        clusterConfiguration);

        JobManagerEnvironmentHandler jobManagerEnvironmentHandler =
                new JobManagerEnvironmentHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        JobManagerEnvironmentHeaders.getInstance());

        JobManagerJobEnvironmentHandler jobManagerJobEnvironmentHandler =
                new JobManagerJobEnvironmentHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        JobManagerJobEnvironmentHeaders.getInstance());

        JobConfigHandler jobConfigHandler =
                new JobConfigHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        JobConfigHeaders.getInstance(),
                        executionGraphCache,
                        executor,
                        clusterConfiguration.get(SecurityOptions.ADDITIONAL_SENSITIVE_KEYS));

        JobManagerJobConfigurationHandler jobManagerJobConfigurationHandler =
                new JobManagerJobConfigurationHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        JobManagerJobConfigurationHeaders.getInstance(),
                        clusterConfiguration);

        CheckpointConfigHandler checkpointConfigHandler =
                new CheckpointConfigHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        CheckpointConfigHeaders.getInstance(),
                        executionGraphCache,
                        executor);

        CheckpointingStatisticsHandler checkpointStatisticsHandler =
                new CheckpointingStatisticsHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        CheckpointingStatisticsHeaders.getInstance(),
                        checkpointStatsSnapshotCache,
                        executor);

        CheckpointStatisticDetailsHandler checkpointStatisticDetailsHandler =
                new CheckpointStatisticDetailsHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        CheckpointStatisticDetailsHeaders.getInstance(),
                        executor,
                        checkpointStatsSnapshotCache,
                        checkpointStatsCache);

        JobPlanHandler jobPlanHandler =
                new JobPlanHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        JobPlanHeaders.getInstance(),
                        executionGraphCache,
                        executor);

        TaskCheckpointStatisticDetailsHandler taskCheckpointStatisticDetailsHandler =
                new TaskCheckpointStatisticDetailsHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        TaskCheckpointStatisticsHeaders.getInstance(),
                        executor,
                        checkpointStatsSnapshotCache,
                        checkpointStatsCache);

        JobExceptionsHandler jobExceptionsHandler =
                new JobExceptionsHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        JobExceptionsHeaders.getInstance(),
                        executionGraphCache,
                        executor);

        JobVertexAccumulatorsHandler jobVertexAccumulatorsHandler =
                new JobVertexAccumulatorsHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        JobVertexAccumulatorsHeaders.getInstance(),
                        executionGraphCache,
                        executor);

        SubtasksAllAccumulatorsHandler subtasksAllAccumulatorsHandler =
                new SubtasksAllAccumulatorsHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        SubtasksAllAccumulatorsHeaders.getInstance(),
                        executionGraphCache,
                        executor);

        TaskManagersHandler taskManagersHandler =
                new TaskManagersHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        TaskManagersHeaders.getInstance(),
                        resourceManagerRetriever);

        TaskManagerDetailsHandler taskManagerDetailsHandler =
                new TaskManagerDetailsHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        TaskManagerDetailsHeaders.getInstance(),
                        resourceManagerRetriever,
                        metricFetcher);

        final JobDetailsHandler jobDetailsHandler =
                new JobDetailsHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        JobDetailsHeaders.getInstance(),
                        executionGraphCache,
                        executor,
                        metricFetcher);

        ApplicationDetailsHandler applicationDetailsHandler =
                new ApplicationDetailsHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        ApplicationDetailsHeaders.getInstance());

        JobManagerApplicationConfigurationHandler jobManagerApplicationConfigurationHandler =
                new JobManagerApplicationConfigurationHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        JobManagerApplicationConfigurationHeaders.getInstance(),
                        clusterConfiguration);

        ApplicationExceptionsHandler applicationExceptionsHandler =
                new ApplicationExceptionsHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        ApplicationExceptionsHeaders.getInstance());

        JobAccumulatorsHandler jobAccumulatorsHandler =
                new JobAccumulatorsHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        JobAccumulatorsHeaders.getInstance(),
                        executionGraphCache,
                        executor);

        SubtasksTimesHandler subtasksTimesHandler =
                new SubtasksTimesHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        SubtasksTimesHeaders.getInstance(),
                        executionGraphCache,
                        executor);

        final JobVertexMetricsHandler jobVertexMetricsHandler =
                new JobVertexMetricsHandler(
                        leaderRetriever, timeout, responseHeaders, metricFetcher);

        final JobVertexWatermarksHandler jobVertexWatermarksHandler =
                new JobVertexWatermarksHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        metricFetcher,
                        executionGraphCache,
                        executor);

        final JobMetricsHandler jobMetricsHandler =
                new JobMetricsHandler(leaderRetriever, timeout, responseHeaders, metricFetcher);

        final SubtaskMetricsHandler subtaskMetricsHandler =
                new SubtaskMetricsHandler(leaderRetriever, timeout, responseHeaders, metricFetcher);

        final TaskManagerMetricsHandler taskManagerMetricsHandler =
                new TaskManagerMetricsHandler(
                        leaderRetriever, timeout, responseHeaders, metricFetcher);

        final JobManagerOperatorMetricsHandler jobManagerOperatorMetricsHandler =
                new JobManagerOperatorMetricsHandler(
                        leaderRetriever, timeout, responseHeaders, metricFetcher);

        final JobManagerMetricsHandler jobManagerMetricsHandler =
                new JobManagerMetricsHandler(
                        leaderRetriever, timeout, responseHeaders, metricFetcher);

        final AggregatingTaskManagersMetricsHandler aggregatingTaskManagersMetricsHandler =
                new AggregatingTaskManagersMetricsHandler(
                        leaderRetriever, timeout, responseHeaders, executor, metricFetcher);

        final AggregatingJobsMetricsHandler aggregatingJobsMetricsHandler =
                new AggregatingJobsMetricsHandler(
                        leaderRetriever, timeout, responseHeaders, executor, metricFetcher);

        final AggregatingSubtasksMetricsHandler aggregatingSubtasksMetricsHandler =
                new AggregatingSubtasksMetricsHandler(
                        leaderRetriever, timeout, responseHeaders, executor, metricFetcher);

        final JobVertexTaskManagersHandler jobVertexTaskManagersHandler =
                new JobVertexTaskManagersHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        JobVertexTaskManagersHeaders.getInstance(),
                        executionGraphCache,
                        executor,
                        metricFetcher);

        final JobExecutionResultHandler jobExecutionResultHandler =
                new JobExecutionResultHandler(leaderRetriever, timeout, responseHeaders);

        final String defaultSavepointDir =
                clusterConfiguration.get(CheckpointingOptions.SAVEPOINT_DIRECTORY);

        final SavepointHandlers savepointHandlers = new SavepointHandlers(defaultSavepointDir);

        final SavepointHandlers.StopWithSavepointHandler stopWithSavepointHandler =
                savepointHandlers
                .new StopWithSavepointHandler(leaderRetriever, timeout, responseHeaders);

        final SavepointHandlers.SavepointTriggerHandler savepointTriggerHandler =
                savepointHandlers
                .new SavepointTriggerHandler(leaderRetriever, timeout, responseHeaders);

        final SavepointHandlers.SavepointStatusHandler savepointStatusHandler =
                new SavepointHandlers.SavepointStatusHandler(
                        leaderRetriever, timeout, responseHeaders);

        final CheckpointHandlers.CheckpointTriggerHandler checkpointTriggerHandler =
                new CheckpointHandlers.CheckpointTriggerHandler(
                        leaderRetriever, timeout, responseHeaders);

        final CheckpointHandlers.CheckpointStatusHandler checkpointStatusHandler =
                new CheckpointHandlers.CheckpointStatusHandler(
                        leaderRetriever, timeout, responseHeaders);

        final SubtaskExecutionAttemptDetailsHandler subtaskExecutionAttemptDetailsHandler =
                new SubtaskExecutionAttemptDetailsHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        SubtaskExecutionAttemptDetailsHeaders.getInstance(),
                        executionGraphCache,
                        executor,
                        metricFetcher);

        final SubtaskExecutionAttemptAccumulatorsHandler
                subtaskExecutionAttemptAccumulatorsHandler =
                        new SubtaskExecutionAttemptAccumulatorsHandler(
                                leaderRetriever,
                                timeout,
                                responseHeaders,
                                SubtaskExecutionAttemptAccumulatorsHeaders.getInstance(),
                                executionGraphCache,
                                executor);

        final SubtaskCurrentAttemptDetailsHandler subtaskCurrentAttemptDetailsHandler =
                new SubtaskCurrentAttemptDetailsHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        SubtaskCurrentAttemptDetailsHeaders.getInstance(),
                        executionGraphCache,
                        executor,
                        metricFetcher);

        final RescalingHandlers rescalingHandlers =
                new RescalingHandlers(asyncOperationStoreDuration);

        final RescalingHandlers.RescalingTriggerHandler rescalingTriggerHandler =
                rescalingHandlers
                .new RescalingTriggerHandler(leaderRetriever, timeout, responseHeaders);

        final RescalingHandlers.RescalingStatusHandler rescalingStatusHandler =
                rescalingHandlers
                .new RescalingStatusHandler(leaderRetriever, timeout, responseHeaders);

        final JobVertexBackPressureHandler jobVertexBackPressureHandler =
                new JobVertexBackPressureHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        JobVertexBackPressureHeaders.getInstance(),
                        metricFetcher);

        final ApplicationCancellationHandler applicationCancellationHandler =
                new ApplicationCancellationHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        ApplicationCancellationHeaders.getInstance());

        final JobCancellationHandler jobCancelTerminationHandler =
                new JobCancellationHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        JobCancellationHeaders.getInstance(),
                        TerminationModeQueryParameter.TerminationMode.CANCEL);

        // use a separate handler for the yarn-cancel to ensure close() is only called once
        final JobCancellationHandler yarnJobCancelTerminationHandler =
                new JobCancellationHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        JobCancellationHeaders.getInstance(),
                        TerminationModeQueryParameter.TerminationMode.CANCEL);

        // this is kept just for legacy reasons. STOP has been replaced by STOP-WITH-SAVEPOINT.
        final JobCancellationHandler jobStopTerminationHandler =
                new JobCancellationHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        JobCancellationHeaders.getInstance(),
                        TerminationModeQueryParameter.TerminationMode.STOP);

        final JobVertexDetailsHandler jobVertexDetailsHandler =
                new JobVertexDetailsHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        JobVertexDetailsHeaders.getInstance(),
                        executionGraphCache,
                        executor,
                        metricFetcher);

        final GeneratedLogUrlHandler jobManagerLogUrlHandler =
                new GeneratedLogUrlHandler(
                        localAddressFuture.thenApply(url -> url + "/#/job-manager/logs"));

        final GeneratedLogUrlHandler taskManagerLogUrlHandler =
                new GeneratedLogUrlHandler(
                        localAddressFuture.thenApply(url -> url + "/#/task-manager/<tmid>/logs"));

        final SavepointDisposalHandlers savepointDisposalHandlers =
                new SavepointDisposalHandlers(asyncOperationStoreDuration);

        final SavepointDisposalHandlers.SavepointDisposalTriggerHandler
                savepointDisposalTriggerHandler =
                        savepointDisposalHandlers
                        .new SavepointDisposalTriggerHandler(
                                leaderRetriever, timeout, responseHeaders);

        final SavepointDisposalHandlers.SavepointDisposalStatusHandler
                savepointDisposalStatusHandler =
                        savepointDisposalHandlers
                        .new SavepointDisposalStatusHandler(
                                leaderRetriever, timeout, responseHeaders);

        final ClusterDataSetListHandler clusterDataSetListHandler =
                new ClusterDataSetListHandler(
                        leaderRetriever, timeout, responseHeaders, resourceManagerRetriever);
        final ClusterDataSetDeleteHandlers clusterDataSetDeleteHandlers =
                new ClusterDataSetDeleteHandlers(asyncOperationStoreDuration);
        final ClusterDataSetDeleteHandlers.ClusterDataSetDeleteTriggerHandler
                clusterDataSetDeleteTriggerHandler =
                        clusterDataSetDeleteHandlers
                        .new ClusterDataSetDeleteTriggerHandler(
                                leaderRetriever,
                                timeout,
                                responseHeaders,
                                resourceManagerRetriever);
        final ClusterDataSetDeleteHandlers.ClusterDataSetDeleteStatusHandler
                clusterDataSetDeleteStatusHandler =
                        clusterDataSetDeleteHandlers
                        .new ClusterDataSetDeleteStatusHandler(
                                leaderRetriever, timeout, responseHeaders);

        final ClientCoordinationHandler clientCoordinationHandler =
                new ClientCoordinationHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        ClientCoordinationHeaders.getInstance());

        final ExternalCoordinationHandler externalCoordinationHandler =
                new ExternalCoordinationHandler(leaderRetriever, timeout, responseHeaders);

        final ShutdownHandler shutdownHandler =
                new ShutdownHandler(
                        leaderRetriever, timeout, responseHeaders, ShutdownHeaders.getInstance());

        final JobClientHeartbeatHandler jobClientHeartbeatHandler =
                new JobClientHeartbeatHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        JobClientHeartbeatHeaders.getInstance());

        final File webUiDir = restConfiguration.getWebUiDir();

        Optional<StaticFileServerHandler<T>> optWebContent;

        try {
            optWebContent = WebMonitorUtils.tryLoadWebContent(leaderRetriever, timeout, webUiDir);
        } catch (IOException e) {
            log.warn("Could not load web content handler.", e);
            optWebContent = Optional.empty();
        }

        handlers.add(Tuple2.of(clusterOverviewHandler.getMessageHeaders(), clusterOverviewHandler));
        handlers.add(
                Tuple2.of(
                        clusterConfigurationHandler.getMessageHeaders(),
                        clusterConfigurationHandler));
        handlers.add(
                Tuple2.of(
                        jobManagerEnvironmentHandler.getMessageHeaders(),
                        jobManagerEnvironmentHandler));
        handlers.add(
                Tuple2.of(
                        jobManagerJobEnvironmentHandler.getMessageHeaders(),
                        jobManagerJobEnvironmentHandler));
        handlers.add(Tuple2.of(dashboardConfigHandler.getMessageHeaders(), dashboardConfigHandler));
        handlers.add(Tuple2.of(jobIdsHandler.getMessageHeaders(), jobIdsHandler));
        handlers.add(Tuple2.of(jobStatusHandler.getMessageHeaders(), jobStatusHandler));
        handlers.add(Tuple2.of(jobsOverviewHandler.getMessageHeaders(), jobsOverviewHandler));
        handlers.add(
                Tuple2.of(
                        applicationsOverviewHandler.getMessageHeaders(),
                        applicationsOverviewHandler));
        handlers.add(Tuple2.of(jobConfigHandler.getMessageHeaders(), jobConfigHandler));
        handlers.add(
                Tuple2.of(checkpointConfigHandler.getMessageHeaders(), checkpointConfigHandler));
        handlers.add(
                Tuple2.of(
                        checkpointStatisticsHandler.getMessageHeaders(),
                        checkpointStatisticsHandler));
        handlers.add(
                Tuple2.of(
                        checkpointStatisticDetailsHandler.getMessageHeaders(),
                        checkpointStatisticDetailsHandler));
        handlers.add(Tuple2.of(jobPlanHandler.getMessageHeaders(), jobPlanHandler));
        handlers.add(
                Tuple2.of(
                        taskCheckpointStatisticDetailsHandler.getMessageHeaders(),
                        taskCheckpointStatisticDetailsHandler));
        handlers.add(Tuple2.of(jobExceptionsHandler.getMessageHeaders(), jobExceptionsHandler));
        handlers.add(
                Tuple2.of(
                        jobVertexAccumulatorsHandler.getMessageHeaders(),
                        jobVertexAccumulatorsHandler));
        handlers.add(
                Tuple2.of(
                        subtasksAllAccumulatorsHandler.getMessageHeaders(),
                        subtasksAllAccumulatorsHandler));
        handlers.add(Tuple2.of(jobDetailsHandler.getMessageHeaders(), jobDetailsHandler));
        handlers.add(
                Tuple2.of(
                        applicationDetailsHandler.getMessageHeaders(), applicationDetailsHandler));
        handlers.add(
                Tuple2.of(
                        jobManagerApplicationConfigurationHandler.getMessageHeaders(),
                        jobManagerApplicationConfigurationHandler));
        handlers.add(
                Tuple2.of(
                        applicationExceptionsHandler.getMessageHeaders(),
                        applicationExceptionsHandler));
        handlers.add(Tuple2.of(jobAccumulatorsHandler.getMessageHeaders(), jobAccumulatorsHandler));
        handlers.add(Tuple2.of(taskManagersHandler.getMessageHeaders(), taskManagersHandler));
        handlers.add(
                Tuple2.of(
                        taskManagerDetailsHandler.getMessageHeaders(), taskManagerDetailsHandler));
        handlers.add(Tuple2.of(subtasksTimesHandler.getMessageHeaders(), subtasksTimesHandler));
        handlers.add(
                Tuple2.of(jobVertexMetricsHandler.getMessageHeaders(), jobVertexMetricsHandler));
        handlers.add(
                Tuple2.of(
                        jobVertexWatermarksHandler.getMessageHeaders(),
                        jobVertexWatermarksHandler));
        handlers.add(Tuple2.of(jobMetricsHandler.getMessageHeaders(), jobMetricsHandler));
        handlers.add(Tuple2.of(subtaskMetricsHandler.getMessageHeaders(), subtaskMetricsHandler));
        handlers.add(
                Tuple2.of(
                        taskManagerMetricsHandler.getMessageHeaders(), taskManagerMetricsHandler));
        handlers.add(
                Tuple2.of(jobManagerMetricsHandler.getMessageHeaders(), jobManagerMetricsHandler));
        handlers.add(
                Tuple2.of(
                        jobManagerOperatorMetricsHandler.getMessageHeaders(),
                        jobManagerOperatorMetricsHandler));
        handlers.add(
                Tuple2.of(
                        aggregatingTaskManagersMetricsHandler.getMessageHeaders(),
                        aggregatingTaskManagersMetricsHandler));
        handlers.add(
                Tuple2.of(
                        aggregatingJobsMetricsHandler.getMessageHeaders(),
                        aggregatingJobsMetricsHandler));
        handlers.add(
                Tuple2.of(
                        aggregatingSubtasksMetricsHandler.getMessageHeaders(),
                        aggregatingSubtasksMetricsHandler));
        handlers.add(
                Tuple2.of(
                        jobExecutionResultHandler.getMessageHeaders(), jobExecutionResultHandler));
        handlers.add(
                Tuple2.of(savepointTriggerHandler.getMessageHeaders(), savepointTriggerHandler));
        handlers.add(
                Tuple2.of(stopWithSavepointHandler.getMessageHeaders(), stopWithSavepointHandler));
        handlers.add(Tuple2.of(savepointStatusHandler.getMessageHeaders(), savepointStatusHandler));
        handlers.add(
                Tuple2.of(checkpointTriggerHandler.getMessageHeaders(), checkpointTriggerHandler));
        handlers.add(
                Tuple2.of(checkpointStatusHandler.getMessageHeaders(), checkpointStatusHandler));
        handlers.add(
                Tuple2.of(
                        subtaskExecutionAttemptDetailsHandler.getMessageHeaders(),
                        subtaskExecutionAttemptDetailsHandler));
        handlers.add(
                Tuple2.of(
                        subtaskExecutionAttemptAccumulatorsHandler.getMessageHeaders(),
                        subtaskExecutionAttemptAccumulatorsHandler));
        handlers.add(
                Tuple2.of(
                        subtaskCurrentAttemptDetailsHandler.getMessageHeaders(),
                        subtaskCurrentAttemptDetailsHandler));
        handlers.add(
                Tuple2.of(
                        jobVertexTaskManagersHandler.getMessageHeaders(),
                        jobVertexTaskManagersHandler));
        handlers.add(
                Tuple2.of(
                        jobVertexBackPressureHandler.getMessageHeaders(),
                        jobVertexBackPressureHandler));
        handlers.add(
                Tuple2.of(
                        jobManagerJobConfigurationHandler.getMessageHeaders(),
                        jobManagerJobConfigurationHandler));

        final Optional<EnvironmentInfoUtils.EnvironmentContext> yarnLogUrlContext =
                getYarnLogUrlEnvironmentContext();
        if (yarnLogUrlContext.isPresent()) {
            final JobManagerLogUrlHandler yarnJobManagerLogUrlHandler =
                    new JobManagerLogUrlHandler(
                            leaderRetriever,
                            timeout,
                            responseHeaders,
                            JobManagerLogUrlHeaders.getInstance(),
                            yarnLogUrlContext.get());
            final TaskManagerLogUrlHandler yarnTaskManagerLogUrlHandler =
                    new TaskManagerLogUrlHandler(
                            leaderRetriever,
                            timeout,
                            responseHeaders,
                            TaskManagerLogUrlHeaders.getInstance(),
                            executionGraphCache,
                            executor,
                            yarnLogUrlContext.get());
            handlers.add(
                    Tuple2.of(JobManagerLogUrlHeaders.getInstance(), yarnJobManagerLogUrlHandler));
            handlers.add(
                    Tuple2.of(
                            TaskManagerLogUrlHeaders.getInstance(), yarnTaskManagerLogUrlHandler));
        } else {
            handlers.add(Tuple2.of(JobManagerLogUrlHeaders.getInstance(), jobManagerLogUrlHandler));
            handlers.add(
                    Tuple2.of(TaskManagerLogUrlHeaders.getInstance(), taskManagerLogUrlHandler));
        }

        final AbstractRestHandler<?, ?, ?, ?> jobVertexFlameGraphHandler;
        if (clusterConfiguration.get(RestOptions.ENABLE_FLAMEGRAPH)) {
            jobVertexFlameGraphHandler =
                    new JobVertexFlameGraphHandler(
                            leaderRetriever,
                            timeout,
                            responseHeaders,
                            executionGraphCache,
                            executor,
                            initializeThreadInfoTracker(executor));
        } else {
            jobVertexFlameGraphHandler =
                    JobVertexFlameGraphHandler.disabledHandler(
                            leaderRetriever, timeout, responseHeaders);
        }
        handlers.add(
                Tuple2.of(
                        jobVertexFlameGraphHandler.getMessageHeaders(),
                        jobVertexFlameGraphHandler));

        handlers.add(
                Tuple2.of(
                        applicationCancellationHandler.getMessageHeaders(),
                        applicationCancellationHandler));
        handlers.add(
                Tuple2.of(
                        jobCancelTerminationHandler.getMessageHeaders(),
                        jobCancelTerminationHandler));
        handlers.add(
                Tuple2.of(jobVertexDetailsHandler.getMessageHeaders(), jobVertexDetailsHandler));
        handlers.add(
                Tuple2.of(rescalingTriggerHandler.getMessageHeaders(), rescalingTriggerHandler));
        handlers.add(Tuple2.of(rescalingStatusHandler.getMessageHeaders(), rescalingStatusHandler));
        handlers.add(
                Tuple2.of(
                        savepointDisposalTriggerHandler.getMessageHeaders(),
                        savepointDisposalTriggerHandler));
        handlers.add(
                Tuple2.of(
                        savepointDisposalStatusHandler.getMessageHeaders(),
                        savepointDisposalStatusHandler));
        handlers.add(
                Tuple2.of(
                        clusterDataSetListHandler.getMessageHeaders(), clusterDataSetListHandler));
        handlers.add(
                Tuple2.of(
                        clusterDataSetDeleteTriggerHandler.getMessageHeaders(),
                        clusterDataSetDeleteTriggerHandler));
        handlers.add(
                Tuple2.of(
                        clusterDataSetDeleteStatusHandler.getMessageHeaders(),
                        clusterDataSetDeleteStatusHandler));
        handlers.add(
                Tuple2.of(
                        clientCoordinationHandler.getMessageHeaders(), clientCoordinationHandler));
        handlers.add(
                Tuple2.of(ExternalCoordinationHeaders.getInstance(), externalCoordinationHandler));

        // TODO: Remove once the Yarn proxy can forward all REST verbs
        handlers.add(
                Tuple2.of(
                        YarnCancelJobTerminationHeaders.getInstance(),
                        yarnJobCancelTerminationHandler));
        handlers.add(
                Tuple2.of(YarnStopJobTerminationHeaders.getInstance(), jobStopTerminationHandler));

        handlers.add(Tuple2.of(shutdownHandler.getMessageHeaders(), shutdownHandler));

        handlers.add(
                Tuple2.of(
                        jobClientHeartbeatHandler.getMessageHeaders(), jobClientHeartbeatHandler));

        optWebContent.ifPresent(
                webContent -> {
                    handlers.add(
                            Tuple2.of(WebContentHandlerSpecification.getInstance(), webContent));
                    hasWebUI = true;
                });

        // load the log and stdout file handler for the main cluster component
        final WebMonitorUtils.LogFileLocation logFileLocation =
                WebMonitorUtils.LogFileLocation.find(clusterConfiguration);

        final JobManagerLogFileHandler jobManagerLogFileHandler =
                new JobManagerLogFileHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        JobManagerLogFileHeader.getInstance(),
                        logFileLocation.logFile);

        final JobManagerLogFileHandler jobManagerStdoutFileHandler =
                new JobManagerLogFileHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        JobManagerStdoutFileHeader.getInstance(),
                        logFileLocation.stdOutFile);

        final JobManagerCustomLogHandler jobManagerCustomLogHandler =
                new JobManagerCustomLogHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        JobManagerCustomLogHeaders.getInstance(),
                        logFileLocation.logDir);

        final JobManagerLogListHandler jobManagerLogListHandler =
                new JobManagerLogListHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        JobManagerLogListHeaders.getInstance(),
                        logFileLocation.logDir);

        final JobManagerThreadDumpHandler jobManagerThreadDumpHandler =
                new JobManagerThreadDumpHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        JobManagerThreadDumpHeaders.getInstance());

        handlers.add(Tuple2.of(JobManagerLogFileHeader.getInstance(), jobManagerLogFileHandler));
        handlers.add(
                Tuple2.of(JobManagerStdoutFileHeader.getInstance(), jobManagerStdoutFileHandler));
        handlers.add(
                Tuple2.of(JobManagerCustomLogHeaders.getInstance(), jobManagerCustomLogHandler));
        handlers.add(Tuple2.of(JobManagerLogListHeaders.getInstance(), jobManagerLogListHandler));
        handlers.add(
                Tuple2.of(JobManagerThreadDumpHeaders.getInstance(), jobManagerThreadDumpHandler));

        final Duration cacheEntryDuration =
                Duration.ofMillis(restConfiguration.getRefreshInterval());

        // load profiler relative handlers
        if (clusterConfiguration.get(RestOptions.ENABLE_PROFILER)) {
            final JobManagerProfilingHandler jobManagerProfilingHandler =
                    new JobManagerProfilingHandler(
                            leaderRetriever,
                            timeout,
                            responseHeaders,
                            JobManagerProfilingHeaders.getInstance(),
                            clusterConfiguration);
            final JobManagerProfilingListHandler jobManagerProfilingListHandler =
                    new JobManagerProfilingListHandler(
                            leaderRetriever,
                            timeout,
                            responseHeaders,
                            JobManagerProfilingListHeaders.getInstance(),
                            clusterConfiguration);
            final JobManagerProfilingFileHandler jobManagerProfilingFileHandler =
                    new JobManagerProfilingFileHandler(
                            leaderRetriever,
                            timeout,
                            responseHeaders,
                            JobManagerProfilingFileHeaders.getInstance(),
                            clusterConfiguration);

            final TaskManagerProfilingHandler taskManagerProfilingHandler =
                    new TaskManagerProfilingHandler(
                            leaderRetriever,
                            timeout,
                            responseHeaders,
                            TaskManagerProfilingHeaders.getInstance(),
                            resourceManagerRetriever,
                            clusterConfiguration);

            final TaskManagerProfilingListHandler taskManagerProfilingListHandler =
                    new TaskManagerProfilingListHandler(
                            leaderRetriever,
                            timeout,
                            responseHeaders,
                            TaskManagerProfilingListHeaders.getInstance(),
                            resourceManagerRetriever);
            final TaskManagerProfilingFileHandler taskManagerProfilingFileHandler =
                    new TaskManagerProfilingFileHandler(
                            leaderRetriever,
                            timeout,
                            responseHeaders,
                            TaskManagerProfilingFileHeaders.getInstance(),
                            resourceManagerRetriever,
                            transientBlobService,
                            cacheEntryDuration);
            handlers.add(
                    Tuple2.of(
                            JobManagerProfilingHeaders.getInstance(), jobManagerProfilingHandler));
            handlers.add(
                    Tuple2.of(
                            JobManagerProfilingListHeaders.getInstance(),
                            jobManagerProfilingListHandler));
            handlers.add(
                    Tuple2.of(
                            JobManagerProfilingFileHeaders.getInstance(),
                            jobManagerProfilingFileHandler));
            handlers.add(
                    Tuple2.of(
                            TaskManagerProfilingHeaders.getInstance(),
                            taskManagerProfilingHandler));
            handlers.add(
                    Tuple2.of(
                            TaskManagerProfilingListHeaders.getInstance(),
                            taskManagerProfilingListHandler));
            handlers.add(
                    Tuple2.of(
                            TaskManagerProfilingFileHeaders.getInstance(),
                            taskManagerProfilingFileHandler));
        }

        // TaskManager log and stdout file handler

        final TaskManagerLogFileHandler taskManagerLogFileHandler =
                new TaskManagerLogFileHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        TaskManagerLogFileHeaders.getInstance(),
                        resourceManagerRetriever,
                        transientBlobService,
                        cacheEntryDuration);

        final TaskManagerStdoutFileHandler taskManagerStdoutFileHandler =
                new TaskManagerStdoutFileHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        TaskManagerStdoutFileHeaders.getInstance(),
                        resourceManagerRetriever,
                        transientBlobService,
                        cacheEntryDuration);

        final TaskManagerCustomLogHandler taskManagerCustomLogHandler =
                new TaskManagerCustomLogHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        TaskManagerCustomLogHeaders.getInstance(),
                        resourceManagerRetriever,
                        transientBlobService,
                        cacheEntryDuration);

        final TaskManagerLogListHandler taskManagerLogListHandler =
                new TaskManagerLogListHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        TaskManagerLogsHeaders.getInstance(),
                        resourceManagerRetriever);

        final TaskManagerThreadDumpHandler taskManagerThreadDumpFileHandler =
                new TaskManagerThreadDumpHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        TaskManagerThreadDumpHeaders.getInstance(),
                        resourceManagerRetriever);

        handlers.add(Tuple2.of(TaskManagerLogFileHeaders.getInstance(), taskManagerLogFileHandler));
        handlers.add(
                Tuple2.of(
                        TaskManagerStdoutFileHeaders.getInstance(), taskManagerStdoutFileHandler));
        handlers.add(
                Tuple2.of(TaskManagerCustomLogHeaders.getInstance(), taskManagerCustomLogHandler));
        handlers.add(Tuple2.of(TaskManagerLogsHeaders.getInstance(), taskManagerLogListHandler));
        handlers.add(
                Tuple2.of(
                        TaskManagerThreadDumpHeaders.getInstance(),
                        taskManagerThreadDumpFileHandler));

        final JobResourceRequirementsHandler jobResourceRequirementsHandler =
                new JobResourceRequirementsHandler(leaderRetriever, timeout, responseHeaders);
        final JobResourceRequirementsUpdateHandler jobResourceRequirementsUpdateHandler =
                new JobResourceRequirementsUpdateHandler(leaderRetriever, timeout, responseHeaders);

        handlers.add(
                Tuple2.of(
                        jobResourceRequirementsHandler.getMessageHeaders(),
                        jobResourceRequirementsHandler));
        handlers.add(
                Tuple2.of(
                        jobResourceRequirementsUpdateHandler.getMessageHeaders(),
                        jobResourceRequirementsUpdateHandler));

        final JobRescaleConfigHandler jobRescaleConfigHandler =
                new JobRescaleConfigHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        JobRescaleConfigHeaders.getInstance(),
                        executionGraphCache,
                        executor);
        handlers.add(
                Tuple2.of(jobRescaleConfigHandler.getMessageHeaders(), jobRescaleConfigHandler));

        final JobRescaleDetailsHandler jobRescaleDetailsHandler =
                new JobRescaleDetailsHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        JobRescaleDetailsHeaders.getInstance(),
                        executionGraphCache,
                        executor);
        handlers.add(
                Tuple2.of(jobRescaleDetailsHandler.getMessageHeaders(), jobRescaleDetailsHandler));

        final JobRescalesOverviewHandler jobRescalesOverviewHandler =
                new JobRescalesOverviewHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        JobRescalesOverviewHeaders.getInstance(),
                        executionGraphCache,
                        executor);
        handlers.add(
                Tuple2.of(
                        jobRescalesOverviewHandler.getMessageHeaders(),
                        jobRescalesOverviewHandler));

        final JobRescalesSummaryHandler jobRescalesSummaryHandler =
                new JobRescalesSummaryHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        JobRescalesSummaryHeaders.getInstance(),
                        executionGraphCache,
                        executor);
        handlers.add(
                Tuple2.of(
                        jobRescalesSummaryHandler.getMessageHeaders(), jobRescalesSummaryHandler));

        final JobRescalesHistoryHandler jobRescalesHistoryHandler =
                new JobRescalesHistoryHandler(
                        leaderRetriever,
                        timeout,
                        responseHeaders,
                        JobRescalesHistoryHeaders.getInstance(),
                        executionGraphCache,
                        executor);
        handlers.add(
                Tuple2.of(
                        jobRescalesHistoryHandler.getMessageHeaders(), jobRescalesHistoryHandler));

        handlers.stream()
                .map(tuple -> tuple.f1)
                .filter(handler -> handler instanceof JsonArchivist)
                .forEachOrdered(handler -> jobArchivingHandlers.add((JsonArchivist) handler));

        handlers.stream()
                .map(tuple -> tuple.f1)
                .filter(handler -> handler instanceof ApplicationJsonArchivist)
                .forEachOrdered(
                        handler ->
                                applicationArchivingHandlers.add(
                                        (ApplicationJsonArchivist) handler));

        return handlers;
    }

    protected Collection<Tuple2<RestHandlerSpecification, ChannelInboundHandler>>
            initializeWebSubmissionHandlers(final CompletableFuture<String> localAddressFuture) {
        return Collections.emptyList();
    }

    @Override
    public void startInternal() throws Exception {
        leaderElection.startLeaderElection(this);

        startExecutionGraphCacheCleanupTask();

        if (hasWebUI) {
            log.info("Web frontend listening at {}.", getRestBaseUrl());
        }
    }

    private void startExecutionGraphCacheCleanupTask() {
        final long cleanupInterval = 2 * restConfiguration.getRefreshInterval();
        executionGraphCleanupTask =
                executor.scheduleWithFixedDelay(
                        executionGraphCache::cleanup,
                        cleanupInterval,
                        cleanupInterval,
                        TimeUnit.MILLISECONDS);
    }

    @Override
    protected CompletableFuture<Void> shutDownInternal() {
        if (executionGraphCleanupTask != null) {
            executionGraphCleanupTask.cancel(false);
        }

        executionGraphCache.close();

        final CompletableFuture<Void> shutdownFuture =
                FutureUtils.runAfterwards(
                        super.shutDownInternal(),
                        () -> ExecutorUtils.gracefulShutdown(10, TimeUnit.SECONDS, executor));

        final File webUiDir = restConfiguration.getWebUiDir();

        return FutureUtils.runAfterwardsAsync(
                shutdownFuture,
                () -> {
                    Exception exception = null;
                    try {
                        log.info("Removing cache directory {}", webUiDir);
                        FileUtils.deleteDirectory(webUiDir);
                    } catch (Exception e) {
                        exception = e;
                    }

                    try {
                        if (leaderElection != null) {
                            leaderElection.close();
                        }
                    } catch (Exception e) {
                        exception = ExceptionUtils.firstOrSuppressed(e, exception);
                    }

                    if (exception != null) {
                        throw exception;
                    }
                });
    }

    // -------------------------------------------------------------------------
    // LeaderContender
    // -------------------------------------------------------------------------

    @Override
    public void grantLeadership(final UUID leaderSessionID) {
        log.info(
                "{} was granted leadership with leaderSessionID={}",
                getRestBaseUrl(),
                leaderSessionID);
        leaderElection.confirmLeadershipAsync(leaderSessionID, getRestBaseUrl());
    }

    @Override
    public void revokeLeadership() {
        log.info("{} lost leadership", getRestBaseUrl());
    }

    @Override
    public void handleError(final Exception exception) {
        fatalErrorHandler.onFatalError(exception);
    }

    @Override
    public Collection<ArchivedJson> archiveJsonWithPath(ExecutionGraphInfo executionGraphInfo)
            throws IOException {
        Collection<ArchivedJson> archivedJson = new ArrayList<>(jobArchivingHandlers.size());
        for (JsonArchivist archivist : jobArchivingHandlers) {
            Collection<ArchivedJson> subArchive = archivist.archiveJsonWithPath(executionGraphInfo);
            archivedJson.addAll(subArchive);
        }
        return archivedJson;
    }

    @Override
    public Collection<ArchivedJson> archiveApplicationWithPath(
            ArchivedApplication archivedApplication) throws IOException {
        Collection<ArchivedJson> archivedJson =
                new ArrayList<>(applicationArchivingHandlers.size());
        for (ApplicationJsonArchivist archivist : applicationArchivingHandlers) {
            Collection<ArchivedJson> subArchive =
                    archivist.archiveApplicationWithPath(archivedApplication);
            archivedJson.addAll(subArchive);
        }
        return archivedJson;
    }

    public static ScheduledExecutorService createExecutorService(
            int numThreads, int threadPriority, String componentName) {
        if (threadPriority < Thread.MIN_PRIORITY || threadPriority > Thread.MAX_PRIORITY) {
            throw new IllegalArgumentException(
                    String.format(
                            "The thread priority must be within (%s, %s) but it was %s.",
                            Thread.MIN_PRIORITY, Thread.MAX_PRIORITY, threadPriority));
        }

        return Executors.newScheduledThreadPool(
                numThreads,
                new ExecutorThreadFactory.Builder()
                        .setThreadPriority(threadPriority)
                        .setPoolName("Flink-" + componentName)
                        .build());
    }
}
