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

package org.apache.flink.runtime.webmonitor.history;

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.GlobalConfiguration;
import org.apache.flink.configuration.HistoryServerOptions;
import org.apache.flink.configuration.IllegalConfigurationException;
import org.apache.flink.core.fs.FileSystem;
import org.apache.flink.core.fs.Path;
import org.apache.flink.core.plugin.PluginUtils;
import org.apache.flink.runtime.history.FsJsonArchivist;
import org.apache.flink.runtime.io.network.netty.SSLHandlerFactory;
import org.apache.flink.runtime.net.SSLUtils;
import org.apache.flink.runtime.rest.handler.job.GeneratedLogUrlHandler;
import org.apache.flink.runtime.rest.handler.router.Router;
import org.apache.flink.runtime.rest.messages.DashboardConfiguration;
import org.apache.flink.runtime.rest.messages.JobManagerLogUrlHeaders;
import org.apache.flink.runtime.rest.messages.TaskManagerLogUrlHeaders;
import org.apache.flink.runtime.security.SecurityConfiguration;
import org.apache.flink.runtime.security.SecurityUtils;
import org.apache.flink.runtime.util.EnvironmentInformation;
import org.apache.flink.runtime.util.Runnables;
import org.apache.flink.runtime.webmonitor.history.retaining.CompositeArchiveRetainedStrategy;
import org.apache.flink.runtime.webmonitor.utils.LogUrlUtil;
import org.apache.flink.runtime.webmonitor.utils.WebFrontendBootstrap;
import org.apache.flink.util.ExceptionUtils;
import org.apache.flink.util.ExecutorUtils;
import org.apache.flink.util.FatalExitExceptionHandler;
import org.apache.flink.util.FileUtils;
import org.apache.flink.util.FlinkException;
import org.apache.flink.util.ParameterTool;
import org.apache.flink.util.Preconditions;
import org.apache.flink.util.ShutdownHookUtil;
import org.apache.flink.util.concurrent.ExecutorThreadFactory;
import org.apache.flink.util.jackson.JacksonMapperFactory;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.UndeclaredThrowableException;
import java.nio.file.Files;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

import static org.apache.flink.configuration.HistoryServerOptions.HISTORY_SERVER_CACHED_RETAINED_JOBS;
import static org.apache.flink.configuration.HistoryServerOptions.HISTORY_SERVER_LAZY_FETCH_EXECUTOR_COMMON_POOL_SIZE;
import static org.apache.flink.configuration.HistoryServerOptions.HISTORY_SERVER_LAZY_FETCH_EXECUTOR_INDIVIDUAL_POOL_SIZE;
import static org.apache.flink.configuration.HistoryServerOptions.HISTORY_SERVER_NUM_CACHED_MOST_RECENTLY_VIEWED_JOBS;
import static org.apache.flink.configuration.HistoryServerOptions.HistoryServerArchiveLoadMode.LAZY;
import static org.apache.flink.runtime.webmonitor.history.HistoryServerApplicationArchiveFetcher.APPLICATIONS_SUBDIR;
import static org.apache.flink.runtime.webmonitor.history.HistoryServerApplicationArchiveFetcher.APPLICATION_OVERVIEWS_SUBDIR;
import static org.apache.flink.runtime.webmonitor.history.HistoryServerArchiveFetcher.JOBS_SUBDIR;
import static org.apache.flink.runtime.webmonitor.history.HistoryServerArchiveFetcher.JOB_OVERVIEWS_SUBDIR;

/**
 * The HistoryServer provides a WebInterface and REST API to retrieve information about finished
 * jobs for which the JobManager may have already shut down.
 *
 * <p>The HistoryServer regularly checks a set of directories for job archives created by the {@link
 * FsJsonArchivist} and caches these in a local directory. See {@link HistoryServerArchiveFetcher}.
 *
 * <p>All configuration options are defined in{@link HistoryServerOptions}.
 *
 * <p>The WebInterface only displays the "Completed Jobs" page.
 *
 * <p>The REST API is limited to
 *
 * <ul>
 *   <li>/config
 *   <li>/joboverview
 *   <li>/jobs/:jobid/*
 *   <li>/applications/overview
 *   <li>/applications/:applicationid/*
 * </ul>
 *
 * <p>and relies on static files that are served by the {@link
 * HistoryServerStaticFileServerHandler}.
 */
public class HistoryServer {

    private static final Logger LOG = LoggerFactory.getLogger(HistoryServer.class);
    private static final ObjectMapper OBJECT_MAPPER = JacksonMapperFactory.createObjectMapper();

    private final Configuration config;

    private final String webAddress;
    private final int webPort;
    private final long webRefreshIntervalMillis;
    private final File webDir;

    /**
     * The archive fetcher is responsible for fetching job archives that are not part of an
     * application (legacy jobs created before application archiving was introduced in FLINK-38761).
     */
    private final HistoryServerArchiveFetcher<?> archiveFetcher;

    /**
     * The archive fetcher is responsible for fetching application archives and their associated job
     * archives.
     */
    private final HistoryServerApplicationArchiveFetcher<?> applicationArchiveFetcher;

    @Nullable private final SSLHandlerFactory serverSSLFactory;
    private WebFrontendBootstrap netty;

    private final long refreshIntervalMillis;
    private final ScheduledExecutorService executor =
            Executors.newSingleThreadScheduledExecutor(
                    new ExecutorThreadFactory("Flink-HistoryServer-ArchiveFetcher"));

    private final Object startupShutdownLock = new Object();
    private final AtomicBoolean shutdownRequested = new AtomicBoolean(false);
    private final Thread shutdownHook;

    private final ArchiveStorage<?> archiveStorage;
    private final HistoryServerOptions.HistoryServerArchiveLoadMode archiveLoadMode;
    private final AbstractHistoryServerHandler<?> historyServerHandler;

    public static void main(String[] args) throws Exception {
        EnvironmentInformation.logEnvironmentInfo(LOG, "HistoryServer", args);

        ParameterTool pt = ParameterTool.fromArgs(args);
        String configDir = pt.getRequired("configDir");

        LOG.info("Loading configuration from {}", configDir);
        final Configuration flinkConfig = GlobalConfiguration.loadConfiguration(configDir);

        FileSystem.initialize(
                flinkConfig, PluginUtils.createPluginManagerFromRootFolder(flinkConfig));

        // run the history server
        SecurityUtils.install(new SecurityConfiguration(flinkConfig));

        try {
            SecurityUtils.getInstalledContext()
                    .runSecured(
                            new Callable<Integer>() {
                                @Override
                                public Integer call() throws Exception {
                                    HistoryServer hs = new HistoryServer(flinkConfig);
                                    hs.run();
                                    return 0;
                                }
                            });
            System.exit(0);
        } catch (Throwable t) {
            final Throwable strippedThrowable =
                    ExceptionUtils.stripException(t, UndeclaredThrowableException.class);
            LOG.error("Failed to run HistoryServer.", strippedThrowable);
            strippedThrowable.printStackTrace();
            System.exit(1);
        }
    }

    public HistoryServer(Configuration config) throws IOException, FlinkException {
        this(config, (event) -> {}, (event) -> {});
    }

    /**
     * Creates HistoryServer instance.
     *
     * @param config configuration
     * @param jobArchiveEventListener Listener for job archive operations. First param is operation,
     *     second param is id of the job.
     * @throws IOException When creation of SSL factory failed
     * @throws FlinkException When configuration error occurred
     */
    public HistoryServer(
            Configuration config,
            Consumer<HistoryServerArchiveFetcher.ArchiveEvent> jobArchiveEventListener,
            Consumer<HistoryServerApplicationArchiveFetcher.ArchiveEvent>
                    applicationArchiveEventListener)
            throws IOException, FlinkException {
        Preconditions.checkNotNull(config);
        Preconditions.checkNotNull(jobArchiveEventListener);

        this.config = config;
        if (HistoryServerUtils.isSSLEnabled(config)) {
            LOG.info("Enabling SSL for the history server.");
            try {
                this.serverSSLFactory = SSLUtils.createRestServerSSLEngineFactory(config);
            } catch (Exception e) {
                throw new IOException("Failed to initialize SSLContext for the history server.", e);
            }
        } else {
            this.serverSSLFactory = null;
        }

        webAddress = config.get(HistoryServerOptions.HISTORY_SERVER_WEB_ADDRESS);
        webPort = config.get(HistoryServerOptions.HISTORY_SERVER_WEB_PORT);
        webRefreshIntervalMillis =
                config.get(HistoryServerOptions.HISTORY_SERVER_WEB_REFRESH_INTERVAL).toMillis();

        webDir = clearWebDir(config);

        boolean cleanupExpiredJobs =
                config.get(HistoryServerOptions.HISTORY_SERVER_CLEANUP_EXPIRED_JOBS);
        boolean cleanupExpiredApplications =
                config.get(HistoryServerOptions.HISTORY_SERVER_CLEANUP_EXPIRED_APPLICATIONS);

        String refreshDirectories = config.get(HistoryServerOptions.HISTORY_SERVER_ARCHIVE_DIRS);
        if (refreshDirectories == null) {
            throw new FlinkException(
                    HistoryServerOptions.HISTORY_SERVER_ARCHIVE_DIRS + " was not configured.");
        }
        List<RefreshLocation> refreshDirs = new ArrayList<>();
        for (String refreshDirectory : refreshDirectories.split(",")) {
            try {
                Path refreshPath = new Path(refreshDirectory);
                FileSystem refreshFS = refreshPath.getFileSystem();
                refreshDirs.add(new RefreshLocation(refreshPath, refreshFS));
            } catch (Exception e) {
                // there's most likely something wrong with the path itself, so we ignore it from
                // here on
                LOG.warn(
                        "Failed to create Path or FileSystem for directory '{}'. Directory will not be monitored.",
                        refreshDirectory,
                        e);
            }
        }

        if (refreshDirs.isEmpty()) {
            throw new FlinkException(
                    "Failed to validate any of the configured directories to monitor.");
        }
        refreshIntervalMillis =
                config.get(HistoryServerOptions.HISTORY_SERVER_ARCHIVE_REFRESH_INTERVAL).toMillis();

        archiveLoadMode = config.get(HistoryServerOptions.HISTORY_SERVER_ARCHIVE_LOAD_MODE);
        HistoryServerOptions.HistoryServerArchiveStorageType archiveStorageType =
                config.get(HistoryServerOptions.HISTORY_SERVER_ARCHIVE_STORAGE_TYPE);
        LOG.info(
                "HistoryServer effective configuration: storage.type={}, load.mode={}, "
                        + "retained-jobs={}, retained-applications={}, retained-ttl={}, "
                        + "clean-expired-jobs={}, clean-expired-applications={}.",
                archiveStorageType,
                archiveLoadMode,
                config.get(HistoryServerOptions.HISTORY_SERVER_RETAINED_JOBS),
                config.get(HistoryServerOptions.HISTORY_SERVER_RETAINED_APPLICATIONS),
                config.getOptional(HistoryServerOptions.HISTORY_SERVER_RETAINED_TTL)
                        .map(Object::toString)
                        .orElse("unset"),
                cleanupExpiredJobs,
                cleanupExpiredApplications);
        AbstractHistoryServerHandler.HistoryServerHandlerFactory historyServerHandlerFactory;
        switch (archiveStorageType) {
            case FILE:
                // create directories for job and application overview updates
                Files.createDirectories(webDir.toPath().resolve(JOBS_SUBDIR));
                Files.createDirectories(webDir.toPath().resolve(JOB_OVERVIEWS_SUBDIR));
                Files.createDirectories(webDir.toPath().resolve(APPLICATIONS_SUBDIR));
                Files.createDirectories(webDir.toPath().resolve(APPLICATION_OVERVIEWS_SUBDIR));
                archiveStorage = new FileArchiveStorage(webDir);
                historyServerHandlerFactory =
                        createFileHandlerFactory((FileArchiveStorage) archiveStorage, webDir);
                break;
            case ROCKSDB:
                File dbPath = new File(webDir, "rocksdb-" + UUID.randomUUID());
                Files.createDirectories(dbPath.toPath());
                archiveStorage = new RocksDBArchiveStorage(dbPath, config);
                historyServerHandlerFactory =
                        createRocksDBHandlerFactory((RocksDBArchiveStorage) archiveStorage, webDir);
                break;
            default:
                throw new FlinkException("Unsupported archive storage type: " + archiveStorageType);
        }

        ConcurrentHashMap<String, ArchiveMetaInfo> archiveMetaInfoCache = new ConcurrentHashMap<>();
        ConcurrentHashMap<String, ArchiveMetaInfo> applicationArchiveMetaInfoCache =
                new ConcurrentHashMap<>();
        int lazyFetchExecutorCommonPoolSize =
                config.get(HISTORY_SERVER_LAZY_FETCH_EXECUTOR_COMMON_POOL_SIZE);
        int lazyFetchExecutorIndividualPoolSize =
                config.get(HISTORY_SERVER_LAZY_FETCH_EXECUTOR_INDIVIDUAL_POOL_SIZE);
        int cachedRetainedJobs = getCachedRetainedJobs(config);
        int numCachedMostRecentlyViewedJobs = getNumCachedMostRecentlyViewedJobs(config);
        if (cachedRetainedJobs > 0) {
            int retainedJobs = config.get(HistoryServerOptions.HISTORY_SERVER_RETAINED_JOBS);
            if (retainedJobs > 0 && cachedRetainedJobs > retainedJobs) {
                LOG.warn(
                        "{} ({}) is larger than {} ({}), so it has no extra effect.",
                        HISTORY_SERVER_CACHED_RETAINED_JOBS.key(),
                        cachedRetainedJobs,
                        HistoryServerOptions.HISTORY_SERVER_RETAINED_JOBS.key(),
                        retainedJobs);
            }
            if (!LAZY.equals(archiveLoadMode)) {
                LOG.warn(
                        "{} is set but the load mode is {}, evicted archives cannot be fetched on demand.",
                        HISTORY_SERVER_CACHED_RETAINED_JOBS.key(),
                        archiveLoadMode);
            }
        }
        LOG.info(
                "Cached retained jobs: {}, cached most recently viewed jobs: {}.",
                cachedRetainedJobs,
                numCachedMostRecentlyViewedJobs);
        archiveFetcher =
                new HistoryServerArchiveFetcher<>(
                        refreshDirs,
                        webDir,
                        jobArchiveEventListener,
                        cleanupExpiredJobs,
                        CompositeArchiveRetainedStrategy.createForJobFromConfig(config),
                        archiveStorage,
                        archiveMetaInfoCache,
                        lazyFetchExecutorCommonPoolSize,
                        lazyFetchExecutorIndividualPoolSize,
                        cachedRetainedJobs,
                        numCachedMostRecentlyViewedJobs);
        applicationArchiveFetcher =
                new HistoryServerApplicationArchiveFetcher<>(
                        refreshDirs,
                        webDir,
                        applicationArchiveEventListener,
                        cleanupExpiredApplications,
                        CompositeArchiveRetainedStrategy.createForApplicationFromConfig(config),
                        archiveStorage,
                        archiveMetaInfoCache,
                        applicationArchiveMetaInfoCache,
                        lazyFetchExecutorCommonPoolSize,
                        lazyFetchExecutorIndividualPoolSize,
                        archiveFetcher);

        historyServerHandler =
                historyServerHandlerFactory.createHistoryServerHandler(
                        archiveFetcher, applicationArchiveFetcher);

        this.shutdownHook =
                ShutdownHookUtil.addShutdownHook(
                        HistoryServer.this::stop, HistoryServer.class.getSimpleName(), LOG);
    }

    private static int getCachedRetainedJobs(Configuration config) {
        int cachedRetainedJobs = config.get(HISTORY_SERVER_CACHED_RETAINED_JOBS, -1);
        if (cachedRetainedJobs == 0 || cachedRetainedJobs < -1) {
            throw new IllegalConfigurationException(
                    "Cannot set %s to 0 or less than -1",
                    HISTORY_SERVER_CACHED_RETAINED_JOBS.key());
        }
        return cachedRetainedJobs;
    }

    private static int getNumCachedMostRecentlyViewedJobs(Configuration config) {
        int numCachedMostRecentlyViewedJobs =
                config.get(HISTORY_SERVER_NUM_CACHED_MOST_RECENTLY_VIEWED_JOBS);
        if (numCachedMostRecentlyViewedJobs < 1) {
            throw new IllegalConfigurationException(
                    "Cannot set %s to less than 1",
                    HISTORY_SERVER_NUM_CACHED_MOST_RECENTLY_VIEWED_JOBS.key());
        }
        return numCachedMostRecentlyViewedJobs;
    }

    private File clearWebDir(Configuration config) throws IOException {
        String webDirectory = config.get(HistoryServerOptions.HISTORY_SERVER_WEB_DIR);
        if (webDirectory == null) {
            webDirectory =
                    System.getProperty("java.io.tmpdir")
                            + File.separator
                            + "flink-web-history-"
                            + UUID.randomUUID();
        }
        final File webDir = new File(webDirectory);
        LOG.info("Clear the web directory {}", webDir);
        if (webDir.exists() && webDir.isDirectory() && webDir.listFiles() != null) {
            // Reset the current working directory to eliminate the risk of local file leakage.
            // This is because when the current process is forcibly terminated by an external
            // command,
            // the hook methods for cleaning up local files will not be called.
            for (File subFile : webDir.listFiles()) {
                FileUtils.deleteFileOrDirectory(subFile);
            }
        }
        return webDir;
    }

    @VisibleForTesting
    File getWebDir() {
        return webDir;
    }

    @VisibleForTesting
    int getWebPort() {
        return netty.getServerPort();
    }

    @VisibleForTesting
    void fetchArchives() {
        executor.execute(getArchiveFetchingRunnable(archiveLoadMode));
    }

    public void run() {
        try {
            start();
            new CountDownLatch(1).await();
        } catch (Exception e) {
            LOG.error("Failure while running HistoryServer.", e);
        } finally {
            stop();
        }
    }

    @SuppressWarnings("unchecked")
    private AbstractHistoryServerHandler.HistoryServerHandlerFactory createFileHandlerFactory(
            FileArchiveStorage fileArchiveStorage, File webDir) {
        return (archiveFetcher, applicationArchiveFetcher) ->
                new HistoryServerStaticFileServerHandler(
                        fileArchiveStorage,
                        archiveLoadMode,
                        (HistoryServerArchiveFetcher<File>) archiveFetcher,
                        (HistoryServerApplicationArchiveFetcher<File>) applicationArchiveFetcher,
                        webDir);
    }

    @SuppressWarnings("unchecked")
    private AbstractHistoryServerHandler.HistoryServerHandlerFactory createRocksDBHandlerFactory(
            RocksDBArchiveStorage rocksDBArchiveStorage, File webDir) {
        return (archiveFetcher, applicationArchiveFetcher) ->
                new HistoryServerRocksDBHandler(
                        rocksDBArchiveStorage,
                        archiveLoadMode,
                        (HistoryServerArchiveFetcher<String>) archiveFetcher,
                        (HistoryServerApplicationArchiveFetcher<String>) applicationArchiveFetcher,
                        webDir);
    }

    // ------------------------------------------------------------------------
    // Life-cycle
    // ------------------------------------------------------------------------

    void start() throws IOException, InterruptedException {
        synchronized (startupShutdownLock) {
            LOG.info("Starting history server.");

            Files.createDirectories(webDir.toPath());
            LOG.info("Using directory {} as local cache.", webDir);

            Router router = new Router();

            LogUrlUtil.getValidLogUrlPattern(
                            config, HistoryServerOptions.HISTORY_SERVER_JOBMANAGER_LOG_URL_PATTERN)
                    .ifPresent(
                            pattern ->
                                    router.addGet(
                                            JobManagerLogUrlHeaders.getInstance()
                                                    .getTargetRestEndpointURL(),
                                            new GeneratedLogUrlHandler(
                                                    CompletableFuture.completedFuture(pattern))));
            LogUrlUtil.getValidLogUrlPattern(
                            config, HistoryServerOptions.HISTORY_SERVER_TASKMANAGER_LOG_URL_PATTERN)
                    .ifPresent(
                            pattern ->
                                    router.addGet(
                                            TaskManagerLogUrlHeaders.getInstance()
                                                    .getTargetRestEndpointURL(),
                                            new GeneratedLogUrlHandler(
                                                    CompletableFuture.completedFuture(pattern))));

            createDashboardConfigFile();
            router.addGet("/:*", historyServerHandler);

            if (LAZY.equals(archiveLoadMode)) {
                executor.submit(getArchiveFetchingRunnable(archiveLoadMode));
                executor.scheduleWithFixedDelay(
                        getArchiveCleaningRunnable(),
                        refreshIntervalMillis,
                        refreshIntervalMillis,
                        TimeUnit.MILLISECONDS);
            } else {
                executor.scheduleWithFixedDelay(
                        getArchiveFetchingRunnable(archiveLoadMode),
                        0,
                        refreshIntervalMillis,
                        TimeUnit.MILLISECONDS);
            }

            netty =
                    new WebFrontendBootstrap(
                            router, LOG, webDir, serverSSLFactory, webAddress, webPort, config);
        }
    }

    private Runnable getArchiveFetchingRunnable(
            HistoryServerOptions.HistoryServerArchiveLoadMode archiveLoadMode) {
        return Runnables.withUncaughtExceptionHandler(
                () -> {
                    archiveFetcher.fetchArchives(archiveLoadMode);
                    applicationArchiveFetcher.fetchArchives(archiveLoadMode);
                },
                FatalExitExceptionHandler.INSTANCE);
    }

    private Runnable getArchiveCleaningRunnable() {
        return Runnables.withUncaughtExceptionHandler(
                () -> {
                    archiveFetcher.cleanUpArchives(archiveLoadMode);
                    applicationArchiveFetcher.cleanUpArchives(archiveLoadMode);
                },
                FatalExitExceptionHandler.INSTANCE);
    }

    void stop() {
        if (shutdownRequested.compareAndSet(false, true)) {
            synchronized (startupShutdownLock) {
                LOG.info("Stopping history server.");

                try {
                    netty.shutdown();
                } catch (Throwable t) {
                    LOG.warn("Error while shutting down WebFrontendBootstrap.", t);
                }

                ExecutorUtils.gracefulShutdown(1, TimeUnit.SECONDS, executor);

                try {
                    archiveStorage.close();
                } catch (Throwable t) {
                    LOG.warn("Error while closing archive storage.", t);
                }

                try {
                    archiveFetcher.close();
                } catch (Throwable t) {
                    LOG.warn("Error while closing archive fetcher.", t);
                }

                try {
                    applicationArchiveFetcher.close();
                } catch (Throwable t) {
                    LOG.warn("Error while closing application archive fetcher.", t);
                }

                try {
                    LOG.info("Removing web dashboard root cache directory {}", webDir);
                    FileUtils.deleteDirectory(webDir);
                } catch (Throwable t) {
                    LOG.warn("Error while deleting web root directory {}", webDir, t);
                }

                LOG.info("Stopped history server.");

                // Remove shutdown hook to prevent resource leaks
                ShutdownHookUtil.removeShutdownHook(shutdownHook, getClass().getSimpleName(), LOG);
            }
        }
    }

    // ------------------------------------------------------------------------
    // File generation
    // ------------------------------------------------------------------------

    private void createDashboardConfigFile() throws IOException {
        String configJson =
                createConfigJson(
                        DashboardConfiguration.from(
                                webRefreshIntervalMillis,
                                ZonedDateTime.now(),
                                false,
                                false,
                                false,
                                true));
        archiveStorage.putArchiveContent("config.json", configJson);
    }

    private static String createConfigJson(DashboardConfiguration dashboardConfiguration)
            throws IOException {
        return OBJECT_MAPPER.writeValueAsString(dashboardConfiguration);
    }

    /** Container for the {@link Path} and {@link FileSystem} of a refresh directory. */
    static class RefreshLocation {
        private final Path path;
        private final FileSystem fs;

        RefreshLocation(Path path, FileSystem fs) {
            this.path = path;
            this.fs = fs;
        }

        public Path getPath() {
            return path;
        }

        public FileSystem getFs() {
            return fs;
        }
    }
}
