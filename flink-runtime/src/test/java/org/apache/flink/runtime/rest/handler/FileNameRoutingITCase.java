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

package org.apache.flink.runtime.rest.handler;

import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.runtime.blob.BlobServer;
import org.apache.flink.runtime.blob.TransientBlobKey;
import org.apache.flink.runtime.blob.VoidBlobStore;
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.resourcemanager.utils.TestingResourceManagerGateway;
import org.apache.flink.runtime.rest.handler.cluster.JobManagerCustomLogHandler;
import org.apache.flink.runtime.rest.handler.cluster.JobManagerProfilingFileHandler;
import org.apache.flink.runtime.rest.handler.taskmanager.TaskManagerCustomLogHandler;
import org.apache.flink.runtime.rest.handler.taskmanager.TaskManagerProfilingFileHandler;
import org.apache.flink.runtime.rest.messages.LogFileNamePathParameter;
import org.apache.flink.runtime.rest.messages.ProfilingFileNamePathParameter;
import org.apache.flink.runtime.rest.messages.cluster.JobManagerCustomLogHeaders;
import org.apache.flink.runtime.rest.messages.cluster.JobManagerProfilingFileHeaders;
import org.apache.flink.runtime.rest.messages.taskmanager.TaskManagerCustomLogHeaders;
import org.apache.flink.runtime.rest.messages.taskmanager.TaskManagerProfilingFileHeaders;
import org.apache.flink.runtime.rest.util.TestRestServerEndpoint;
import org.apache.flink.runtime.taskexecutor.FileType;
import org.apache.flink.runtime.webmonitor.RestfulGateway;
import org.apache.flink.runtime.webmonitor.TestingDispatcherGateway;
import org.apache.flink.runtime.webmonitor.retriever.GatewayRetriever;
import org.apache.flink.testutils.TestingUtils;
import org.apache.flink.util.FlinkException;
import org.apache.flink.util.concurrent.FutureUtils;

import org.apache.commons.io.IOUtils;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.InetAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Sends file names over HTTP so the names pass through the router (which should URL-decode path
 * segments) and through {@link LogFileNamePathParameter} / {@link ProfilingFileNamePathParameter}
 * (which should verify that the file name is a valid plain filename).
 */
class FileNameRoutingITCase {

    private static final String FILE_NAME = "test.log";

    private static final ResourceID TASK_MANAGER_ID = ResourceID.generate();

    /** Endpoints that take a file name, with the type of file they serve. */
    enum Endpoint {
        JOB_MANAGER_LOG("/jobmanager/logs/%s", FileType.LOG),
        JOB_MANAGER_PROFILER("/jobmanager/profiler/%s", FileType.PROFILER),
        TASK_MANAGER_LOG(
                "/taskmanagers/" + TASK_MANAGER_ID.getResourceIdString() + "/logs/%s",
                FileType.LOG),
        TASK_MANAGER_PROFILER(
                "/taskmanagers/" + TASK_MANAGER_ID.getResourceIdString() + "/profiler/%s",
                FileType.PROFILER);

        private final String pathTemplate;
        final FileType fileType;

        Endpoint(final String pathTemplate, final FileType fileType) {
            this.pathTemplate = pathTemplate;
            this.fileType = fileType;
        }

        String path(final String fileName) {
            return String.format(pathTemplate, fileName);
        }
    }

    /**
     * File names as sent in the request path. The router decodes the path twice, so double-encoded
     * names such as {@code %252E%252E} get to the path parameter as {@code ..}.
     */
    private static final List<String> INVALID_ENCODED_FILE_NAMES =
            List.of("..", ".", "%2E%2E", "%252E%252E", "%252F", "dir%252F..");

    /** File names that will end up as {@link #FILE_NAME} after the handler strips paths. */
    private static final List<String> VALID_ENCODED_FILE_NAMES =
            List.of(FILE_NAME, "dir%252F" + FILE_NAME, "..%252F" + FILE_NAME);

    private static final String INVALID_FILE_NAME_MESSAGE =
            "Cannot resolve path parameter (filename)";

    /** File names that TaskManagers were asked to upload. */
    private static final Queue<String> requestedTaskManagerFiles = new ConcurrentLinkedQueue<>();

    private static Path logDir;
    private static Path profilingDir;
    private static BlobServer blobServer;
    private static TestRestServerEndpoint serverEndpoint;
    private static String baseUrl;

    @BeforeAll
    static void startServer(@TempDir final Path tempDir) throws Exception {
        logDir = Files.createDirectories(tempDir.resolve("logs"));
        profilingDir = Files.createDirectories(tempDir.resolve("profiler"));
        Files.writeString(logDir.resolve(FILE_NAME), contentOf(FileType.LOG));
        Files.writeString(profilingDir.resolve(FILE_NAME), contentOf(FileType.PROFILER));

        blobServer =
                new BlobServer(
                        new Configuration(),
                        Files.createDirectories(tempDir.resolve("blobs")).toFile(),
                        new VoidBlobStore());

        final TestingResourceManagerGateway resourceManagerGateway =
                new TestingResourceManagerGateway();
        resourceManagerGateway.setRequestTaskManagerFileUploadByNameAndTypeFunction(
                FileNameRoutingITCase::uploadTaskManagerFile);
        final GatewayRetriever<RestfulGateway> leaderRetriever =
                () ->
                        CompletableFuture.completedFuture(
                                TestingDispatcherGateway.newBuilder().build());

        final String loopbackAddress = InetAddress.getLoopbackAddress().getHostAddress();
        final Configuration config = new Configuration();
        config.set(RestOptions.BIND_PORT, "0");
        config.set(RestOptions.BIND_ADDRESS, loopbackAddress);
        config.set(RestOptions.ADDRESS, loopbackAddress);
        config.set(RestOptions.PROFILING_RESULT_DIR, profilingDir.toString());

        final Duration timeout = TestingUtils.TIMEOUT;
        serverEndpoint =
                TestRestServerEndpoint.builder(config)
                        .withHandler(
                                JobManagerCustomLogHeaders.getInstance(),
                                new JobManagerCustomLogHandler(
                                        leaderRetriever,
                                        timeout,
                                        Collections.emptyMap(),
                                        JobManagerCustomLogHeaders.getInstance(),
                                        logDir.toFile()))
                        .withHandler(
                                JobManagerProfilingFileHeaders.getInstance(),
                                new JobManagerProfilingFileHandler(
                                        leaderRetriever,
                                        timeout,
                                        Collections.emptyMap(),
                                        JobManagerProfilingFileHeaders.getInstance(),
                                        config))
                        .withHandler(
                                TaskManagerCustomLogHeaders.getInstance(),
                                new TaskManagerCustomLogHandler(
                                        leaderRetriever,
                                        timeout,
                                        Collections.emptyMap(),
                                        TaskManagerCustomLogHeaders.getInstance(),
                                        () ->
                                                CompletableFuture.completedFuture(
                                                        resourceManagerGateway),
                                        blobServer.getTransientBlobService(),
                                        timeout))
                        .withHandler(
                                TaskManagerProfilingFileHeaders.getInstance(),
                                new TaskManagerProfilingFileHandler(
                                        leaderRetriever,
                                        timeout,
                                        Collections.emptyMap(),
                                        TaskManagerProfilingFileHeaders.getInstance(),
                                        () ->
                                                CompletableFuture.completedFuture(
                                                        resourceManagerGateway),
                                        blobServer.getTransientBlobService(),
                                        timeout))
                        .buildAndStart();
        baseUrl = serverEndpoint.getRestBaseUrl();
    }

    @AfterAll
    static void stopServer() throws Exception {
        if (serverEndpoint != null) {
            serverEndpoint.closeAsync().get();
        }
        if (blobServer != null) {
            blobServer.close();
        }
    }

    @BeforeEach
    void resetRequestedTaskManagerFiles() {
        requestedTaskManagerFiles.clear();
    }

    @ParameterizedTest(name = "{0} {1}")
    @MethodSource("invalidFileNameRequests")
    void testInvalidFileNameIsRejected(final Endpoint endpoint, final String path)
            throws Exception {
        final Tuple2<Integer, String> response = sendRequest(path);

        assertThat(response.f0).as("status of %s: %s", path, response.f1).isEqualTo(400);
        assertThat(response.f1).contains(INVALID_FILE_NAME_MESSAGE);
        assertThat(requestedTaskManagerFiles).isEmpty();
    }

    static Stream<Arguments> invalidFileNameRequests() {
        return requests(INVALID_ENCODED_FILE_NAMES);
    }

    @ParameterizedTest(name = "{0} {1}")
    @MethodSource("validFileNameRequests")
    void testValidFileNameIsServed(final Endpoint endpoint, final String path) throws Exception {
        final Tuple2<Integer, String> response = sendRequest(path);

        assertThat(response.f0).as("status of %s: %s", path, response.f1).isEqualTo(200);
        assertThat(response.f1).isEqualTo(contentOf(endpoint.fileType));
    }

    static Stream<Arguments> validFileNameRequests() {
        return requests(VALID_ENCODED_FILE_NAMES);
    }

    private static Stream<Arguments> requests(final List<String> encodedFileNames) {
        return Stream.of(Endpoint.values())
                .flatMap(
                        endpoint ->
                                encodedFileNames.stream()
                                        .map(
                                                fileName ->
                                                        Arguments.of(
                                                                endpoint,
                                                                endpoint.path(fileName))));
    }

    private static String contentOf(final FileType fileType) {
        return fileType + " content";
    }

    /** Serves a file the way it is by {@code TaskExecutor#requestFileUploadByNameAndType}. */
    private static CompletableFuture<TransientBlobKey> uploadTaskManagerFile(
            final Tuple3<ResourceID, String, FileType> request) {
        requestedTaskManagerFiles.add(request.f1);
        final Path dir = request.f2 == FileType.LOG ? logDir : profilingDir;
        final File file = new File(dir.toFile(), new File(request.f1).getName());
        if (!file.isFile()) {
            return FutureUtils.completedExceptionally(
                    new FlinkException("Not a file: " + request.f1));
        }
        try (InputStream content = Files.newInputStream(file.toPath())) {
            return CompletableFuture.completedFuture(
                    blobServer.getTransientBlobService().putTransient(content));
        } catch (IOException e) {
            return FutureUtils.completedExceptionally(e);
        }
    }

    private static Tuple2<Integer, String> sendRequest(final String path) throws IOException {
        // URI#toURL keeps ".." and "." segments, so the server sees the path as written
        final HttpURLConnection connection =
                (HttpURLConnection) URI.create(baseUrl + path).toURL().openConnection();
        try {
            final int status = connection.getResponseCode();
            try (InputStream body =
                    status >= 400 ? connection.getErrorStream() : connection.getInputStream()) {
                return Tuple2.of(
                        status, body == null ? "" : IOUtils.toString(body, StandardCharsets.UTF_8));
            }
        } finally {
            connection.disconnect();
        }
    }
}
