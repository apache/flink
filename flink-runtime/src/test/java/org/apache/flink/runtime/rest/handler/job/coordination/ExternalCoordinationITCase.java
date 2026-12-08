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

package org.apache.flink.runtime.rest.handler.job.coordination;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.configuration.RpcOptions;
import org.apache.flink.configuration.WebOptions;
import org.apache.flink.runtime.OperatorIDPair;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobGraphTestUtils;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.minicluster.MiniClusterConfiguration;
import org.apache.flink.runtime.minicluster.RpcServiceSharing;
import org.apache.flink.runtime.operators.coordination.CoordinationRequest;
import org.apache.flink.runtime.operators.coordination.CoordinationRequestHandler;
import org.apache.flink.runtime.operators.coordination.CoordinationResponse;
import org.apache.flink.runtime.operators.coordination.ExternalCoordinationRequest;
import org.apache.flink.runtime.operators.coordination.ExternalCoordinationResponse;
import org.apache.flink.runtime.operators.coordination.OperatorCoordinator;
import org.apache.flink.runtime.operators.coordination.TestingCoordinationRequestHandler;
import org.apache.flink.runtime.operators.coordination.TestingOperatorCoordinator;
import org.apache.flink.runtime.rest.handler.RestHandlerException;
import org.apache.flink.runtime.rest.messages.job.coordination.ClientCoordinationRequestBody;
import org.apache.flink.runtime.rest.messages.job.coordination.ClientCoordinationResponseBody;
import org.apache.flink.runtime.rest.util.RestMapperUtils;
import org.apache.flink.runtime.testtasks.BlockingNoOpInvokable;
import org.apache.flink.runtime.testutils.CommonTestUtils;
import org.apache.flink.streaming.api.graph.StreamingJobGraphGenerator;
import org.apache.flink.streaming.api.operators.collect.CollectCoordinationRequest;
import org.apache.flink.streaming.api.operators.collect.CollectCoordinationResponse;
import org.apache.flink.streaming.api.operators.collect.CollectSinkOperatorCoordinator;
import org.apache.flink.util.SerializedValue;

import org.apache.flink.shaded.netty4.io.netty.handler.codec.http.HttpResponseStatus;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;

/** Exercises the public coordinator route through the Dispatcher, JobMaster, and scheduler. */
class ExternalCoordinationITCase {
    private static final int MAX_CONTENT_LENGTH = 12 * 1024 * 1024;
    private static final String COLLECT_UID = "collect";
    private static final String DUPLICATE_KEY_JSON = "{\"payload-marker\":1,\"payload-marker\":2}";
    private static final CompletableFuture<Void> SLOW_REQUEST_RECEIVED = new CompletableFuture<>();

    @Test
    @Timeout(60)
    void testExternalCoordination() throws Exception {
        final Configuration configuration = new Configuration();
        configuration.set(RestOptions.SERVER_MAX_CONTENT_LENGTH, MAX_CONTENT_LENGTH);
        configuration.set(WebOptions.TIMEOUT, Duration.ofSeconds(5));
        final MiniClusterConfiguration miniClusterConfiguration =
                new MiniClusterConfiguration.Builder()
                        .setConfiguration(configuration)
                        .setNumSlotsPerTaskManager(4)
                        .withRandomPorts()
                        .build();

        try (MiniCluster cluster = new MiniCluster(miniClusterConfiguration)) {
            cluster.start();
            final JobVertex echo = echoVertex("echo/é+%2F?#");
            final JobVertex unassigned = echoVertex(null);
            final JobGraph job =
                    JobGraphTestUtils.streamingJobGraph(
                            echo,
                            vertex("unsupported", TestingOperatorCoordinator.Provider::new),
                            vertex(
                                    COLLECT_UID,
                                    id -> new CollectSinkOperatorCoordinator.Provider(id, 30_000)),
                            unassigned);
            cluster.submitJob(job).get();
            CommonTestUtils.waitUntilCondition(
                    () -> cluster.getJobStatus(job.getJobID()).get() == JobStatus.RUNNING);

            final URI address = cluster.getRestAddress().get();
            final String encodedUid = "echo%2F%C3%A9%2B%252F%3F%23";
            final URI endpoint = endpoint(address, job.getJobID(), encodedUid);
            final HttpClient client = HttpClient.newHttpClient();

            assertInternalCoordination(client, address, job.getJobID());
            assertOperatorId(
                    client,
                    URI.create(endpoint + "?ignored=1"),
                    echo.getOperatorIDs().get(0).getGeneratedOperatorID());

            for (String json :
                    List.of(
                            "{\"n\": 1234567890.1234567890123456789, \"s\": \"\\u0061\"}\n",
                            "[1, \"é\"]",
                            "\"text\"",
                            "true",
                            "null",
                            "-42.50e+7")) {
                final HttpResponse<String> response = post(client, endpoint, json);
                assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
                assertThat(response.headers().firstValue("Content-Type"))
                        .hasValueSatisfying(
                                type -> assertThat(type).startsWith("application/json"));
                assertThat(response.body()).isEqualTo(json);
            }
            assertThat(post(client, endpoint, "").body()).isEqualTo("{}");
            assertThat(post(client, endpoint, " \n\t\r").body()).isEqualTo("{}");
            assertThat(post(client, endpoint, "\"empty response\"").body()).isEqualTo("null");
            assertThat(post(client, endpoint, "\"blank response\"").body()).isEqualTo("null");

            final HttpResponse<String> duplicateRequest =
                    post(client, endpoint, DUPLICATE_KEY_JSON);
            assertThat(duplicateRequest.statusCode()).isEqualTo(400);
            assertThat(duplicateRequest.body()).doesNotContain("payload-marker");
            assertThat(post(client, endpoint, "[] {}").statusCode()).isEqualTo(400);
            assertThat(post(client, endpoint, "[").statusCode()).isEqualTo(400);
            final HttpRequest invalidUtf8 =
                    HttpRequest.newBuilder(endpoint)
                            .timeout(Duration.ofSeconds(15))
                            .POST(
                                    HttpRequest.BodyPublishers.ofByteArray(
                                            new byte[] {'"', (byte) 0xc3, '"'}))
                            .build();
            assertThat(
                            client.send(invalidUtf8, HttpResponse.BodyHandlers.discarding())
                                    .statusCode())
                    .isEqualTo(400);
            final HttpRequest multipart =
                    HttpRequest.newBuilder(endpoint)
                            .timeout(Duration.ofSeconds(15))
                            .header("Content-Type", "multipart/form-data; boundary=test")
                            .POST(
                                    HttpRequest.BodyPublishers.ofString(
                                            "--test\r\nContent-Disposition: form-data; name=\"request\"\r\n"
                                                    + "\r\n{}\r\n--test--\r\n"))
                            .build();
            assertThat(client.send(multipart, HttpResponse.BodyHandlers.discarding()).statusCode())
                    .isEqualTo(400);
            assertThat(post(client, endpoint, "\"invalid argument\"").statusCode()).isEqualTo(400);
            assertThat(post(client, endpoint(address, job.getJobID(), "%20"), "{}").statusCode())
                    .isEqualTo(400);
            assertThat(post(client, endpoint(address, new JobID(), encodedUid), "{}").statusCode())
                    .isEqualTo(404);
            final String generatedId =
                    unassigned.getOperatorIDs().get(0).getGeneratedOperatorID().toHexString();
            for (String uid : List.of("unsupported", generatedId)) {
                assertThat(post(client, endpoint(address, job.getJobID(), uid), "{}").statusCode())
                        .isEqualTo(404);
            }

            final HttpResponse<String> declined = post(client, endpoint, "\"declined\"");
            assertThat(declined.statusCode()).isEqualTo(404);
            assertThat(declined.body()).contains("External requests are disabled.");
            assertThat(
                            post(client, endpoint(address, job.getJobID(), COLLECT_UID), "{}")
                                    .statusCode())
                    .isEqualTo(404);
            final HttpResponse<String> conflict = post(client, endpoint, "\"conflict\"");
            assertThat(conflict.statusCode()).isEqualTo(409);
            assertThat(conflict.body()).contains("A coordination operation is already running.");
            assertThat(post(client, endpoint, "\"wrong response type\"").statusCode())
                    .isEqualTo(500);
            assertThat(post(client, endpoint, "\"invalid JSON response\"").statusCode())
                    .isEqualTo(500);
            final HttpResponse<String> duplicateResponse =
                    post(client, endpoint, "\"duplicate response key\"");
            assertThat(duplicateResponse.statusCode()).isEqualTo(500);
            assertThat(duplicateResponse.body()).doesNotContain("payload-marker");
            assertThat(post(client, endpoint, "\"failed future\"").statusCode()).isEqualTo(500);

            final HttpRequest oversized =
                    HttpRequest.newBuilder(endpoint)
                            .expectContinue(true)
                            .timeout(Duration.ofSeconds(15))
                            .POST(
                                    HttpRequest.BodyPublishers.ofString(
                                            " ".repeat(MAX_CONTENT_LENGTH + 1)))
                            .build();
            assertThat(client.send(oversized, HttpResponse.BodyHandlers.discarding()).statusCode())
                    .isEqualTo(413);

            final CompletableFuture<HttpResponse<String>> slow =
                    client.sendAsync(
                            request(endpoint, "\"slow\""), HttpResponse.BodyHandlers.ofString());
            SLOW_REQUEST_RECEIVED.get(5, TimeUnit.SECONDS);
            assertThat(post(client, endpoint, "true").body()).isEqualTo("true");
            final HttpResponse<String> timedOut = slow.get(10, TimeUnit.SECONDS);
            assertThat(timedOut.statusCode()).isEqualTo(500);
            assertThat(timedOut.body()).contains(TimeoutException.class.getName());
        }
    }

    @Test
    @Timeout(60)
    void testPreservesLiteralPlusInOperatorUid() throws Exception {
        final MiniClusterConfiguration configuration =
                new MiniClusterConfiguration.Builder()
                        .setNumSlotsPerTaskManager(2)
                        .withRandomPorts()
                        .build();

        try (MiniCluster cluster = new MiniCluster(configuration)) {
            cluster.start();
            final JobVertex plus = echoVertex("a+b");
            final JobVertex space = echoVertex("a b");
            final JobGraph job = JobGraphTestUtils.streamingJobGraph(plus, space);
            cluster.submitJob(job).get();
            CommonTestUtils.waitUntilCondition(
                    () -> cluster.getJobStatus(job.getJobID()).get() == JobStatus.RUNNING);

            final URI address = cluster.getRestAddress().get();
            final HttpClient client = HttpClient.newHttpClient();
            final OperatorID plusId = plus.getOperatorIDs().get(0).getGeneratedOperatorID();
            final OperatorID spaceId = space.getOperatorIDs().get(0).getGeneratedOperatorID();
            assertOperatorId(client, endpoint(address, job.getJobID(), "a%2Bb"), plusId);
            assertOperatorId(client, endpoint(address, job.getJobID(), "a%20b"), spaceId);
            assertOperatorId(client, endpoint(address, job.getJobID(), "a+b"), plusId);
        }
    }

    @Test
    @Timeout(60)
    void testLargePayloadWithLocalRpc() throws Exception {
        final Configuration configuration = new Configuration();
        configuration.set(RestOptions.SERVER_MAX_CONTENT_LENGTH, MAX_CONTENT_LENGTH);
        // The local RPC path passes responses by reference, including those above the frame limit.
        configuration.set(RpcOptions.FORCE_RPC_INVOCATION_SERIALIZATION, false);
        final MiniClusterConfiguration miniClusterConfiguration =
                new MiniClusterConfiguration.Builder()
                        .setConfiguration(configuration)
                        .setRpcServiceSharing(RpcServiceSharing.SHARED)
                        .withRandomPorts()
                        .build();

        try (MiniCluster cluster = new MiniCluster(miniClusterConfiguration)) {
            cluster.start();
            final String uid = "echo";
            final JobGraph job = JobGraphTestUtils.streamingJobGraph(echoVertex(uid));
            cluster.submitJob(job).get();
            CommonTestUtils.waitUntilCondition(
                    () -> cluster.getJobStatus(job.getJobID()).get() == JobStatus.RUNNING);

            final URI endpoint = endpoint(cluster.getRestAddress().get(), job.getJobID(), uid);
            final String largeJson = "\"" + "x".repeat(11 * 1024 * 1024) + "\"";

            final HttpResponse<String> response =
                    post(HttpClient.newHttpClient(), endpoint, largeJson);
            assertThat(response.statusCode()).isEqualTo(200);
            assertThat(response.body().equals(largeJson))
                    .as("the response preserves the original JSON text")
                    .isTrue();
        }
    }

    private static void assertInternalCoordination(HttpClient client, URI address, JobID jobId)
            throws Exception {
        final String payload =
                RestMapperUtils.getStrictObjectMapper()
                        .writeValueAsString(
                                new ClientCoordinationRequestBody(
                                        new SerializedValue<>(
                                                new CollectCoordinationRequest("version", 0))));
        final String path = "/jobs/" + jobId + "/coordinators/";
        final HttpResponse<String> response =
                post(client, address.resolve(path + COLLECT_UID), payload);
        assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
        final CoordinationResponse collectResponse =
                RestMapperUtils.getStrictObjectMapper()
                        .readValue(response.body(), ClientCoordinationResponseBody.class)
                        .getSerializedCoordinationResponse()
                        .deserializeValue(ExternalCoordinationITCase.class.getClassLoader());
        assertThat(collectResponse)
                .isInstanceOfSatisfying(
                        CollectCoordinationResponse.class,
                        collect -> assertThat(collect.getVersion()).isEqualTo("version"));
        final HttpResponse<String> unsupportedCoordinator =
                post(client, address.resolve(path + "unsupported"), payload);
        assertThat(unsupportedCoordinator.statusCode()).isEqualTo(404);
        assertThat(unsupportedCoordinator.body()).contains("cannot handle client event");
        final String unsupportedPayload =
                RestMapperUtils.getStrictObjectMapper()
                        .writeValueAsString(
                                new ClientCoordinationRequestBody(
                                        new SerializedValue<>(
                                                new TestingCoordinationRequestHandler.Request<>(
                                                        "{}"))));
        final HttpResponse<String> unsupportedRequest =
                post(client, address.resolve(path + COLLECT_UID), unsupportedPayload);
        assertThat(unsupportedRequest.statusCode()).isEqualTo(404);
        assertThat(unsupportedRequest.body())
                .contains("Coordination request must be a CollectCoordinationRequest");
        final URI encodedSeparator = address.resolve(path + "collect%2Fresults");
        final HttpResponse<String> unmatched = post(client, encodedSeparator, payload);
        assertThat(unmatched.statusCode()).isEqualTo(404);
        assertThat(unmatched.body()).contains("Not found: " + encodedSeparator.getRawPath());
    }

    private static void assertOperatorId(HttpClient client, URI endpoint, OperatorID expected)
            throws Exception {
        final HttpResponse<String> response = post(client, endpoint, "\"operator id\"");
        assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
        assertThat(response.body())
                .as("coordinator addressed by %s", endpoint)
                .isEqualTo("\"" + expected.toHexString() + "\"");
    }

    private static JobVertex echoVertex(String uid) throws Exception {
        return vertex(uid, id -> new TestingOperatorCoordinator.Provider(id, EchoCoordinator::new));
    }

    private static JobVertex vertex(
            String uid, Function<OperatorID, OperatorCoordinator.Provider> factory)
            throws Exception {
        final OperatorID id =
                uid == null ? new OperatorID() : StreamingJobGraphGenerator.generateOperatorID(uid);
        final JobVertex vertex =
                new JobVertex(uid, null, List.of(OperatorIDPair.generatedIDOnly(id)));
        vertex.setInvokableClass(BlockingNoOpInvokable.class);
        vertex.setParallelism(1);
        vertex.addOperatorCoordinator(new SerializedValue<>(factory.apply(id)));
        return vertex;
    }

    private static URI endpoint(URI address, JobID jobId, String uid) {
        return address.resolve("/jobs/" + jobId + "/coordinators/" + uid + "/external");
    }

    private static HttpRequest request(URI endpoint, String payload) {
        return HttpRequest.newBuilder(endpoint)
                .timeout(Duration.ofSeconds(15))
                .POST(HttpRequest.BodyPublishers.ofString(payload))
                .build();
    }

    private static HttpResponse<String> post(HttpClient client, URI endpoint, String payload)
            throws Exception {
        return client.send(request(endpoint, payload), HttpResponse.BodyHandlers.ofString());
    }

    private static final class EchoCoordinator extends TestingOperatorCoordinator
            implements CoordinationRequestHandler {

        private EchoCoordinator(Context context) {
            super(context);
        }

        @Override
        public CompletableFuture<CoordinationResponse> handleCoordinationRequest(
                CoordinationRequest request) {
            final String payload = ((ExternalCoordinationRequest) request).getPayload();
            switch (payload) {
                case "\"operator id\"":
                    return CompletableFuture.completedFuture(
                            new ExternalCoordinationResponse(
                                    "\"" + getContext().getOperatorId().toHexString() + "\""));
                case "\"invalid argument\"":
                    throw new IllegalArgumentException("Invalid coordinator argument.");
                case "\"declined\"":
                    return CompletableFuture.failedFuture(
                            new RestHandlerException(
                                    "External requests are disabled.",
                                    HttpResponseStatus.NOT_FOUND));
                case "\"conflict\"":
                    return CompletableFuture.failedFuture(
                            new RestHandlerException(
                                    "A coordination operation is already running.",
                                    HttpResponseStatus.CONFLICT));
                case "\"wrong response type\"":
                    return CompletableFuture.completedFuture(
                            new CoordinationResponse() {
                                private static final long serialVersionUID = 1L;
                            });
                case "\"invalid JSON response\"":
                    return CompletableFuture.completedFuture(new ExternalCoordinationResponse("["));
                case "\"duplicate response key\"":
                    return CompletableFuture.completedFuture(
                            new ExternalCoordinationResponse(DUPLICATE_KEY_JSON));
                case "\"failed future\"":
                    return CompletableFuture.failedFuture(new IllegalStateException("Failed."));
                case "\"empty response\"":
                    return CompletableFuture.completedFuture(new ExternalCoordinationResponse(""));
                case "\"blank response\"":
                    return CompletableFuture.completedFuture(new ExternalCoordinationResponse(" "));
                case "\"slow\"":
                    SLOW_REQUEST_RECEIVED.complete(null);
                    return new CompletableFuture<>();
                default:
                    return CompletableFuture.completedFuture(
                            new ExternalCoordinationResponse(payload));
            }
        }
    }
}
