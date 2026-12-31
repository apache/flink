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

package org.apache.flink.runtime.rest.handler.job.metrics;

import org.apache.flink.api.common.JobID;
import org.apache.flink.configuration.MetricOptions;
import org.apache.flink.runtime.dispatcher.DispatcherGateway;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.metrics.dump.MetricDump;
import org.apache.flink.runtime.metrics.dump.QueryScopeInfo;
import org.apache.flink.runtime.rest.handler.HandlerRequest;
import org.apache.flink.runtime.rest.handler.HandlerRequestException;
import org.apache.flink.runtime.rest.handler.RestHandlerException;
import org.apache.flink.runtime.rest.handler.legacy.metrics.MetricFetcher;
import org.apache.flink.runtime.rest.handler.legacy.metrics.MetricFetcherImpl;
import org.apache.flink.runtime.rest.messages.EmptyRequestBody;
import org.apache.flink.runtime.rest.messages.JobIDPathParameter;
import org.apache.flink.runtime.rest.messages.JobVertexIdPathParameter;
import org.apache.flink.runtime.rest.messages.job.metrics.AggregatedMetric;
import org.apache.flink.runtime.rest.messages.job.metrics.AggregatedSubtaskMetricsBatchResponseBody;
import org.apache.flink.runtime.rest.messages.job.metrics.AggregatedSubtaskMetricsBatchResponseBody.MetricStatus;
import org.apache.flink.runtime.rest.messages.job.metrics.AggregatedSubtaskMetricsBatchResponseBody.VertexStatus;
import org.apache.flink.runtime.rest.messages.job.metrics.AggregatedSubtaskMetricsHeaders;
import org.apache.flink.runtime.rest.messages.job.metrics.AggregatedSubtaskMetricsNamesHeaders;
import org.apache.flink.runtime.rest.messages.job.metrics.AggregatedSubtaskMetricsNamesResponseBody;
import org.apache.flink.runtime.rest.messages.job.metrics.AggregatedSubtaskMetricsValuesHeaders;
import org.apache.flink.runtime.webmonitor.TestingDispatcherGateway;
import org.apache.flink.runtime.webmonitor.retriever.GatewayRetriever;
import org.apache.flink.testutils.TestingUtils;
import org.apache.flink.util.concurrent.Executors;

import org.apache.flink.shaded.netty4.io.netty.handler.codec.http.HttpResponseStatus;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.AssertionsForClassTypes.catchThrowableOfType;
import static org.assertj.core.api.AssertionsForClassTypes.within;

/** Tests for {@link AggregatingSubtasksMetricsBatchHandler}. */
class AggregatingSubtasksMetricsBatchHandlerTest {

    private static final JobID JOB_ID = JobID.generate();
    private static final JobVertexID VERTEX_ID_1 = new JobVertexID();
    private static final JobVertexID VERTEX_ID_2 = new JobVertexID();
    private static final Duration TIMEOUT = Duration.ofMillis(50);
    private static final Map<String, String> TEST_HEADERS = Collections.emptyMap();

    private static final DispatcherGateway MOCK_DISPATCHER_GATEWAY = new TestingDispatcherGateway();

    private static final GatewayRetriever<DispatcherGateway> LEADER_RETRIEVER =
            new GatewayRetriever<DispatcherGateway>() {
                @Override
                public CompletableFuture<DispatcherGateway> getFuture() {
                    return CompletableFuture.completedFuture(MOCK_DISPATCHER_GATEWAY);
                }
            };

    private MetricFetcher fetcher;
    private Map<String, String> pathParameters;
    private Map<String, List<String>> queryParameters;

    @BeforeEach
    void setUp() {
        fetcher =
                new MetricFetcherImpl<>(
                        () -> null,
                        rpcServiceAddress -> null,
                        Executors.directExecutor(),
                        TestingUtils.TIMEOUT,
                        MetricOptions.METRIC_FETCHER_UPDATE_INTERVAL.defaultValue().toMillis());

        fetcher.getMetricStore().add(counter(VERTEX_ID_1, 0, "busyTimeMsPerSecond", 1));
        fetcher.getMetricStore().add(counter(VERTEX_ID_1, 1, "busyTimeMsPerSecond", 3));
        fetcher.getMetricStore().add(counter(VERTEX_ID_1, 0, "numRecordsInPerSecond", 5));
        fetcher.getMetricStore().add(counter(VERTEX_ID_2, 0, "busyTimeMsPerSecond", 2));
        fetcher.getMetricStore().add(counter(VERTEX_ID_2, 1, "numRecordsInPerSecond", 6));

        pathParameters = new HashMap<>();
        pathParameters.put(JobIDPathParameter.KEY, JOB_ID.toString());
        queryParameters = new HashMap<>();
    }

    @Test
    void testListMetricNamesForMultipleVertices() throws Exception {
        final AggregatingSubtasksMetricsBatchHandler.NamesHandler handler =
                new AggregatingSubtasksMetricsBatchHandler.NamesHandler(
                        LEADER_RETRIEVER,
                        TIMEOUT,
                        TEST_HEADERS,
                        Executors.directExecutor(),
                        fetcher);

        queryParameters.put("vertices", Collections.singletonList(VERTEX_ID_1 + "," + VERTEX_ID_2));
        queryParameters.put("regex", Collections.singletonList(".*busyTime.*"));

        final HandlerRequest<EmptyRequestBody> request =
                HandlerRequest.resolveParametersAndCreate(
                        EmptyRequestBody.getInstance(),
                        AggregatedSubtaskMetricsNamesHeaders.getInstance()
                                .getUnresolvedMessageParameters(),
                        pathParameters,
                        queryParameters,
                        Collections.emptyList());

        final AggregatedSubtaskMetricsNamesResponseBody response =
                handler.handleRequest(request, MOCK_DISPATCHER_GATEWAY).get();

        assertThat(response)
                .extracting(vertex -> vertex.getVertexId())
                .containsExactly(VERTEX_ID_1, VERTEX_ID_2);
        assertThat(response)
                .allSatisfy(
                        vertex -> {
                            assertThat(vertex.getStatus()).isEqualTo(VertexStatus.OK);
                            assertThat(vertex.getMetrics())
                                    .extracting(metric -> metric.getId())
                                    .containsExactly("abc.busyTimeMsPerSecond");
                        });
    }

    @Test
    void testInvalidMetricNameRegexFailsWithBadRequest() throws Exception {
        final AggregatingSubtasksMetricsBatchHandler.NamesHandler handler =
                new AggregatingSubtasksMetricsBatchHandler.NamesHandler(
                        LEADER_RETRIEVER,
                        TIMEOUT,
                        TEST_HEADERS,
                        Executors.directExecutor(),
                        fetcher);

        queryParameters.put("vertices", Collections.singletonList(VERTEX_ID_1.toString()));
        queryParameters.put("regex", Collections.singletonList("["));

        final HandlerRequest<EmptyRequestBody> request =
                HandlerRequest.resolveParametersAndCreate(
                        EmptyRequestBody.getInstance(),
                        AggregatedSubtaskMetricsNamesHeaders.getInstance()
                                .getUnresolvedMessageParameters(),
                        pathParameters,
                        queryParameters,
                        Collections.emptyList());

        final ExecutionException exception =
                catchThrowableOfType(
                        () -> handler.handleRequest(request, MOCK_DISPATCHER_GATEWAY).get(),
                        ExecutionException.class);

        assertBadRequest(exception);
        assertThat(fetcher.getLastUpdateTime()).isZero();
    }

    @Test
    void testAggregateMetricValuesForMultipleVertices() throws Exception {
        final AggregatingSubtasksMetricsBatchHandler.ValuesHandler handler =
                new AggregatingSubtasksMetricsBatchHandler.ValuesHandler(
                        LEADER_RETRIEVER,
                        TIMEOUT,
                        TEST_HEADERS,
                        Executors.directExecutor(),
                        fetcher);

        queryParameters.put("vertices", Collections.singletonList(VERTEX_ID_1 + "," + VERTEX_ID_2));
        queryParameters.put("get", Collections.singletonList("abc.busyTimeMsPerSecond"));
        queryParameters.put("agg", Collections.singletonList("min,max,avg"));

        final HandlerRequest<EmptyRequestBody> request =
                HandlerRequest.resolveParametersAndCreate(
                        EmptyRequestBody.getInstance(),
                        AggregatedSubtaskMetricsValuesHeaders.getInstance()
                                .getUnresolvedMessageParameters(),
                        pathParameters,
                        queryParameters,
                        Collections.emptyList());

        final AggregatedSubtaskMetricsBatchResponseBody response =
                handler.handleRequest(request, MOCK_DISPATCHER_GATEWAY).get();

        final AggregatedMetric vertex1Metric = getOnlyMetric(response, VERTEX_ID_1);
        assertThat(vertex1Metric.getId()).isEqualTo("abc.busyTimeMsPerSecond");
        assertThat(vertex1Metric.getMin()).isCloseTo(1.0, within(0.1));
        assertThat(vertex1Metric.getMax()).isCloseTo(3.0, within(0.1));
        assertThat(vertex1Metric.getAvg()).isCloseTo(2.0, within(0.1));
        assertThat(vertex1Metric.getSum()).isNull();

        final AggregatedMetric vertex2Metric = getOnlyMetric(response, VERTEX_ID_2);
        assertThat(vertex2Metric.getId()).isEqualTo("abc.busyTimeMsPerSecond");
        assertThat(vertex2Metric.getMin()).isCloseTo(2.0, within(0.1));
        assertThat(vertex2Metric.getMax()).isCloseTo(2.0, within(0.1));
        assertThat(vertex2Metric.getAvg()).isCloseTo(2.0, within(0.1));
        assertThat(vertex2Metric.getSum()).isNull();
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "numRecordsOutPerSecond,Source.pendingRecords",
                "Source.pendingRecords,numRecordsOutPerSecond"
            })
    void testMixedMetricsPreserveAvailableValues(String get) throws Exception {
        final JobVertexID vertexWithoutData = new JobVertexID();
        fetcher.getMetricStore().add(gauge(VERTEX_ID_1, 0, "numRecordsOutPerSecond", "120"));
        fetcher.getMetricStore().add(gauge(VERTEX_ID_2, 0, "numRecordsOutPerSecond", "110"));
        fetcher.getMetricStore()
                .add(
                        new MetricDump.GaugeDump(
                                new QueryScopeInfo.OperatorQueryScopeInfo(
                                        JOB_ID.toString(), VERTEX_ID_1.toString(), 0, 0, "Source"),
                                "pendingRecords",
                                "0"));
        queryParameters.put(
                "vertices", List.of(VERTEX_ID_1 + "," + VERTEX_ID_2 + "," + vertexWithoutData));
        queryParameters.put("get", List.of(get));
        queryParameters.put("agg", List.of("sum"));

        final AggregatingSubtasksMetricsBatchHandler.ValuesHandler handler =
                new AggregatingSubtasksMetricsBatchHandler.ValuesHandler(
                        LEADER_RETRIEVER,
                        TIMEOUT,
                        TEST_HEADERS,
                        Executors.directExecutor(),
                        fetcher);
        final HandlerRequest<EmptyRequestBody> request =
                HandlerRequest.resolveParametersAndCreate(
                        EmptyRequestBody.getInstance(),
                        AggregatedSubtaskMetricsValuesHeaders.getInstance()
                                .getUnresolvedMessageParameters(),
                        pathParameters,
                        queryParameters,
                        Collections.emptyList());
        final AggregatedSubtaskMetricsBatchResponseBody response =
                handler.handleRequest(request, MOCK_DISPATCHER_GATEWAY).get();

        assertThat(response)
                .extracting(vertex -> vertex.getVertexId())
                .containsExactly(VERTEX_ID_1, VERTEX_ID_2, vertexWithoutData);
        assertThat(response)
                .extracting(vertex -> vertex.getStatus())
                .containsExactly(VertexStatus.OK, VertexStatus.OK, VertexStatus.NO_DATA);
        assertThat(response.get(0).getMetrics())
                .extracting(AggregatedMetric::getId)
                .containsExactly(get.split(","));
        assertThat(response.get(0).getMetrics())
                .extracting(AggregatedMetric::getSum)
                .containsExactlyInAnyOrder(120.0, 0.0);
        assertThat(response.get(1).getMetrics())
                .extracting(AggregatedMetric::getId)
                .containsExactly(get.split(","));
        assertThat(response.get(1).getMetrics())
                .filteredOn(metric -> metric.getId().equals("numRecordsOutPerSecond"))
                .singleElement()
                .satisfies(
                        metric -> {
                            assertThat(metric.getStatus()).isEqualTo(MetricStatus.OK);
                            assertThat(metric.getSum()).isEqualTo(110.0);
                        });
        assertThat(response.get(1).getMetrics())
                .filteredOn(metric -> metric.getId().equals("Source.pendingRecords"))
                .singleElement()
                .satisfies(
                        metric -> {
                            assertThat(metric.getStatus()).isEqualTo(MetricStatus.MISSING);
                            assertThat(metric.getSum()).isNull();
                        });
        assertThat(response.get(2).getMetrics()).isEmpty();

        final AggregatingSubtasksMetricsHandler singleVertexHandler =
                new AggregatingSubtasksMetricsHandler(
                        LEADER_RETRIEVER,
                        TIMEOUT,
                        TEST_HEADERS,
                        Executors.directExecutor(),
                        fetcher);
        pathParameters.put(JobVertexIdPathParameter.KEY, VERTEX_ID_2.toString());
        queryParameters.remove("vertices");
        final HandlerRequest<EmptyRequestBody> singleVertexRequest =
                HandlerRequest.resolveParametersAndCreate(
                        EmptyRequestBody.getInstance(),
                        AggregatedSubtaskMetricsHeaders.getInstance()
                                .getUnresolvedMessageParameters(),
                        pathParameters,
                        queryParameters,
                        Collections.emptyList());
        assertThat(
                        singleVertexHandler
                                .handleRequest(singleVertexRequest, MOCK_DISPATCHER_GATEWAY)
                                .get()
                                .getMetrics())
                .isEmpty();
    }

    @Test
    void testNonFiniteValuesAndOverflowAreIsolated() throws Exception {
        for (int subtask = 2; subtask < 8; subtask++) {
            fetcher.getMetricStore().add(counter(VERTEX_ID_1, subtask, "other", 1));
        }
        fetcher.getMetricStore().add(gauge(VERTEX_ID_1, 0, "nan", "NaN"));
        fetcher.getMetricStore().add(gauge(VERTEX_ID_1, 0, "positive", "Infinity"));
        fetcher.getMetricStore().add(gauge(VERTEX_ID_1, 0, "negative", "-Infinity"));
        fetcher.getMetricStore().add(gauge(VERTEX_ID_1, 0, "text", "invalid"));
        fetcher.getMetricStore().add(gauge(VERTEX_ID_1, 0, "large", "1.7e308"));
        fetcher.getMetricStore().add(gauge(VERTEX_ID_1, 1, "large", "1.7e308"));
        queryParameters.put("vertices", List.of(VERTEX_ID_1.toString(), VERTEX_ID_1.toString()));
        queryParameters.put(
                "get",
                List.of("nan,positive,negative,text,large", "abc.numRecordsInPerSecond,large"));
        queryParameters.put("agg", List.of("min,sum,skew"));
        final AggregatingSubtasksMetricsBatchHandler.ValuesHandler handler =
                new AggregatingSubtasksMetricsBatchHandler.ValuesHandler(
                        LEADER_RETRIEVER,
                        TIMEOUT,
                        TEST_HEADERS,
                        Executors.directExecutor(),
                        fetcher);
        final HandlerRequest<EmptyRequestBody> request =
                HandlerRequest.resolveParametersAndCreate(
                        EmptyRequestBody.getInstance(),
                        AggregatedSubtaskMetricsValuesHeaders.getInstance()
                                .getUnresolvedMessageParameters(),
                        pathParameters,
                        queryParameters,
                        Collections.emptyList());
        final AggregatedSubtaskMetricsBatchResponseBody response =
                handler.handleRequest(request, MOCK_DISPATCHER_GATEWAY).get();
        assertThat(response).hasSize(1);
        assertThat(response.get(0).getMetrics())
                .extracting(AggregatedMetric::getId)
                .containsExactly(
                        "nan",
                        "positive",
                        "negative",
                        "text",
                        "large",
                        "abc.numRecordsInPerSecond");
        assertThat(response.get(0).getMetrics().subList(0, 5))
                .allSatisfy(
                        metric -> {
                            assertThat(metric.getStatus()).isEqualTo(MetricStatus.NON_NUMERIC);
                            assertThat(metric.getMin()).isNull();
                            assertThat(metric.getSum()).isNull();
                            assertThat(metric.getSkew()).isNull();
                        });
        // Only one of eight subtasks reported this metric.
        assertThat(response.get(0).getMetrics().get(5).getStatus()).isEqualTo(MetricStatus.OK);
        assertThat(response.get(0).getMetrics().get(5).getSum()).isEqualTo(5.0);
        assertThat(response.get(0).getMetrics().get(5).getSkew()).isZero();
    }

    @Test
    void testInvalidAggregationFailsDuringRequestParameterResolution() {
        queryParameters.put("vertices", Collections.singletonList(VERTEX_ID_1.toString()));
        queryParameters.put("get", Collections.singletonList("abc.busyTimeMsPerSecond"));
        queryParameters.put("agg", Collections.singletonList("median"));

        assertThatThrownBy(
                        () ->
                                HandlerRequest.resolveParametersAndCreate(
                                        EmptyRequestBody.getInstance(),
                                        AggregatedSubtaskMetricsValuesHeaders.getInstance()
                                                .getUnresolvedMessageParameters(),
                                        pathParameters,
                                        queryParameters,
                                        Collections.emptyList()))
                .isInstanceOf(HandlerRequestException.class);
    }

    private static MetricDump.GaugeDump gauge(
            JobVertexID vertexId, int subtaskIndex, String name, String value) {
        return new MetricDump.GaugeDump(
                new QueryScopeInfo.TaskQueryScopeInfo(
                        JOB_ID.toString(), vertexId.toString(), subtaskIndex, 0, ""),
                name,
                value);
    }

    private static MetricDump.CounterDump counter(
            JobVertexID vertexId, int subtaskIndex, String name, long value) {
        return new MetricDump.CounterDump(
                new QueryScopeInfo.TaskQueryScopeInfo(
                        JOB_ID.toString(), vertexId.toString(), subtaskIndex, 0, "abc"),
                name,
                value);
    }

    private static AggregatedMetric getOnlyMetric(
            AggregatedSubtaskMetricsBatchResponseBody response, JobVertexID vertexId) {
        return response.stream()
                .filter(vertex -> vertex.getVertexId().equals(vertexId))
                .findFirst()
                .orElseThrow(AssertionError::new)
                .getMetrics()
                .get(0);
    }

    private static void assertBadRequest(ExecutionException exception) {
        assertThat(exception).isNotNull();
        assertThat(exception.getCause()).isInstanceOf(RestHandlerException.class);
        assertThat(((RestHandlerException) exception.getCause()).getHttpResponseStatus())
                .isEqualTo(HttpResponseStatus.BAD_REQUEST);
    }
}
