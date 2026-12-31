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
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.metrics.dump.MetricDump;
import org.apache.flink.runtime.metrics.dump.QueryScopeInfo;
import org.apache.flink.runtime.rest.handler.legacy.metrics.MetricFetcher;
import org.apache.flink.runtime.rest.handler.legacy.metrics.MetricFetcherImpl;
import org.apache.flink.runtime.rest.handler.legacy.metrics.MetricStore;
import org.apache.flink.runtime.rest.util.RestMapperUtils;
import org.apache.flink.runtime.rest.util.TestRestServerEndpoint;
import org.apache.flink.runtime.webmonitor.TestingDispatcherGateway;
import org.apache.flink.runtime.webmonitor.retriever.GatewayRetriever;
import org.apache.flink.util.concurrent.Executors;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;

import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/** HTTP tests for batch metric validation and the JSON response contract. */
class AggregatingSubtasksMetricsBatchITCase {

    @Test
    void testBatchRequests() throws Exception {
        final JobID jobId = new JobID();
        final JobVertexID vertex = new JobVertexID();
        final Duration timeout = Duration.ofSeconds(10);
        final AtomicInteger updateCalls = new AtomicInteger();
        final MetricFetcher fetcher =
                new MetricFetcherImpl<TestingDispatcherGateway>(
                        () -> null, address -> null, Executors.directExecutor(), timeout, 1000) {
                    @Override
                    public void update() {
                        updateCalls.incrementAndGet();
                        super.update();
                    }
                };
        final MetricStore store = fetcher.getMetricStore();
        store.add(
                new MetricDump.CounterDump(
                        new QueryScopeInfo.TaskQueryScopeInfo(
                                jobId.toString(), vertex.toString(), 0, 0, ""),
                        "count",
                        0));
        for (int index = 0; index < 6; index++) {
            store.add(
                    new MetricDump.CounterDump(
                            new QueryScopeInfo.TaskQueryScopeInfo(
                                    jobId.toString(), vertex.toString(), index, 0, ""),
                            "records",
                            index + 1));
        }
        final GatewayRetriever<TestingDispatcherGateway> leader =
                () -> CompletableFuture.completedFuture(new TestingDispatcherGateway());
        final Configuration configuration = new Configuration();
        configuration.set(RestOptions.BIND_PORT, "0");
        configuration.set(RestOptions.BIND_ADDRESS, "127.0.0.1");
        configuration.set(RestOptions.ADDRESS, "127.0.0.1");
        final HttpClient client = HttpClient.newHttpClient();
        try (TestRestServerEndpoint server =
                TestRestServerEndpoint.builder(configuration)
                        .withHandler(
                                new AggregatingSubtasksMetricsBatchHandler.NamesHandler(
                                        leader,
                                        timeout,
                                        Map.of(),
                                        Executors.directExecutor(),
                                        fetcher))
                        .withHandler(
                                new AggregatingSubtasksMetricsBatchHandler.ValuesHandler(
                                        leader,
                                        timeout,
                                        Map.of(),
                                        Executors.directExecutor(),
                                        fetcher))
                        .withHandler(
                                new AggregatingSubtasksMetricsHandler(
                                        leader,
                                        timeout,
                                        Map.of(),
                                        Executors.directExecutor(),
                                        fetcher))
                        .buildAndStart()) {
            final String base =
                    server.getRestBaseUrl() + "/v1/jobs/" + jobId + "/vertices/subtasks/metrics/";
            final String names = base + "names?vertices=" + vertex;
            final String values = base + "values?vertices=" + vertex;
            final String half = String.join(",", Collections.nCopies(50, vertex.toString()));
            final String limit = half + "&vertices=" + half;
            for (String url :
                    List.of(
                            base + "names",
                            values,
                            values + "&get=",
                            values + "&get=count,",
                            values + "&get=count,,x",
                            values + "&get=count&get=",
                            names + "&subtasks=",
                            values + "&get=count&subtasks=0",
                            names + "&get=count",
                            names + "&agg=sum",
                            values + "&get=count&regex=.*",
                            names + "&unknown=x",
                            names + "&regex=%5B",
                            values + "&get=count&agg=median",
                            base + "names?vertices=invalid",
                            base + "names?vertices=" + vertex + "0",
                            base + "names?vertices=%2B" + vertex.toString().substring(1),
                            server.getRestBaseUrl()
                                    + "/v1/jobs/"
                                    + jobId
                                    + "0/vertices/subtasks/metrics/names?vertices="
                                    + vertex,
                            names + "&subtasks=0-2,4-5",
                            values + "&get=records&subtasks=0-2,4-5")) {
                assertThat(get(client, url).statusCode()).as(url).isEqualTo(400);
            }
            for (String query : List.of("names?vertices=", "values?get=count&vertices=")) {
                final HttpResponse<String> oversized =
                        get(client, base + query + limit + "&vertices=" + vertex);
                assertThat(oversized.statusCode()).isEqualTo(400);
                assertThat(oversized.body()).contains("At most 100 vertex IDs are allowed.");
            }
            assertThat(updateCalls.get()).isZero();

            final HttpResponse<String> atLimit =
                    get(client, base + "values?vertices=" + limit + "&get=records&agg=min,sum");
            assertThat(atLimit.statusCode()).isEqualTo(200);
            final JsonNode aggregated =
                    RestMapperUtils.getStrictObjectMapper().readTree(atLimit.body());
            assertThat(aggregated).hasSize(1);
            assertThat(aggregated.at("/0/metrics/0/min").asDouble()).isEqualTo(1.0);
            assertThat(aggregated.at("/0/metrics/0/sum").asDouble()).isEqualTo(21.0);
            assertThat(updateCalls.get()).isEqualTo(1);

            final HttpResponse<String> discovery = get(client, base + "names?vertices=" + limit);
            assertThat(discovery.statusCode()).isEqualTo(200);
            final JsonNode discovered =
                    RestMapperUtils.getStrictObjectMapper().readTree(discovery.body());
            assertThat(discovered).hasSize(1);
            assertThat(discovered.at("/0/metrics/0/id").asText()).isEqualTo("count");
            assertThat(discovered.at("/0/metrics/0").size()).isEqualTo(1);
            assertThat(discovered.at("/0/metrics/1/id").asText()).isEqualTo("records");

            final HttpResponse<String> filtered =
                    get(client, names + "&vertices=" + new JobVertexID() + "&regex=oun");
            assertThat(filtered.statusCode()).isEqualTo(200);
            final JsonNode matches =
                    RestMapperUtils.getStrictObjectMapper().readTree(filtered.body());
            assertThat(matches.at("/0/status").asText()).isEqualTo("ok");
            assertThat(matches.at("/0/metrics")).isEmpty();
            assertThat(matches.at("/1/status").asText()).isEqualTo("noData");
            assertThat(matches.at("/1/metrics")).isEmpty();

            final HttpResponse<String> response =
                    get(
                            client,
                            values
                                    + "&vertices="
                                    + new JobVertexID()
                                    + "&get=count,missing&get=count");
            assertThat(response.statusCode()).isEqualTo(200);
            final JsonNode result =
                    RestMapperUtils.getStrictObjectMapper().readTree(response.body());
            assertThat(result).hasSize(2);
            assertThat(result.at("/0/metrics")).hasSize(2);
            assertThat(result.at("/0/metrics/0/status").asText()).isEqualTo("ok");
            for (String mode : List.of("min", "max", "avg", "sum", "skew")) {
                assertThat(result.at("/0/metrics/0/" + mode).isNumber()).isTrue();
                assertThat(result.at("/0/metrics/0/" + mode).doubleValue()).isZero();
            }
            assertThat(result.at("/0/metrics/1/status").asText()).isEqualTo("missing");
            assertThat(result.at("/1/status").asText()).isEqualTo("noData");
            assertThat(result.at("/1/metrics")).isEmpty();

            final HttpResponse<String> single =
                    get(
                            client,
                            server.getRestBaseUrl()
                                    + "/v1/jobs/"
                                    + jobId
                                    + "/vertices/"
                                    + vertex
                                    + "/subtasks/metrics?get=records&subtasks=0-2,4-5&agg=sum");
            assertThat(single.statusCode()).isEqualTo(200);
            assertThat(
                            RestMapperUtils.getStrictObjectMapper()
                                    .readTree(single.body())
                                    .at("/0/sum")
                                    .asDouble())
                    .isEqualTo(17.0);
        }
    }

    private static HttpResponse<String> get(HttpClient client, String url) throws Exception {
        return client.send(
                HttpRequest.newBuilder(URI.create(url)).GET().build(),
                HttpResponse.BodyHandlers.ofString());
    }
}
