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

package org.apache.flink.runtime.rest.messages.job.metrics;

import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.rest.messages.ResponseBody;
import org.apache.flink.runtime.rest.messages.job.metrics.AggregatedSubtaskMetricsBatchResponseBody.VertexStatus;
import org.apache.flink.runtime.rest.messages.json.JobVertexIDDeserializer;
import org.apache.flink.runtime.rest.messages.json.JobVertexIDSerializer;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonIgnore;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.annotation.JsonSerialize;

import java.util.ArrayList;
import java.util.List;

/** Metric names, in the order of the requested vertices. */
@JsonIgnoreProperties({"first", "last"})
public class AggregatedSubtaskMetricsNamesResponseBody
        extends ArrayList<AggregatedSubtaskMetricsNamesResponseBody.VertexMetricNames>
        implements ResponseBody {

    private static final long serialVersionUID = 1L;

    @Override
    @JsonIgnore
    public boolean isEmpty() {
        return super.isEmpty();
    }

    /** Metric names observed for one job vertex. */
    public static final class VertexMetricNames {
        @JsonProperty(value = "vertexId", required = true)
        @JsonSerialize(using = JobVertexIDSerializer.class)
        @JsonDeserialize(using = JobVertexIDDeserializer.class)
        private final JobVertexID vertexId;

        @JsonProperty(value = "status", required = true)
        private final VertexStatus status;

        @JsonProperty(value = "metrics", required = true)
        private final List<MetricName> metrics;

        @JsonCreator
        public VertexMetricNames(
                @JsonProperty(value = "vertexId", required = true) JobVertexID vertexId,
                @JsonProperty(value = "status", required = true) VertexStatus status,
                @JsonProperty(value = "metrics", required = true) List<MetricName> metrics) {
            this.vertexId = vertexId;
            this.status = status;
            this.metrics = metrics;
        }

        public JobVertexID getVertexId() {
            return vertexId;
        }

        public VertexStatus getStatus() {
            return status;
        }

        public List<MetricName> getMetrics() {
            return metrics;
        }
    }

    /** An exact metric ID accepted by the values endpoint. */
    public static final class MetricName {
        @JsonProperty(value = "id", required = true)
        private final String id;

        @JsonCreator
        public MetricName(@JsonProperty(value = "id", required = true) String id) {
            this.id = id;
        }

        public String getId() {
            return id;
        }
    }
}
