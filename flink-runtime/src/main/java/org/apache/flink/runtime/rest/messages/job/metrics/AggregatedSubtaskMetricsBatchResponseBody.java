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
import org.apache.flink.runtime.rest.messages.json.JobVertexIDDeserializer;
import org.apache.flink.runtime.rest.messages.json.JobVertexIDSerializer;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonIgnore;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonValue;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.annotation.JsonSerialize;

import java.util.ArrayList;
import java.util.List;

/** Aggregated metric values, in the order of the requested vertices. */
@JsonIgnoreProperties({"first", "last"})
public class AggregatedSubtaskMetricsBatchResponseBody
        extends ArrayList<AggregatedSubtaskMetricsBatchResponseBody.VertexAggregatedMetrics>
        implements ResponseBody {

    private static final long serialVersionUID = 1L;

    @Override
    @JsonIgnore
    public boolean isEmpty() {
        return super.isEmpty();
    }

    /** Whether the metric store has subtask data for a vertex. */
    public enum VertexStatus {
        OK("ok"),
        NO_DATA("noData");

        private final String value;

        VertexStatus(String value) {
            this.value = value;
        }

        @JsonValue
        public String getValue() {
            return value;
        }
    }

    /** Result of aggregating one metric over the available subtasks. */
    public enum MetricStatus {
        OK("ok"),
        MISSING("missing"),
        NON_NUMERIC("nonNumeric");

        private final String value;

        MetricStatus(String value) {
            this.value = value;
        }

        @JsonValue
        public String getValue() {
            return value;
        }
    }

    /** Aggregated metrics for one job vertex. */
    public static final class VertexAggregatedMetrics {
        @JsonProperty(value = "vertexId", required = true)
        @JsonSerialize(using = JobVertexIDSerializer.class)
        @JsonDeserialize(using = JobVertexIDDeserializer.class)
        private final JobVertexID vertexId;

        @JsonProperty(value = "status", required = true)
        private final VertexStatus status;

        @JsonProperty(value = "metrics", required = true)
        private final List<MetricValue> metrics;

        @JsonCreator
        public VertexAggregatedMetrics(
                @JsonProperty(value = "vertexId", required = true) JobVertexID vertexId,
                @JsonProperty(value = "status", required = true) VertexStatus status,
                @JsonProperty(value = "metrics", required = true) List<MetricValue> metrics) {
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

        public List<MetricValue> getMetrics() {
            return metrics;
        }
    }

    /** A requested metric with aggregation fields only when the status is ok. */
    public static final class MetricValue extends AggregatedMetric {
        @JsonProperty(value = "status", required = true)
        private final MetricStatus status;

        @JsonCreator
        public MetricValue(
                @JsonProperty(value = "id", required = true) String id,
                @JsonProperty(value = "status", required = true) MetricStatus status,
                @JsonProperty("min") Double min,
                @JsonProperty("max") Double max,
                @JsonProperty("avg") Double avg,
                @JsonProperty("sum") Double sum,
                @JsonProperty("skew") Double skew) {
            super(id, min, max, avg, sum, skew);
            this.status = status;
        }

        public MetricValue(String id, MetricStatus status) {
            this(id, status, null, null, null, null, null);
        }

        public MetricStatus getStatus() {
            return status;
        }
    }
}
