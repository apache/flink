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

package org.apache.flink.runtime.jobgraph;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.configuration.ReadableConfig;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * Resolution and application of {@link PipelineOptions#PARALLELISM_OVERRIDES}.
 *
 * <p>The map is resolved once at submission, job configuration over cluster configuration, and
 * applied after the job vertex ids are computed: by the Dispatcher for a submitted {@link
 * JobGraph}, by the JobGraph generator for a {@link
 * org.apache.flink.streaming.api.graph.StreamGraph}, whose job configuration carries the resolved
 * map. The persisted plan therefore replays the same overrides on recovery, and an override never
 * changes a job vertex id, an operator id or the chaining.
 *
 * <p>A value in the job configuration is checked at submission. A value that only the cluster
 * configuration sets is checked when its vertex is created, so a bad entry there fails only a job
 * that contains the vertex and does not block other jobs.
 */
@Internal
public final class JobVertexParallelismOverrides {

    private static final Logger LOG = LoggerFactory.getLogger(JobVertexParallelismOverrides.class);

    private static final Pattern JOB_VERTEX_ID = Pattern.compile("[0-9a-f]{32}");

    private JobVertexParallelismOverrides() {}

    /** Merges the cluster and the job map; the entries of the job map win. */
    public static Map<String, String> merge(
            ReadableConfig clusterConfiguration, ReadableConfig jobConfiguration) {
        final Map<String, String> overrides =
                new HashMap<>(clusterConfiguration.get(PipelineOptions.PARALLELISM_OVERRIDES));
        overrides.putAll(jobConfiguration.get(PipelineOptions.PARALLELISM_OVERRIDES));
        return overrides;
    }

    /**
     * Keys the map by job vertex id. Entries whose key is not the hex form of a job vertex id are
     * dropped with a warning; values are kept as they are and checked when they are applied.
     */
    public static Map<JobVertexID, String> byJobVertexId(Map<String, String> overrides) {
        final Map<JobVertexID, String> keyed = new HashMap<>(overrides.size());
        for (Map.Entry<String, String> override : overrides.entrySet()) {
            final String key = override.getKey();
            if (JOB_VERTEX_ID.matcher(key).matches()) {
                keyed.put(JobVertexID.fromHexString(key), override.getValue());
            } else {
                LOG.warn(
                        "Ignoring the entry '{}' of {}: a job vertex id has 32 lowercase hex characters.",
                        key,
                        PipelineOptions.PARALLELISM_OVERRIDES.key());
            }
        }
        return keyed;
    }

    /** The inverse of {@link #byJobVertexId(Map)}, in the format of the configuration option. */
    public static Map<String, String> toConfigurationValue(Map<JobVertexID, String> overrides) {
        final Map<String, String> value = new HashMap<>(overrides.size());
        for (Map.Entry<JobVertexID, String> override : overrides.entrySet()) {
            value.put(override.getKey().toHexString(), override.getValue());
        }
        return value;
    }

    /**
     * Checks the values of the entries that are keyed by a job vertex id.
     *
     * @throws IllegalArgumentException for a value that is neither a positive integer nor -1
     */
    public static void checkValues(Map<String, String> overrides) {
        for (Map.Entry<String, String> override : overrides.entrySet()) {
            if (JOB_VERTEX_ID.matcher(override.getKey()).matches()) {
                parseParallelism(JobVertexID.fromHexString(override.getKey()), override.getValue());
            }
        }
    }

    /**
     * Sets the overridden parallelism on the vertex if the map contains one for it. An override of
     * -1 keeps the parallelism the plan sets for the vertex.
     *
     * @return whether the vertex was changed
     * @throws IllegalArgumentException if the override for the vertex is neither a positive integer
     *     nor -1, or exceeds the max parallelism configured for the vertex
     */
    public static boolean apply(JobVertex vertex, Map<JobVertexID, String> overrides) {
        final String override = overrides.get(vertex.getID());
        if (override == null) {
            return false;
        }
        final int parallelism = parseParallelism(vertex.getID(), override);
        if (parallelism == ExecutionConfig.PARALLELISM_DEFAULT) {
            // Applied as is, -1 fails the job or replaces the parallelism the job sets, depending
            // on the scheduler. A vertex without one keeps -1, which the adaptive batch scheduler
            // decides.
            LOG.info(
                    "Ignoring the override {} for job vertex {}; keeping parallelism {}.",
                    parallelism,
                    vertex.getID(),
                    vertex.getParallelism());
            return false;
        }
        if (vertex.getMaxParallelism() > 0 && parallelism > vertex.getMaxParallelism()) {
            throw new IllegalArgumentException(
                    String.format(
                            "The parallelism override %d for job vertex %s (%s) in %s exceeds the"
                                    + " max parallelism %d of the vertex.",
                            parallelism,
                            vertex.getName(),
                            vertex.getID(),
                            PipelineOptions.PARALLELISM_OVERRIDES.key(),
                            vertex.getMaxParallelism()));
        }
        LOG.info(
                "Changing job vertex {} parallelism from {} to {}",
                vertex.getID(),
                vertex.getParallelism(),
                parallelism);
        vertex.setParallelism(parallelism);
        return true;
    }

    private static int parseParallelism(JobVertexID jobVertexId, String override) {
        final int parallelism;
        try {
            parallelism = Integer.parseInt(override);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                    String.format(
                            "The parallelism override '%s' for job vertex %s in %s is not an integer.",
                            override, jobVertexId, PipelineOptions.PARALLELISM_OVERRIDES.key()),
                    e);
        }
        if (parallelism < 1 && parallelism != ExecutionConfig.PARALLELISM_DEFAULT) {
            throw new IllegalArgumentException(
                    String.format(
                            "The parallelism override %d for job vertex %s in %s must be a positive"
                                    + " integer.",
                            parallelism, jobVertexId, PipelineOptions.PARALLELISM_OVERRIDES.key()));
        }
        return parallelism;
    }
}
