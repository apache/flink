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
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Pattern;

import static org.apache.flink.util.Preconditions.checkArgument;

/** Utilities for handling {@link PipelineOptions#PARALLELISM_OVERRIDES}. */
@Internal
public final class JobVertexParallelismOverrideUtils {

    private static final Logger LOG =
            LoggerFactory.getLogger(JobVertexParallelismOverrideUtils.class);

    private static final Pattern JOB_VERTEX_ID = Pattern.compile("[0-9a-fA-F]{32}");

    private JobVertexParallelismOverrideUtils() {}

    public static Map<JobVertexID, String> getMergedParallelismOverrides(
            ReadableConfig baseConfig, ReadableConfig preferredConfig) {
        // Merged by job vertex id, not by key, as the case of the hex characters may differ.
        final Map<JobVertexID, String> overrides =
                filterForValidJobVertexIds(baseConfig.get(PipelineOptions.PARALLELISM_OVERRIDES));
        overrides.putAll(
                filterForValidJobVertexIds(
                        preferredConfig.get(PipelineOptions.PARALLELISM_OVERRIDES)));
        return overrides;
    }

    /**
     * Keys the map by job vertex id. Entries whose key is not the hex form of a job vertex id are
     * dropped with a warning; values are kept as they are and checked when they are applied. If
     * keys differ only in case, the lower case one wins.
     */
    public static Map<JobVertexID, String> filterForValidJobVertexIds(
            Map<String, String> overrides) {
        final Map<JobVertexID, String> keyed = new HashMap<>(overrides.size());
        // Upper case sorts before lower case, so the lower case key is put last.
        for (Map.Entry<String, String> override : new TreeMap<>(overrides).entrySet()) {
            final String key = override.getKey();
            if (JOB_VERTEX_ID.matcher(key).matches()) {
                keyed.put(JobVertexID.fromHexString(key), override.getValue());
            } else {
                LOG.warn(
                        "Ignoring the entry '{}' of {}: a job vertex id has 32 hex characters.",
                        key,
                        PipelineOptions.PARALLELISM_OVERRIDES.key());
            }
        }
        return keyed;
    }

    /**
     * The inverse of {@link #filterForValidJobVertexIds(Map)}, in the format of the configuration
     * option.
     */
    public static Map<String, String> toConfigurationValue(Map<JobVertexID, String> overrides) {
        final Map<String, String> value = new HashMap<>(overrides.size());
        for (Map.Entry<JobVertexID, String> override : overrides.entrySet()) {
            value.put(override.getKey().toHexString(), override.getValue());
        }
        return value;
    }

    /**
     * Sets the overridden parallelism on the vertex if the map contains one for it. An override of
     * -1 keeps the parallelism the plan sets for the vertex.
     *
     * @return whether the vertex was changed
     * @throws IllegalArgumentException if the override for the vertex is neither a positive integer
     *     nor -1, or exceeds the max parallelism configured for the vertex
     */
    public static boolean applyJobVertexParallelismOverrides(
            JobVertex vertex, Map<JobVertexID, String> overrides) {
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
        checkArgument(
                vertex.getMaxParallelism() <= 0 || parallelism <= vertex.getMaxParallelism(),
                "The parallelism override %s for job vertex %s (%s) in %s exceeds the max parallelism %s of the vertex.",
                parallelism,
                vertex.getName(),
                vertex.getID(),
                PipelineOptions.PARALLELISM_OVERRIDES.key(),
                vertex.getMaxParallelism());
        LOG.info(
                "Changing job vertex {} parallelism from {} to {}",
                vertex.getID(),
                vertex.getParallelism(),
                parallelism);
        vertex.setParallelism(parallelism);
        return true;
    }

    /** Logs a warning for the overrides whose job vertex is not part of the job graph. */
    public static void warnAboutUnknownJobVertices(
            JobGraph jobGraph, Map<JobVertexID, String> overrides) {
        final Set<JobVertexID> unknownVertices = new HashSet<>(overrides.keySet());
        for (JobVertex vertex : jobGraph.getVertices()) {
            unknownVertices.remove(vertex.getID());
        }
        if (!unknownVertices.isEmpty()) {
            LOG.warn(
                    "Ignoring {} for job vertices {} which are not part of job {}.",
                    PipelineOptions.PARALLELISM_OVERRIDES.key(),
                    unknownVertices,
                    jobGraph.getJobID());
        }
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
        checkArgument(
                parallelism >= 1 || parallelism == ExecutionConfig.PARALLELISM_DEFAULT,
                "The parallelism override %s for job vertex %s in %s must be a positive integer.",
                parallelism,
                jobVertexId,
                PipelineOptions.PARALLELISM_OVERRIDES.key());
        return parallelism;
    }
}
