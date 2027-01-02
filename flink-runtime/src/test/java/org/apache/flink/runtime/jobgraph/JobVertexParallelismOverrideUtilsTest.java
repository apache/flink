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

import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.PipelineOptions;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link JobVertexParallelismOverrideUtils}. */
class JobVertexParallelismOverrideUtilsTest {

    @Test
    void testMergePrefersTheJobConfiguration() {
        final JobVertexID onlyInCluster = new JobVertexID();
        final JobVertexID inBoth = new JobVertexID();
        final JobVertexID onlyInJob = new JobVertexID();

        final Configuration clusterConfiguration = new Configuration();
        final Map<String, String> clusterOverrides = new HashMap<>();
        clusterOverrides.put(onlyInCluster.toHexString(), "1");
        clusterOverrides.put(inBoth.toHexString(), "2");
        clusterConfiguration.set(PipelineOptions.PARALLELISM_OVERRIDES, clusterOverrides);

        final Configuration jobConfiguration = new Configuration();
        final Map<String, String> jobOverrides = new HashMap<>();
        jobOverrides.put(inBoth.toHexString(), "3");
        jobOverrides.put(onlyInJob.toHexString(), "4");
        jobConfiguration.set(PipelineOptions.PARALLELISM_OVERRIDES, jobOverrides);

        final Map<JobVertexID, String> expected = new HashMap<>();
        expected.put(onlyInCluster, "1");
        expected.put(inBoth, "3");
        expected.put(onlyInJob, "4");
        assertThat(
                        JobVertexParallelismOverrideUtils.getMergedParallelismOverrides(
                                clusterConfiguration, jobConfiguration))
                .isEqualTo(expected);
    }

    @Test
    void testMergeOfEmptyConfigurationsIsEmpty() {
        assertThat(
                        JobVertexParallelismOverrideUtils.getMergedParallelismOverrides(
                                new Configuration(), new Configuration()))
                .isEmpty();
    }

    @Test
    void testFilterForValidJobVertexIdsKeepsWellFormedKeysAndDropsTheOthers() {
        final JobVertexID id = new JobVertexID();
        final Map<String, String> overrides = new HashMap<>();
        overrides.put(id.toHexString(), "7");
        overrides.put("v1", "3");
        overrides.put(id.toHexString() + "0", "3");

        assertThat(JobVertexParallelismOverrideUtils.filterForValidJobVertexIds(overrides))
                .isEqualTo(Collections.singletonMap(id, "7"));
    }

    @Test
    void testFilterForValidJobVertexIdsAcceptsUpperCase() {
        final JobVertexID id = JobVertexID.fromHexString("0000000000000000000000000000000a");

        assertThat(
                        JobVertexParallelismOverrideUtils.filterForValidJobVertexIds(
                                Collections.singletonMap(id.toHexString().toUpperCase(), "3")))
                .isEqualTo(Collections.singletonMap(id, "3"));
    }

    @Test
    void testFilterForValidJobVertexIdsPrefersTheLowerCaseEntry() {
        final JobVertexID id = JobVertexID.fromHexString("000000000000000000000000000000ab");
        final Map<String, String> overrides = new HashMap<>();
        overrides.put("000000000000000000000000000000AB", "1");
        overrides.put("000000000000000000000000000000Ab", "2");
        overrides.put("000000000000000000000000000000ab", "3");
        overrides.put("000000000000000000000000000000aB", "4");

        assertThat(JobVertexParallelismOverrideUtils.filterForValidJobVertexIds(overrides))
                .isEqualTo(Collections.singletonMap(id, "3"));
    }

    @Test
    void testToConfigurationValueInvertsFilterForValidJobVertexIds() {
        final JobVertexID id = new JobVertexID();
        final Map<String, String> overrides = Collections.singletonMap(id.toHexString(), "7");

        assertThat(
                        JobVertexParallelismOverrideUtils.toConfigurationValue(
                                JobVertexParallelismOverrideUtils.filterForValidJobVertexIds(
                                        overrides)))
                .isEqualTo(overrides);
    }

    @ParameterizedTest(name = "value={0}")
    @CsvSource({"abc", "0", "-2", "''", "1.5"})
    void testApplyRejectsAValueThatIsNoParallelism(String value) {
        final JobVertex vertex = new JobVertex("vertex");
        vertex.setParallelism(1);

        assertThatThrownBy(
                        () ->
                                JobVertexParallelismOverrideUtils
                                        .applyJobVertexParallelismOverrides(
                                                vertex,
                                                Collections.singletonMap(vertex.getID(), value)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(vertex.getID().toString())
                .hasMessageContaining(PipelineOptions.PARALLELISM_OVERRIDES.key());
        assertThat(vertex.getParallelism()).isEqualTo(1);
    }

    @Test
    void testApplyRejectsAValueAboveTheMaxParallelismOfTheVertex() {
        final JobVertex vertex = new JobVertex("vertex");
        vertex.setParallelism(1);
        vertex.setMaxParallelism(8);

        assertThatThrownBy(
                        () ->
                                JobVertexParallelismOverrideUtils
                                        .applyJobVertexParallelismOverrides(
                                                vertex,
                                                Collections.singletonMap(vertex.getID(), "9")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(vertex.getID().toString())
                .hasMessageContaining("max parallelism 8")
                .hasMessageContaining(PipelineOptions.PARALLELISM_OVERRIDES.key());
        assertThat(vertex.getParallelism()).isEqualTo(1);
    }

    @Test
    void testApplyAcceptsTheMaxParallelismAndAnyValueWithoutOne() {
        final JobVertex bounded = new JobVertex("bounded");
        bounded.setMaxParallelism(8);
        final JobVertex unbounded = new JobVertex("unbounded");
        final Map<JobVertexID, String> overrides = new HashMap<>();
        overrides.put(bounded.getID(), "8");
        overrides.put(unbounded.getID(), "4096");

        assertThat(
                        JobVertexParallelismOverrideUtils.applyJobVertexParallelismOverrides(
                                bounded, overrides))
                .isTrue();
        assertThat(
                        JobVertexParallelismOverrideUtils.applyJobVertexParallelismOverrides(
                                unbounded, overrides))
                .isTrue();
        assertThat(bounded.getParallelism()).isEqualTo(8);
        assertThat(unbounded.getParallelism()).isEqualTo(4096);
    }

    @Test
    void testApplyKeepsTheParallelismOfTheVertexForMinusOne() {
        final JobVertex vertex = new JobVertex("vertex");
        vertex.setParallelism(3);

        assertThat(
                        JobVertexParallelismOverrideUtils.applyJobVertexParallelismOverrides(
                                vertex, Collections.singletonMap(vertex.getID(), "-1")))
                .isFalse();
        assertThat(vertex.getParallelism()).isEqualTo(3);
    }

    @Test
    void testApplyIgnoresABadValueForAnotherVertex() {
        final JobVertex vertex = new JobVertex("vertex");
        vertex.setParallelism(1);

        assertThat(
                        JobVertexParallelismOverrideUtils.applyJobVertexParallelismOverrides(
                                vertex, Collections.singletonMap(new JobVertexID(), "abc")))
                .isFalse();
        assertThat(vertex.getParallelism()).isEqualTo(1);
    }

    @Test
    void testApplyChangesOnlyTheOverriddenVertex() {
        final JobVertex overridden = new JobVertex("overridden");
        overridden.setParallelism(1);
        final JobVertex untouched = new JobVertex("untouched");
        untouched.setParallelism(2);
        final Map<JobVertexID, String> overrides =
                Collections.singletonMap(overridden.getID(), "5");

        assertThat(
                        JobVertexParallelismOverrideUtils.applyJobVertexParallelismOverrides(
                                overridden, overrides))
                .isTrue();
        assertThat(
                        JobVertexParallelismOverrideUtils.applyJobVertexParallelismOverrides(
                                untouched, overrides))
                .isFalse();
        assertThat(overridden.getParallelism()).isEqualTo(5);
        assertThat(untouched.getParallelism()).isEqualTo(2);
    }
}
