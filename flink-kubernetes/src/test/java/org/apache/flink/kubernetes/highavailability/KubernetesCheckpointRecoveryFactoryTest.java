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

package org.apache.flink.kubernetes.highavailability;

import org.apache.flink.api.common.JobID;
import org.apache.flink.configuration.HighAvailabilityOptions;
import org.apache.flink.core.execution.RecoveryClaimMode;
import org.apache.flink.kubernetes.KubernetesTestBase;
import org.apache.flink.kubernetes.configuration.KubernetesHighAvailabilityOptions;
import org.apache.flink.runtime.state.SharedStateRegistry;
import org.apache.flink.util.concurrent.Executors;

import io.fabric8.kubernetes.api.model.ConfigMap;
import io.fabric8.kubernetes.api.model.ConfigMapBuilder;
import io.fabric8.kubernetes.api.model.OwnerReference;
import io.fabric8.kubernetes.api.model.OwnerReferenceBuilder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link KubernetesCheckpointRecoveryFactory}. */
class KubernetesCheckpointRecoveryFactoryTest extends KubernetesTestBase {

    private static final JobID JOB_ID = new JobID();
    private static final String CONFIG_MAP_NAME = "job-config-map";

    private static final OwnerReference OWNER_REFERENCE = createOwnerReference("owner");
    private static final OwnerReference OTHER_OWNER_REFERENCE = createOwnerReference("other-owner");

    @Test
    void testCheckpointIDCounterConfigMapHasOwner() throws Exception {
        configureOwner();

        createFactory().createCheckpointIDCounter(JOB_ID);

        assertThat(getConfigMap().getMetadata().getOwnerReferences())
                .containsExactly(OWNER_REFERENCE);
    }

    @Test
    void testCompletedCheckpointStoreConfigMapHasOwner(@TempDir Path haStorage) throws Exception {
        configureOwner();
        flinkConfig.set(HighAvailabilityOptions.HA_STORAGE_PATH, haStorage.toUri().toString());

        createFactory()
                .createRecoveredCompletedCheckpointStore(
                        JOB_ID,
                        1,
                        SharedStateRegistry.DEFAULT_FACTORY,
                        Executors.directExecutor(),
                        RecoveryClaimMode.DEFAULT);

        assertThat(getConfigMap().getMetadata().getOwnerReferences())
                .containsExactly(OWNER_REFERENCE);
    }

    @Test
    void testOwnersOfExistingConfigMapAreReplaced() throws Exception {
        createConfigMapWithOtherOwner();
        configureOwner();

        createFactory().createCheckpointIDCounter(JOB_ID);

        final ConfigMap configMap = getConfigMap();
        assertThat(configMap.getMetadata().getOwnerReferences()).containsExactly(OWNER_REFERENCE);
        assertThat(configMap.getData()).containsExactly(Map.entry("key", "value"));
    }

    @Test
    void testOwnersOfExistingConfigMapAreKeptWithoutConfiguredOwner() throws Exception {
        createConfigMapWithOtherOwner();

        createFactory().createCheckpointIDCounter(JOB_ID);

        assertThat(getConfigMap().getMetadata().getOwnerReferences())
                .containsExactly(OTHER_OWNER_REFERENCE);
    }

    @Test
    void testNewConfigMapHasNoOwnerByDefault() throws Exception {
        createFactory().createCheckpointIDCounter(JOB_ID);

        assertThat(getConfigMap().getMetadata().getOwnerReferences()).isEmpty();
    }

    private KubernetesCheckpointRecoveryFactory createFactory() {
        return KubernetesCheckpointRecoveryFactory.withoutLeadershipValidation(
                flinkKubeClient,
                flinkConfig,
                Executors.directExecutor(),
                CLUSTER_ID,
                ignored -> CONFIG_MAP_NAME);
    }

    private ConfigMap getConfigMap() {
        return kubeClient.configMaps().withName(CONFIG_MAP_NAME).get();
    }

    private void createConfigMapWithOtherOwner() {
        kubeClient
                .configMaps()
                .resource(
                        new ConfigMapBuilder()
                                .withNewMetadata()
                                .withName(CONFIG_MAP_NAME)
                                .withOwnerReferences(OTHER_OWNER_REFERENCE)
                                .endMetadata()
                                .addToData("key", "value")
                                .build())
                .create();
    }

    private void configureOwner() {
        flinkConfig.set(
                KubernetesHighAvailabilityOptions.HA_CONFIG_MAP_OWNER_REFERENCE,
                List.of(
                        Map.of(
                                "apiVersion", OWNER_REFERENCE.getApiVersion(),
                                "kind", OWNER_REFERENCE.getKind(),
                                "name", OWNER_REFERENCE.getName(),
                                "uid", OWNER_REFERENCE.getUid())));
    }

    private static OwnerReference createOwnerReference(String name) {
        return new OwnerReferenceBuilder()
                .withApiVersion("v1")
                .withKind("ConfigMap")
                .withName(name)
                .withUid(name + "-uid")
                .build();
    }
}
