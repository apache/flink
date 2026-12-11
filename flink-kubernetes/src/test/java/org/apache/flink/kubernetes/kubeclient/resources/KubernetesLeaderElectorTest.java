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

package org.apache.flink.kubernetes.kubeclient.resources;

import org.apache.flink.kubernetes.KubernetesTestBase;
import org.apache.flink.kubernetes.configuration.KubernetesHighAvailabilityOptions;
import org.apache.flink.kubernetes.configuration.KubernetesLeaderElectionConfiguration;
import org.apache.flink.kubernetes.kubeclient.TestingFlinkKubeClient;

import io.fabric8.kubernetes.api.model.OwnerReference;
import io.fabric8.kubernetes.api.model.OwnerReferenceBuilder;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.apache.flink.kubernetes.kubeclient.resources.KubernetesLeaderElector.LEADER_ANNOTATION_KEY;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link KubernetesLeaderElector}. */
class KubernetesLeaderElectorTest extends KubernetesTestBase {

    private String lockIdentity;
    private KubernetesConfigMap leaderConfigMap;

    private static final String CONFIGMAP_NAME = "test-config-map";

    private static final Map<String, String> OWNER_REFERENCE_CONFIG =
            Map.of(
                    "apiVersion", "v1",
                    "kind", "ConfigMap",
                    "name", "anchor",
                    "uid", "anchor-uid");

    private static final OwnerReference OWNER_REFERENCE =
            new OwnerReferenceBuilder()
                    .withApiVersion("v1")
                    .withKind("ConfigMap")
                    .withName("anchor")
                    .withUid("anchor-uid")
                    .build();

    private static final OwnerReference OTHER_OWNER_REFERENCE =
            new OwnerReferenceBuilder()
                    .withApiVersion("v1")
                    .withKind("Secret")
                    .withName("other")
                    .withUid("other-uid")
                    .build();

    public void onSetup() {
        lockIdentity = UUID.randomUUID().toString();
        leaderConfigMap = new TestingFlinkKubeClient.MockKubernetesConfigMap(CONFIGMAP_NAME);
    }

    @Test
    void testNoAnnotation() {
        assertThat(KubernetesLeaderElector.hasLeadership(leaderConfigMap, lockIdentity)).isFalse();
    }

    @Test
    void testAnnotationNotMatch() {
        leaderConfigMap.getAnnotations().put(LEADER_ANNOTATION_KEY, "wrong lock");
        assertThat(KubernetesLeaderElector.hasLeadership(leaderConfigMap, lockIdentity)).isFalse();
    }

    @Test
    void testAnnotationMatched() {
        leaderConfigMap
                .getAnnotations()
                .put(LEADER_ANNOTATION_KEY, "other information " + lockIdentity);
        assertThat(KubernetesLeaderElector.hasLeadership(leaderConfigMap, lockIdentity)).isTrue();
    }

    // The lock re-applies the configured owner references with a JSON merge patch, which replaces
    // the list on a real API server. The mock server appends arrays on merge patches instead, so
    // the assertions on configured owner references allow duplicates.

    @Test
    void testCreatedConfigMapHasConfiguredOwnerReferences() throws Exception {
        flinkConfig.set(
                KubernetesHighAvailabilityOptions.HA_CONFIG_MAP_OWNER_REFERENCE,
                List.of(OWNER_REFERENCE_CONFIG));

        runUntilLeadership();

        assertThat(getOwnerReferences()).containsOnly(OWNER_REFERENCE);
    }

    @Test
    void testCreatedConfigMapHasNoOwnerReferencesIfNotConfigured() throws Exception {
        runUntilLeadership();

        assertThat(getOwnerReferences()).isEmpty();
    }

    @Test
    void testConfiguredOwnerReferencesAreAppliedToExistingConfigMap() throws Exception {
        // a previous leader created the ConfigMap without owner references
        runUntilLeadership();
        assertThat(getOwnerReferences()).isEmpty();

        flinkConfig.set(
                KubernetesHighAvailabilityOptions.HA_CONFIG_MAP_OWNER_REFERENCE,
                List.of(OWNER_REFERENCE_CONFIG));
        runUntilLeadership();

        assertThat(getOwnerReferences()).containsOnly(OWNER_REFERENCE);
    }

    @Test
    void testExistingOwnerReferencesAreKeptIfNotConfigured() throws Exception {
        runUntilLeadership();
        kubeClient
                .configMaps()
                .withName(CONFIGMAP_NAME)
                .edit(
                        configMap -> {
                            configMap
                                    .getMetadata()
                                    .setOwnerReferences(List.of(OTHER_OWNER_REFERENCE));
                            return configMap;
                        });

        runUntilLeadership();

        assertThat(getOwnerReferences()).containsExactly(OTHER_OWNER_REFERENCE);
    }

    private void runUntilLeadership() throws Exception {
        final TestingLeaderCallbackHandler callbackHandler =
                new TestingLeaderCallbackHandler(UUID.randomUUID().toString());
        final KubernetesLeaderElector leaderElector =
                flinkKubeClient.createLeaderElector(
                        new KubernetesLeaderElectionConfiguration(
                                CONFIGMAP_NAME, callbackHandler.getLockIdentity(), flinkConfig),
                        callbackHandler);
        try {
            leaderElector.run();
            callbackHandler.waitForNewLeader();
        } finally {
            leaderElector.stop();
        }
    }

    private List<OwnerReference> getOwnerReferences() {
        return kubeClient
                .configMaps()
                .withName(CONFIGMAP_NAME)
                .get()
                .getMetadata()
                .getOwnerReferences();
    }
}
