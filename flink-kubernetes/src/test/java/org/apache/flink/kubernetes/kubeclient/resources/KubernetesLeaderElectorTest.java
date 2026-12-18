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
import org.apache.flink.util.FlinkRuntimeException;

import io.fabric8.kubernetes.api.model.ConfigMapBuilder;
import io.fabric8.kubernetes.api.model.OwnerReference;
import io.fabric8.kubernetes.api.model.OwnerReferenceBuilder;
import io.fabric8.kubernetes.client.KubernetesClientException;
import io.fabric8.kubernetes.client.NamespacedKubernetesClient;
import org.junit.jupiter.api.Test;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.HttpURLConnection;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.apache.flink.kubernetes.kubeclient.resources.KubernetesLeaderElector.LEADER_ANNOTATION_KEY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link KubernetesLeaderElector}. */
class KubernetesLeaderElectorTest extends KubernetesTestBase {

    private String lockIdentity;
    private KubernetesConfigMap leaderConfigMap;

    private static final String CONFIGMAP_NAME = "test-config-map";

    private static final String ANCHOR_NAME = "anchor";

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

    /** Creates the owner, and returns the uid that the API server assigned to it. */
    private String createOwner() {
        return kubeClient
                .configMaps()
                .resource(
                        new ConfigMapBuilder()
                                .withNewMetadata()
                                .withName(ANCHOR_NAME)
                                .endMetadata()
                                .build())
                .create()
                .getMetadata()
                .getUid();
    }

    private void configureOwner(String uid) {
        flinkConfig.set(
                KubernetesHighAvailabilityOptions.HA_CONFIG_MAP_OWNER_REFERENCE,
                List.of(
                        Map.of(
                                "apiVersion",
                                "v1",
                                "kind",
                                "ConfigMap",
                                "name",
                                ANCHOR_NAME,
                                "uid",
                                uid)));
    }

    private static OwnerReference ownerReference(String uid) {
        return new OwnerReferenceBuilder()
                .withApiVersion("v1")
                .withKind("ConfigMap")
                .withName(ANCHOR_NAME)
                .withUid(uid)
                .build();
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
        final String ownerUid = createOwner();
        configureOwner(ownerUid);

        runUntilLeadership();

        assertThat(getOwnerReferences()).containsOnly(ownerReference(ownerUid));
    }

    @Test
    void testCreatedConfigMapHasNoOwnerReferencesIfNotConfigured() throws Exception {
        runUntilLeadership();

        assertThat(getOwnerReferences()).isEmpty();
    }

    @Test
    void testConfiguredOwnerReferencesAreAppliedToExistingConfigMap() throws Exception {
        final String ownerUid = createOwner();
        // a previous leader created the ConfigMap without owner references
        runUntilLeadership();
        assertThat(getOwnerReferences()).isEmpty();

        configureOwner(ownerUid);
        runUntilLeadership();

        assertThat(getOwnerReferences()).containsOnly(ownerReference(ownerUid));
    }

    @Test
    void testMissingOwnerFailsStartup() {
        configureOwner("missing-uid");

        assertThatThrownBy(this::runUntilLeadership)
                .isInstanceOf(FlinkRuntimeException.class)
                .hasMessageContaining("ConfigMap anchor")
                .hasMessageContaining("does not exist");
        assertThat(kubeClient.configMaps().withName(CONFIGMAP_NAME).get()).isNull();
    }

    @Test
    void testOwnerWithOtherUidFailsStartup() {
        final String ownerUid = createOwner();
        configureOwner("stale-uid");

        assertThatThrownBy(this::runUntilLeadership)
                .isInstanceOf(FlinkRuntimeException.class)
                .hasMessageContaining("uid stale-uid")
                .hasMessageContaining("has the uid " + ownerUid);
        assertThat(kubeClient.configMaps().withName(CONFIGMAP_NAME).get()).isNull();
    }

    @Test
    void testForbiddenOwnerReadFailsStartup() {
        configureOwner("owner-uid");
        final NamespacedKubernetesClient forbiddingClient =
                (NamespacedKubernetesClient)
                        Proxy.newProxyInstance(
                                getClass().getClassLoader(),
                                new Class<?>[] {NamespacedKubernetesClient.class},
                                (proxy, method, args) -> {
                                    if (method.getName().equals("genericKubernetesResources")) {
                                        throw new KubernetesClientException(
                                                "forbidden",
                                                HttpURLConnection.HTTP_FORBIDDEN,
                                                null);
                                    }
                                    try {
                                        return method.invoke(kubeClient, args);
                                    } catch (InvocationTargetException e) {
                                        throw e.getCause();
                                    }
                                });
        final TestingLeaderCallbackHandler callbackHandler =
                new TestingLeaderCallbackHandler(UUID.randomUUID().toString());

        assertThatThrownBy(
                        () ->
                                new KubernetesLeaderElector(
                                        forbiddingClient,
                                        new KubernetesLeaderElectionConfiguration(
                                                CONFIGMAP_NAME,
                                                callbackHandler.getLockIdentity(),
                                                flinkConfig),
                                        callbackHandler))
                .isInstanceOf(FlinkRuntimeException.class)
                .hasMessageContaining("ConfigMap anchor")
                .hasMessageContaining("high-availability.kubernetes.config-map.owner-reference")
                .hasMessageContaining("needs the 'get' permission on the kind of the owner");
        assertThat(kubeClient.configMaps().withName(CONFIGMAP_NAME).get()).isNull();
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
