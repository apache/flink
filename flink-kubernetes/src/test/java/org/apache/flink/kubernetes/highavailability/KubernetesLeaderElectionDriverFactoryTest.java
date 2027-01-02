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

import org.apache.flink.kubernetes.KubernetesTestBase;
import org.apache.flink.kubernetes.configuration.KubernetesHighAvailabilityOptions;
import org.apache.flink.kubernetes.configuration.KubernetesLeaderElectionConfiguration;
import org.apache.flink.kubernetes.kubeclient.TestingFlinkKubeClient;
import org.apache.flink.kubernetes.kubeclient.resources.KubernetesException;
import org.apache.flink.runtime.leaderelection.LeaderElectionDriver;
import org.apache.flink.runtime.leaderelection.TestingLeaderElectionListener;
import org.apache.flink.util.concurrent.Executors;

import io.fabric8.kubernetes.api.model.ConfigMapBuilder;
import org.junit.jupiter.api.Test;

import java.net.HttpURLConnection;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link KubernetesLeaderElectionDriverFactory}. */
class KubernetesLeaderElectionDriverFactoryTest extends KubernetesTestBase {

    private static final String LEADER_CONFIG_MAP_NAME = "leader-config-map";
    private static final String OWNER_NAME = "owner";

    @Test
    void testCreateDriverWithExistingOwner() throws Exception {
        configureOwner("v1", createOwner());

        try (LeaderElectionDriver driver = createDriver()) {
            assertThat(driver).isNotNull();
        }
    }

    @Test
    void testMissingOwner() {
        configureOwner("v1", "missing-uid");

        assertDriverCreationFails("uid missing-uid", "does not exist");
    }

    @Test
    void testOwnerWithOtherUid() {
        final String actualUid = createOwner();
        configureOwner("v1", "stale-uid");

        assertDriverCreationFails("uid stale-uid", "has the uid " + actualUid);
    }

    @Test
    void testForbiddenToReadOwner() {
        configureOwner("v1", createOwner());
        server.expect()
                .get()
                .withPath(
                        String.format("/api/v1/namespaces/%s/configmaps/%s", NAMESPACE, OWNER_NAME))
                .andReturn(HttpURLConnection.HTTP_FORBIDDEN, null)
                .once();

        assertDriverCreationFails("Cannot read the owner");
    }

    @Test
    void testOwnerWithUnknownApiVersion() {
        configureOwner("unknown/v1", "some-uid");

        assertDriverCreationFails("Cannot read the owner");
    }

    private void assertDriverCreationFails(String... messageParts) {
        assertThatThrownBy(this::createDriver)
                .isInstanceOf(KubernetesException.class)
                .hasMessageContaining("ConfigMap " + OWNER_NAME)
                .hasMessageContaining(
                        KubernetesHighAvailabilityOptions.HA_CONFIG_MAP_OWNER_REFERENCE.key())
                .hasMessageContainingAll(messageParts);
        assertThat(kubeClient.configMaps().withName(LEADER_CONFIG_MAP_NAME).get()).isNull();
    }

    private LeaderElectionDriver createDriver() throws Exception {
        return new KubernetesLeaderElectionDriverFactory(
                        flinkKubeClient,
                        new KubernetesLeaderElectionConfiguration(
                                LEADER_CONFIG_MAP_NAME, "lock-identity", flinkConfig),
                        new TestingFlinkKubeClient.TestingKubernetesConfigMapSharedWatcher(
                                LEADER_CONFIG_MAP_NAME),
                        Executors.directExecutor())
                .create(new TestingLeaderElectionListener());
    }

    /** Creates the owner, and returns the uid that the API server assigned to it. */
    private String createOwner() {
        return kubeClient
                .configMaps()
                .resource(
                        new ConfigMapBuilder()
                                .withNewMetadata()
                                .withName(OWNER_NAME)
                                .endMetadata()
                                .build())
                .create()
                .getMetadata()
                .getUid();
    }

    private void configureOwner(String apiVersion, String uid) {
        flinkConfig.set(
                KubernetesHighAvailabilityOptions.HA_CONFIG_MAP_OWNER_REFERENCE,
                List.of(
                        Map.of(
                                "apiVersion", apiVersion,
                                "kind", "ConfigMap",
                                "name", OWNER_NAME,
                                "uid", uid)));
    }
}
