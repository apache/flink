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

import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.testutils.OneShotLatch;
import org.apache.flink.kubernetes.KubernetesExtension;
import org.apache.flink.kubernetes.configuration.KubernetesConfigOptions;
import org.apache.flink.kubernetes.configuration.KubernetesLeaderElectionConfiguration;
import org.apache.flink.kubernetes.kubeclient.FlinkKubeClient;
import org.apache.flink.kubernetes.kubeclient.FlinkKubeClientFactory;
import org.apache.flink.kubernetes.kubeclient.resources.KubernetesLeaderElector;
import org.apache.flink.kubernetes.kubeclient.resources.TestingLeaderCallbackHandler;
import org.apache.flink.kubernetes.utils.KubernetesUtils;
import org.apache.flink.runtime.persistence.TestingLongStateHandleHelper;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * IT Tests for the {@link KubernetesStateHandleStore}. We expect only the leader could update the
 * state store. The standby JobManagers update operations should not be issued. This is a
 * "check-leadership-and-update" behavior test. It is a very basic requirement for {@link
 * org.apache.flink.runtime.jobmanager.ExecutionPlanStore} and {@link
 * org.apache.flink.runtime.checkpoint.CompletedCheckpointStore} implementation for Kubernetes.
 */
class KubernetesStateHandleStoreITCase {

    private static final String LEADER_CONFIGMAP_NAME = "leader-test-cluster";

    @RegisterExtension
    private static final KubernetesExtension kubernetesExtension = new KubernetesExtension();

    private final FlinkKubeClientFactory kubeClientFactory = new FlinkKubeClientFactory();

    private static final String KEY = "state-handle-test";

    @Test
    void testMultipleKubernetesStateHandleStores() throws Exception {
        final Configuration configuration = kubernetesExtension.getConfiguration();

        final String leaderConfigMapName = LEADER_CONFIGMAP_NAME + System.currentTimeMillis();
        final int leaderNum = 3;

        final KubernetesLeaderElector[] leaderElectors = new KubernetesLeaderElector[leaderNum];
        final FlinkKubeClient[] kubeClients = new FlinkKubeClient[leaderNum];
        final TestingLeaderCallbackHandler[] leaderCallbackHandlers =
                new TestingLeaderCallbackHandler[leaderNum];

        @SuppressWarnings("unchecked")
        final KubernetesStateHandleStore<TestingLongStateHandleHelper.LongStateHandle>[]
                stateHandleStores = new KubernetesStateHandleStore[leaderNum];

        try {
            for (int i = 0; i < leaderNum; i++) {
                final String lockIdentity = UUID.randomUUID().toString();
                kubeClients[i] = kubeClientFactory.fromConfiguration(configuration, "testing");
                leaderCallbackHandlers[i] = new TestingLeaderCallbackHandler(lockIdentity);
                leaderElectors[i] =
                        kubeClients[i].createLeaderElector(
                                new KubernetesLeaderElectionConfiguration(
                                        leaderConfigMapName, lockIdentity, configuration),
                                leaderCallbackHandlers[i]);

                stateHandleStores[i] =
                        new KubernetesStateHandleStore<>(
                                kubeClients[i],
                                leaderConfigMapName,
                                new TestingLongStateHandleHelper(),
                                (ignore) -> true,
                                lockIdentity);

                leaderElectors[i].run();
            }

            // Wait for the leader
            final String lockIdentity = TestingLeaderCallbackHandler.waitUntilNewLeaderAppears();
            Long expectedState = null;

            for (int i = 0; i < leaderNum; i++) {
                // leader
                if (leaderCallbackHandlers[i].getLockIdentity().equals(lockIdentity)) {
                    expectedState = (long) i;
                }
                stateHandleStores[i].addAndLock(
                        KEY, new TestingLongStateHandleHelper.LongStateHandle(i));
            }

            // Only the leader could add successfully
            assertThat(expectedState).isNotNull();
            assertThat(stateHandleStores[0].getAllAndLock()).hasSize(1);
            assertThat(stateHandleStores[0].getAllAndLock().get(0).f0.retrieveState().getValue())
                    .isEqualTo(expectedState);
            assertThat(stateHandleStores[0].getAllAndLock().get(0).f1).isEqualTo(KEY);
        } finally {
            TestingLongStateHandleHelper.clearGlobalState();
            // Cleanup the resources
            for (int i = 0; i < leaderNum; i++) {
                if (leaderElectors[i] != null) {
                    leaderElectors[i].stop();
                }
                if (kubeClients[i] != null) {
                    kubeClients[i].close();
                }
            }
            kubernetesExtension.getFlinkKubeClient().deleteConfigMap(leaderConfigMapName).get();
        }
    }

    /**
     * A write that has read the ConfigMap but is only sent after {@link
     * KubernetesStateHandleStore#existsConsistently(String)} must be rejected by Kubernetes.
     */
    @Test
    void testExistsConsistentlyRejectsPendingWrite() throws Exception {
        final Configuration configuration = kubernetesExtension.getConfiguration();
        final String configMapName = LEADER_CONFIGMAP_NAME + System.currentTimeMillis();
        final FlinkKubeClient kubeClient =
                kubeClientFactory.fromConfiguration(configuration, "testing");

        try {
            KubernetesUtils.createConfigMapIfItDoesNotExist(
                    kubeClient,
                    configMapName,
                    configuration.get(KubernetesConfigOptions.CLUSTER_ID));
            final KubernetesStateHandleStore<TestingLongStateHandleHelper.LongStateHandle> store =
                    new KubernetesStateHandleStore<>(
                            kubeClient,
                            configMapName,
                            new TestingLongStateHandleHelper(),
                            (ignore) -> true,
                            null);

            final OneShotLatch writeHasReadConfigMap = new OneShotLatch();
            final OneShotLatch sendWrite = new OneShotLatch();
            final AtomicBoolean firstAttempt = new AtomicBoolean(true);
            final CompletableFuture<Boolean> pendingWrite =
                    kubeClient.checkAndUpdateConfigMap(
                            configMapName,
                            configMap -> {
                                if (!firstAttempt.getAndSet(false)) {
                                    // only the attempt that has read the old version is of interest
                                    return Optional.empty();
                                }
                                configMap.getData().put(KEY, "written-late");
                                writeHasReadConfigMap.trigger();
                                try {
                                    sendWrite.await();
                                } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                    throw new CompletionException(e);
                                }
                                return Optional.of(configMap);
                            });

            writeHasReadConfigMap.await();
            assertThat(store.existsConsistently(KEY)).isFalse();

            sendWrite.trigger();
            assertThat(pendingWrite.get()).isFalse();
            assertThat(kubeClient.getConfigMap(configMapName))
                    .hasValueSatisfying(
                            configMap -> assertThat(configMap.getData()).doesNotContainKey(KEY));
        } finally {
            TestingLongStateHandleHelper.clearGlobalState();
            kubeClient.deleteConfigMap(configMapName).get();
            kubeClient.close();
        }
    }
}
