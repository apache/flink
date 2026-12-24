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
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.execution.RecoveryClaimMode;
import org.apache.flink.kubernetes.kubeclient.FlinkKubeClient;
import org.apache.flink.kubernetes.kubeclient.resources.KubernetesConfigMap;
import org.apache.flink.kubernetes.utils.KubernetesUtils;
import org.apache.flink.runtime.checkpoint.CheckpointIDCounter;
import org.apache.flink.runtime.checkpoint.CheckpointRecoveryFactory;
import org.apache.flink.runtime.checkpoint.CompletedCheckpointStore;
import org.apache.flink.runtime.state.SharedStateRegistryFactory;

import io.fabric8.kubernetes.api.model.ObjectMeta;
import io.fabric8.kubernetes.api.model.OwnerReference;

import javax.annotation.Nullable;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.Executor;
import java.util.function.Function;

import static org.apache.flink.util.Preconditions.checkNotNull;

/** Factory to create {@link CompletedCheckpointStore} and {@link CheckpointIDCounter}. */
public class KubernetesCheckpointRecoveryFactory implements CheckpointRecoveryFactory {

    private final FlinkKubeClient kubeClient;

    private final Executor executor;

    // Function to get the ConfigMap name for checkpoint. Input is job id, and output is ConfigMap
    // name.
    private final Function<JobID, String> getConfigMapNameFunction;

    private final Configuration configuration;

    @Nullable private final String lockIdentity;

    private final String clusterId;

    private final List<OwnerReference> ownerReferences;

    /**
     * Create a KubernetesCheckpointRecoveryFactory.
     *
     * @param kubeClient Kubernetes client
     * @param configuration Flink configuration
     * @param executor IO executor to run blocking calls
     * @param function Function to get the ConfigMap name for checkpoint.
     * @param lockIdentity Lock identity of current HA service
     */
    private KubernetesCheckpointRecoveryFactory(
            FlinkKubeClient kubeClient,
            Configuration configuration,
            Executor executor,
            Function<JobID, String> function,
            String clusterId,
            @Nullable String lockIdentity) {

        this.kubeClient = checkNotNull(kubeClient);
        this.configuration = checkNotNull(configuration);
        this.executor = checkNotNull(executor);
        this.getConfigMapNameFunction = checkNotNull(function);
        this.lockIdentity = lockIdentity;
        this.clusterId = clusterId;
        this.ownerReferences =
                KubernetesUtils.getHighAvailabilityConfigMapOwnerReferences(configuration);
    }

    @Override
    public CompletedCheckpointStore createRecoveredCompletedCheckpointStore(
            JobID jobID,
            int maxNumberOfCheckpointsToRetain,
            SharedStateRegistryFactory sharedStateRegistryFactory,
            Executor ioExecutor,
            RecoveryClaimMode recoveryClaimMode)
            throws Exception {
        final String configMapName = initializeConfigMap(jobID);

        return KubernetesUtils.createCompletedCheckpointStore(
                configuration,
                kubeClient,
                executor,
                configMapName,
                lockIdentity,
                maxNumberOfCheckpointsToRetain,
                sharedStateRegistryFactory,
                ioExecutor,
                recoveryClaimMode);
    }

    @Override
    public CheckpointIDCounter createCheckpointIDCounter(JobID jobID) throws Exception {
        final String configMapName = initializeConfigMap(jobID);

        return new KubernetesCheckpointIDCounter(kubeClient, configMapName, lockIdentity);
    }

    /**
     * Creates the ConfigMap of the job if it does not exist, and sets the configured owner
     * references. An existing ConfigMap is updated as well, because it could have been created
     * before the owner references were configured. Without configured owner references, the ones of
     * an existing ConfigMap are left alone.
     */
    private String initializeConfigMap(JobID jobID) throws Exception {
        final String configMapName = getConfigMapNameFunction.apply(jobID);
        KubernetesUtils.createConfigMapIfItDoesNotExist(
                kubeClient, configMapName, clusterId, ownerReferences);

        if (!ownerReferences.isEmpty()) {
            kubeClient.checkAndUpdateConfigMap(configMapName, this::updateOwnerReferences).get();
        }
        return configMapName;
    }

    private Optional<KubernetesConfigMap> updateOwnerReferences(KubernetesConfigMap configMap) {
        final ObjectMeta metadata = configMap.getInternalResource().getMetadata();
        if (ownerReferences.equals(metadata.getOwnerReferences())) {
            return Optional.empty();
        }
        metadata.setOwnerReferences(ownerReferences);
        return Optional.of(configMap);
    }

    public static KubernetesCheckpointRecoveryFactory withLeadershipValidation(
            FlinkKubeClient kubeClient,
            Configuration configuration,
            Executor executor,
            String clusterId,
            Function<JobID, String> function,
            String lockIdentity) {
        return new KubernetesCheckpointRecoveryFactory(
                kubeClient, configuration, executor, function, clusterId, lockIdentity);
    }

    public static KubernetesCheckpointRecoveryFactory withoutLeadershipValidation(
            FlinkKubeClient kubeClient,
            Configuration configuration,
            Executor executor,
            String clusterId,
            Function<JobID, String> function) {
        return new KubernetesCheckpointRecoveryFactory(
                kubeClient, configuration, executor, function, clusterId, null);
    }
}
