/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.kubernetes.highavailability;

import org.apache.flink.kubernetes.configuration.KubernetesHighAvailabilityOptions;
import org.apache.flink.kubernetes.configuration.KubernetesLeaderElectionConfiguration;
import org.apache.flink.kubernetes.kubeclient.FlinkKubeClient;
import org.apache.flink.kubernetes.kubeclient.KubernetesConfigMapSharedWatcher;
import org.apache.flink.kubernetes.kubeclient.resources.KubernetesException;
import org.apache.flink.runtime.leaderelection.LeaderElectionDriver;
import org.apache.flink.runtime.leaderelection.LeaderElectionDriverFactory;
import org.apache.flink.util.Preconditions;

import io.fabric8.kubernetes.api.model.OwnerReference;
import io.fabric8.kubernetes.client.KubernetesClientException;

import java.util.Optional;
import java.util.concurrent.Executor;

/** Factory that instantiates a {@link KubernetesLeaderElectionDriver}. */
public class KubernetesLeaderElectionDriverFactory implements LeaderElectionDriverFactory {
    private final FlinkKubeClient kubeClient;

    private final KubernetesLeaderElectionConfiguration kubernetesLeaderElectionConfiguration;

    private final KubernetesConfigMapSharedWatcher configMapSharedWatcher;

    private final Executor watchExecutor;

    public KubernetesLeaderElectionDriverFactory(
            FlinkKubeClient kubeClient,
            KubernetesLeaderElectionConfiguration kubernetesLeaderElectionConfiguration,
            KubernetesConfigMapSharedWatcher configMapSharedWatcher,
            Executor watchExecutor) {
        this.kubeClient = Preconditions.checkNotNull(kubeClient);
        this.kubernetesLeaderElectionConfiguration =
                Preconditions.checkNotNull(kubernetesLeaderElectionConfiguration);
        this.configMapSharedWatcher = Preconditions.checkNotNull(configMapSharedWatcher);
        this.watchExecutor = Preconditions.checkNotNull(watchExecutor);
    }

    @Override
    public KubernetesLeaderElectionDriver create(
            LeaderElectionDriver.Listener leaderElectionListener) throws Exception {
        for (OwnerReference owner :
                kubernetesLeaderElectionConfiguration.getConfigMapOwnerReferences()) {
            checkOwner(owner);
        }
        return new KubernetesLeaderElectionDriver(
                kubernetesLeaderElectionConfiguration,
                kubeClient,
                leaderElectionListener,
                configMapSharedWatcher,
                watchExecutor);
    }

    /**
     * Fails if the owner does not exist, has another uid, or cannot be read. Kubernetes deletes an
     * object if none of its owners exists, so an invalid owner could delete the leader ConfigMap
     * together with the high-availability data that it already contains.
     *
     * <p>The check is done here because, unlike the high-availability services, the driver is only
     * created by processes that take part in the leader election and write the ConfigMap.
     */
    private void checkOwner(OwnerReference owner) throws KubernetesException {
        final String description =
                String.format(
                        "owner %s %s (apiVersion %s, uid %s) configured with '%s'",
                        owner.getKind(),
                        owner.getName(),
                        owner.getApiVersion(),
                        owner.getUid(),
                        KubernetesHighAvailabilityOptions.HA_CONFIG_MAP_OWNER_REFERENCE.key());

        final Optional<String> actualUid;
        try {
            actualUid =
                    kubeClient.getResourceUid(
                            owner.getApiVersion(), owner.getKind(), owner.getName());
        } catch (KubernetesClientException e) {
            throw new KubernetesException(String.format("Cannot read the %s.", description), e);
        }

        if (actualUid.isEmpty()) {
            throw new KubernetesException(String.format("The %s does not exist.", description));
        }
        if (!actualUid.get().equals(owner.getUid())) {
            throw new KubernetesException(
                    String.format("The %s has the uid %s.", description, actualUid.get()));
        }
    }
}
