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

package org.apache.flink.kubernetes.configuration;

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.annotation.docs.Documentation;
import org.apache.flink.configuration.ConfigOption;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.apache.flink.configuration.ConfigOptions.key;

/** The set of configuration options relating to Kubernetes high-availability settings. */
@PublicEvolving
public class KubernetesHighAvailabilityOptions {

    @Documentation.Section(Documentation.Sections.EXPERT_KUBERNETES_HIGH_AVAILABILITY)
    public static final ConfigOption<Duration> KUBERNETES_LEASE_DURATION =
            key("high-availability.kubernetes.leader-election.lease-duration")
                    .durationType()
                    .defaultValue(Duration.ofSeconds(15))
                    .withDescription(
                            "Define the lease duration for the Kubernetes leader election. The leader will "
                                    + "continuously renew its lease time to indicate its existence. And the followers will do a lease "
                                    + "checking against the current time. \"renewTime + leaseDuration > now\" means the leader is alive.");

    @Documentation.Section(Documentation.Sections.EXPERT_KUBERNETES_HIGH_AVAILABILITY)
    public static final ConfigOption<Duration> KUBERNETES_RENEW_DEADLINE =
            key("high-availability.kubernetes.leader-election.renew-deadline")
                    .durationType()
                    .defaultValue(Duration.ofSeconds(15))
                    .withDescription(
                            "Defines the deadline duration when the leader tries to renew the lease. The leader will "
                                    + "give up its leadership if it cannot successfully renew the lease in the given time.");

    @Documentation.Section(Documentation.Sections.EXPERT_KUBERNETES_HIGH_AVAILABILITY)
    public static final ConfigOption<Duration> KUBERNETES_RETRY_PERIOD =
            key("high-availability.kubernetes.leader-election.retry-period")
                    .durationType()
                    .defaultValue(Duration.ofSeconds(5))
                    .withDescription(
                            "Defines the pause duration between consecutive retries. All the contenders, including "
                                    + "the current leader and all other followers, periodically try to acquire/renew the leadership if "
                                    + "possible at this interval.");

    @Documentation.Section(Documentation.Sections.EXPERT_KUBERNETES_HIGH_AVAILABILITY)
    public static final ConfigOption<List<Map<String, String>>> HA_CONFIG_MAP_OWNER_REFERENCE =
            key("high-availability.kubernetes.config-map.owner-reference")
                    .mapType()
                    .asList()
                    .noDefaultValue()
                    .withDescription(
                            "The user-specified owner references to be set to the high-availability "
                                    + "ConfigMaps, which are the ConfigMap of the cluster and the "
                                    + "ConfigMap of each job. When all the owner resources are deleted, "
                                    + "the ConfigMaps will be deleted automatically, including the "
                                    + "pointers to the latest checkpoints of the jobs. To recover the "
                                    + "jobs after the JobManager Deployment is recreated, use an owner "
                                    + "that is not deleted with it. The owner resources must exist "
                                    + "before the cluster starts and must be cluster-scoped or in the "
                                    + "same namespace as the ConfigMaps. The value should be formatted as a "
                                    + "semicolon-separated list of owner references, where each owner "
                                    + "reference is a comma-separated list of `key:value` pairs. E.g., "
                                    + "apiVersion:flink.apache.org/v1beta1,blockOwnerDeletion:true,controller:true,kind:FlinkDeployment,name:flink-app-name,uid:flink-app-uid;"
                                    + "apiVersion:apps/v1,kind:Deployment,name:deploy-name,uid:deploy-uid. "
                                    + "The apiVersion must be the full API version of the owner's kind, "
                                    + "such as apps/v1 for a Deployment, otherwise the garbage collector "
                                    + "cannot resolve the owner and never deletes the ConfigMaps. "
                                    + "If blockOwnerDeletion is true, the OwnerReferencesPermissionEnforcement "
                                    + "admission plugin requires the JobManager's service account to have "
                                    + "the `update` permission on the `finalizers` subresource of the owner. "
                                    + "Without it, the ConfigMaps cannot be written, so the JobManager never "
                                    + "gets the leadership. The owner references are applied to the "
                                    + "ConfigMap of the cluster with a JSON merge patch on every "
                                    + "leadership renewal, and to the ConfigMap of a job when the job is "
                                    + "started or recovered. This replaces all the owner references that "
                                    + "other components have added. Unsetting this option does not "
                                    + "remove the owner references from existing ConfigMaps, they have to "
                                    + "be removed manually. Until they are removed, deleting the old "
                                    + "owners still deletes the ConfigMaps. "
                                    + "At startup, the JobManager checks every owner and fails if one "
                                    + "does not exist, has another uid, or cannot be read, because "
                                    + "Kubernetes would delete the ConfigMaps right after they are created. "
                                    + "The service account of the JobManager therefore needs the `get` "
                                    + "permission on the kind of each owner.");

    /** Not intended to be instantiated. */
    private KubernetesHighAvailabilityOptions() {}
}
