---
title: Kubernetes HA Services
weight: 3
type: docs
aliases:
  - /deployment/ha/kubernetes_ha.html
---
<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Kubernetes HA Services

Flink's Kubernetes HA services use [Kubernetes](https://kubernetes.io/) for high availability services.

Kubernetes high availability services can only be used when deploying to Kubernetes.
Consequently, they can be configured when using [standalone Flink on Kubernetes]({{< ref "docs/deployment/resource-providers/standalone/kubernetes" >}}) or the [native Kubernetes integration]({{< ref "docs/deployment/resource-providers/native_kubernetes" >}})

## Prerequisites

In order to use Flink's Kubernetes HA services you must fulfill the following prerequisites:

- Kubernetes >= 1.9.
- Service account with permissions to create, edit, delete ConfigMaps. 
  Take a look at how to configure a service account for [Flink's native Kubernetes integration]({{< ref "docs/deployment/resource-providers/native_kubernetes" >}}#rbac) and [standalone Flink on Kubernetes]({{< ref "docs/deployment/resource-providers/standalone/kubernetes" >}}#kubernetes-high-availability-services) for more information. 
- If you set [high-availability.kubernetes.config-map.owner-reference]({{< ref "docs/deployment/config" >}}#high-availability-kubernetes-config-map-owner-reference), the service account also needs the `get` permission on the kind of each owner, and the `update` permission on the `finalizers` of an owner if its owner reference sets `blockOwnerDeletion` to `true`. The JobManager fails to start if it cannot read an owner.


## Configuration

In order to start an HA-cluster you have to configure the following configuration keys:

- [high-availability.type]({{< ref "docs/deployment/config" >}}#high-availability-type) (required): 
The `high-availability.type` option has to be set to `kubernetes`.

```yaml
high-availability.type: kubernetes
```

- [high-availability.storageDir]({{< ref "docs/deployment/config" >}}#high-availability-storagedir) (required): 
JobManager metadata is persisted in the file system `high-availability.storageDir` and only a pointer to this state is stored in Kubernetes.

```yaml
high-availability.storageDir: s3://flink/recovery
```

The `storageDir` stores all metadata needed to recover a JobManager failure.
  
- [kubernetes.cluster-id]({{< ref "docs/deployment/config" >}}#kubernetes-cluster-id) (required):
In order to identify the Flink cluster, you have to specify a `kubernetes.cluster-id`.

```yaml
kubernetes.cluster-id: cluster1337
```

### Example configuration

Configure high availability mode in [Flink configuration file]({{< ref "docs/deployment/config#flink-configuration-file" >}}):

```yaml
kubernetes.cluster-id: <cluster-id>
high-availability.type: kubernetes
high-availability.storageDir: hdfs:///flink/recovery
```

{{< top >}}

## High availability data clean up

To keep HA data while restarting the Flink cluster, simply delete the deployment (via `kubectl delete deployment <cluster-id>`). 
All the Flink cluster related resources will be deleted (e.g. JobManager Deployment, TaskManager pods, services, Flink conf ConfigMap). 
By default, HA related ConfigMaps will be retained because they do not set the owner reference. 
When restarting the cluster, all previously running jobs will be recovered and restarted from the latest successful checkpoint.

### Deleting the HA ConfigMaps with their owners

If you set [high-availability.kubernetes.config-map.owner-reference]({{< ref "docs/deployment/config" >}}#high-availability-kubernetes-config-map-owner-reference), all HA ConfigMaps get the configured owner references, and Kubernetes deletes them once all of their owners are deleted:

- The cluster ConfigMap `<cluster-id>-cluster-config-map` holds the leader information, the execution plans and the applications of the cluster.
- The per-job ConfigMaps `<cluster-id>-<job-id>-config-map` hold the pointers to the latest checkpoints and the checkpoint counter of each job.

The jobs can then no longer be recovered automatically, and a new cluster with the same `<cluster-id>` does not resume from the old checkpoints.
The HA storage directory configured with `high-availability.storageDir` and the checkpoint files are not deleted.

{{< hint warning >}}
If the owner is the JobManager Deployment, `kubectl delete deployment <cluster-id>` also deletes the HA ConfigMaps, so restarting the cluster that way does not recover the previously running jobs.
To keep the HA data in this case, use an owner that outlives the Deployment, such as the custom resource that an operator creates the Deployment from.

If an owner is deleted with `--cascade=foreground`, Kubernetes deletes the HA ConfigMaps before the owner, even if finalizers still block the deletion of the owner.
{{< /hint >}}

{{< top >}} 
