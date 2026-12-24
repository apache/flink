---
title: Kubernetes 高可用服务
weight: 3
type: docs
aliases:
  - /zh/deployment/ha/kubernetes_ha.html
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

# Kubernetes 高可用服务

Flink 的 Kubernetes 高可用模式使用 [Kubernetes](https://kubernetes.io/) 提供高可用服务。

Kubernetes 高可用服务只能在部署到 Kubernetes 时使用。因此，当使用 [在 Kubernetes 上单节点部署 Flink]({{< ref "docs/deployment/resource-providers/standalone/kubernetes" >}}) 或 [Flink 原生 Kubernetes 集成]({{< ref "docs/deployment/resource-providers/native_kubernetes" >}}) 两种模式时，可以对它们进行配置。

## 准备

为了使用 Flink 的 Kubernetes 高可用服务，你必须满足以下先决条件:

- Kubernetes >= 1.9.
- 具有创建、编辑、删除 ConfigMaps 权限的服务帐户。想了解更多信息，请查看如何在 [Flink 原生 Kubernetes 集成]({{< ref "docs/deployment/resource-providers/native_kubernetes" >}}#rbac) 和 [在 Kubernetes 上单节点部署 Flink]({{< ref "docs/deployment/resource-providers/standalone/kubernetes" >}}#kubernetes-high-availability-services) 两种模式中配置服务帐户。
- If you set [high-availability.kubernetes.config-map.owner-reference]({{< ref "docs/deployment/config" >}}#high-availability-kubernetes-config-map-owner-reference), the service account also needs the `get` permission on the kind of each owner, and the `update` permission on the `finalizers` of an owner if its owner reference sets `blockOwnerDeletion` to `true`. The JobManager fails to start if it cannot read an owner.


## 配置

为了启用高可用集群（HA-cluster），你必须设置以下配置项:

- [high-availability.type]({{< ref "docs/deployment/config" >}}#high-availability-type) (必要的):
`high-availability.type` 选项必须设置为 `kubernetes`.

```yaml
high-availability.type: kubernetes
```

- [high-availability.storageDir]({{< ref "docs/deployment/config" >}}#high-availability-storagedir) (必要的):
JobManager 元数据持久化到文件系统 `high-availability.storageDir` 配置的路径中，并且在 Kubernetes 中只能有一个目录指向此位置。

```yaml
high-availability.storageDir: s3://flink/recovery
```

  `storageDir` 存储要从 JobManager 失败恢复时所需的所有元数据。

- [kubernetes.cluster-id]({{< ref "docs/deployment/config" >}}#kubernetes-cluster-id) (必要的):
为了识别 Flink 集群，你必须指定 `kubernetes.cluster-id`。

```yaml
kubernetes.cluster-id: cluster1337
```

### 配置示例

在 [Flink 配置文件]({{< ref "docs/deployment/config#flink-配置文件" >}}) 中配置高可用模式:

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
