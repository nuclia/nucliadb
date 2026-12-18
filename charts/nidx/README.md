# nidx

![Version: 99999.99999.99999](https://img.shields.io/badge/Version-99999.99999.99999-informational?style=flat-square) ![AppVersion: 99999.99999.99999](https://img.shields.io/badge/AppVersion-99999.99999.99999-informational?style=flat-square)

nidx chart

**Homepage:** <https://nuclia.com>

## Maintainers

| Name | Email | Url |
| ---- | ------ | --- |
| Nuclia | <nucliadb@nuclia.com> |  |

## Source Code

* <https://github.com/nuclia/nucliadb>

## Values

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| imagePullPolicy | string | `"IfNotPresent"` | Image pull policy |
| imagePullSecrets | list | `[]` | Secrets used to pull images from private registries (e.g. [{name: my-registry}]) |
| containerRegistry | string | `"CONTAINER_REGISTRY_TO_REPLACE"` | Container registry (e.g. docker.io/nuclia) |
| image | string | `"IMAGE_TO_REPLACE"` | Image name (without registry eg. nidx:latest) |
| env | object | `{}` | Global environment variables to add to all containers |
| envFrom | object | `{}` | Global environment variables mount to add to all containers |
| podAnnotations | object | `{}` | Global pod annotations to add to all pods |
| podLabels | object | `{"nidxMetrics":"enabled"}` | Global pod labels to add to all pods |
| maintenance | bool | `false` | Enable maintenance mode, which disables writes while keeping searchers active |
| api.replicas | int | `2` | Number of replicas for the API deployment |
| api.nodeSelector | object | `{}` | Node selector for the API pods |
| api.topologySpreadConstraints | list | `[]` | Topology spread constraints for the API pods |
| api.podAnnotations | object | `{}` | Pod annotations to add to the API pods |
| api.podLabels | object | `{}` | Pod labels to add to the API pods |
| api.serviceAccount.create | bool | `false` | Whether to create a new service account |
| api.serviceAccount.name | string | `"default"` | Name of the service account to use |
| api.serviceAccount.labels | object | `{}` | Additional service account labels |
| api.serviceAccount.annotations | object | `{}` | Additional service account annotations |
| api.affinity | object | `{}` | Affinity settings for the API pods |
| api.tolerations | list | `[]` | Tolerations for the API pods |
| api.livenessProbe | object | `{"exec":{"command":["nidx","ctl","alive"]}}` | Liveness probe for the API container. Any field can be overridden (e.g. timeoutSeconds, periodSeconds, failureThreshold); unset fields use the Kubernetes defaults (1s timeout, 10s period, 3 failures) |
| api.readinessProbe | object | `{}` | Readiness probe for the API container, disabled when empty, e.g. {exec: {command: ["nidx", "ctl", "ready"]}} |
| api.startupProbe | object | `{}` | Startup probe for the API container, disabled when empty. Liveness and readiness probes only start once it succeeds, e.g. {exec: {command: ["nidx", "ctl", "alive"]}, periodSeconds: 10, failureThreshold: 30} |
| api.pdb.enabled | bool | `true` | Enable or disable the PodDisruptionBudget for the API |
| api.pdb.maxUnavailable | int | `1` | Maximum number of unavailable API pods during disruptions |
| api.service.enabled | bool | `true` | Enable or disable the API service |
| api.service.type | string | `"ClusterIP"` | Service type for the API |
| api.service.labels | object | `{}` | Additional labels for the API service |
| api.service.annotations | object | `{}` | Annotations for the API service |
| indexer.podAnnotations | object | `{}` | Pod annotations to add to the indexer pods |
| indexer.podLabels | object | `{}` | Pod labels to add to the indexer pods |
| indexer.serviceAccount.create | bool | `false` | Whether to create a new service account |
| indexer.serviceAccount.name | string | `"default"` | Name of the service account to use |
| indexer.serviceAccount.labels | object | `{}` | Additional service account labels |
| indexer.serviceAccount.annotations | object | `{}` | Additional service account annotations |
| indexer.livenessProbe | object | `{"exec":{"command":["nidx","ctl","alive"]}}` | Liveness probe for the indexer container. Any field can be overridden (e.g. timeoutSeconds, periodSeconds, failureThreshold); unset fields use the Kubernetes defaults (1s timeout, 10s period, 3 failures) |
| indexer.readinessProbe | object | `{}` | Readiness probe for the indexer container, disabled when empty, e.g. {exec: {command: ["nidx", "ctl", "ready"]}} |
| indexer.startupProbe | object | `{}` | Startup probe for the indexer container, disabled when empty. Liveness and readiness probes only start once it succeeds, e.g. {exec: {command: ["nidx", "ctl", "alive"]}, periodSeconds: 10, failureThreshold: 30} |
| scheduler.podAnnotations | object | `{}` | Pod annotations to add to the scheduler pods |
| scheduler.podLabels | object | `{}` | Pod labels to add to the scheduler pods |
| scheduler.serviceAccount.create | bool | `false` | Whether to create a new service account |
| scheduler.serviceAccount.name | string | `"default"` | Name of the service account to use |
| scheduler.serviceAccount.labels | object | `{}` | Additional service account labels |
| scheduler.serviceAccount.annotations | object | `{}` | Additional service account annotations |
| scheduler.livenessProbe | object | `{"exec":{"command":["nidx","ctl","alive"]}}` | Liveness probe for the scheduler container. Any field can be overridden (e.g. timeoutSeconds, periodSeconds, failureThreshold); unset fields use the Kubernetes defaults (1s timeout, 10s period, 3 failures) |
| scheduler.readinessProbe | object | `{}` | Readiness probe for the scheduler container, disabled when empty, e.g. {exec: {command: ["nidx", "ctl", "ready"]}} |
| scheduler.startupProbe | object | `{}` | Startup probe for the scheduler container, disabled when empty. Liveness and readiness probes only start once it succeeds, e.g. {exec: {command: ["nidx", "ctl", "alive"]}, periodSeconds: 10, failureThreshold: 30} |
| worker.podAnnotations | object | `{}` | Pod annotations to add to the worker pods |
| worker.podLabels | object | `{}` | Pod labels to add to the worker pods |
| worker.serviceAccount.create | bool | `false` | Whether to create a new service account |
| worker.serviceAccount.name | string | `"default"` | Name of the service account to use |
| worker.serviceAccount.labels | object | `{}` | Additional service account labels |
| worker.serviceAccount.annotations | object | `{}` | Additional service account annotations |
| worker.livenessProbe | object | `{"exec":{"command":["nidx","ctl","alive"]}}` | Liveness probe for the worker container. Any field can be overridden (e.g. timeoutSeconds, periodSeconds, failureThreshold); unset fields use the Kubernetes defaults (1s timeout, 10s period, 3 failures) |
| worker.readinessProbe | object | `{}` | Readiness probe for the worker container, disabled when empty, e.g. {exec: {command: ["nidx", "ctl", "ready"]}} |
| worker.startupProbe | object | `{}` | Startup probe for the worker container, disabled when empty. Liveness and readiness probes only start once it succeeds, e.g. {exec: {command: ["nidx", "ctl", "alive"]}, periodSeconds: 10, failureThreshold: 30} |
| searcher.replicas | int | `2` | Number of replicas for the searcher deployment |
| searcher.nodeSelector | object | `{}` | Node selector for the searcher pods |
| searcher.podAnnotations | object | `{}` | Pod annotations to add to the searcher pods |
| searcher.podLabels | object | `{}` | Pod labels to add to the searcher pods |
| searcher.topologySpreadConstraints | list | `[]` | Topology spread constraints for the searcher pods |
| searcher.serviceAccount.create | bool | `false` | Whether to create a new service account |
| searcher.serviceAccount.name | string | `"default"` | Name of the service account to use |
| searcher.serviceAccount.labels | object | `{}` | Additional service account labels |
| searcher.serviceAccount.annotations | object | `{}` | Additional service account annotations |
| searcher.affinity | object | `{}` | Affinity settings for the searcher pods |
| searcher.tolerations | list | `[]` | Tolerations for the searcher pods |
| searcher.livenessProbe | object | `{"exec":{"command":["nidx","ctl","alive"]}}` | Liveness probe for the searcher container. Any field can be overridden (e.g. timeoutSeconds, periodSeconds, failureThreshold); unset fields use the Kubernetes defaults (1s timeout, 10s period, 3 failures) |
| searcher.readinessProbe | object | `{"exec":{"command":["nidx","ctl","ready"]}}` | Readiness probe for the searcher container. Any field can be overridden (e.g. timeoutSeconds, periodSeconds, failureThreshold); unset fields use the Kubernetes defaults (1s timeout, 10s period, 3 failures) |
| searcher.startupProbe | object | `{}` | Startup probe for the searcher container, disabled when empty. Liveness and readiness probes only start once it succeeds. `nidx ctl ready` succeeds after the initial index sync, so failureThreshold * periodSeconds must cover the time it takes to download the searcher's shards, e.g. {exec: {command: ["nidx", "ctl", "ready"]}, periodSeconds: 10, failureThreshold: 90} |
| searcher.pdb.enabled | bool | `true` | Enable or disable the PodDisruptionBudget for the searcher |
| searcher.pdb.maxUnavailable | int | `1` | Maximum number of unavailable searcher pods during disruptions |
| searcher.rbac.enabled | bool | `true` | Enable or disable RBAC for the searcher |
| searcher.service.enabled | bool | `true` | Enable or disable the searcher service |
| searcher.service.type | string | `"ClusterIP"` | Service type for the searcher |
| searcher.service.labels | object | `{}` | Additional labels for the searcher service |
| searcher.service.annotations | object | `{}` | Annotations for the searcher service |
| searcher.headlessService.enabled | bool | `false` | Create a headless Service for the searchers. Only useful with a service mesh and SEARCHER__SHARD_PARTITIONING__METHOD=kubernetes: it gives the mesh the searcher pod IPs so searcher-to-searcher traffic gets mTLS. |
| searcher.headlessService.labels | object | `{}` | Additional labels for the headless searcher service |
| searcher.headlessService.annotations | object | `{}` | Annotations for the headless searcher service |

----------------------------------------------
Autogenerated from chart metadata using [helm-docs v1.14.2](https://github.com/norwoodj/helm-docs/releases/v1.14.2)
