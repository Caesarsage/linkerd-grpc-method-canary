# Method-aware gRPC canary with GRPCRoute, Linkerd, and Argo Rollouts

The demo behind the article. It canaries one gRPC method (`CreateOrder`) inside the mesh, and rolls back automatically when Linkerd's metrics show that method failing.

The step-by-step walkthrough is in the article. This README will get the full instructions once the article is published.

## Tested versions

| Component                            | Version                                                        |
| ------------------------------------ | -------------------------------------------------------------- |
| Kubernetes (kind 0.33)               | v1.37.0                                                        |
| Buoyant Enterprise for Linkerd (BEL) | enterprise-2.20.7                                              |
| Gateway API CRDs                     | v1.6.3 (standard channel)                                      |
| Argo Rollouts                        | v1.11.0 (Helm chart 2.44.0)                                    |
| Gateway API plugin for Argo Rollouts | v0.18.0                                                        |
| Prometheus                           | v3.17.0 (Helm chart `prometheus-community/prometheus` 31.3.1) |

## How it works, in short

- The client calls the `orders` Service. Two GRPCRoutes are attached to that Service, and Linkerd's proxy on the client side picks one per request.
- `orders-create-order` matches only `CreateOrder` and splits it between the stable and canary Services by weight. `orders-default` sends everything else to stable.
- Argo Rollouts runs the release in steps. At each step its Gateway API plugin rewrites the two weights on `orders-create-order`. It never touches `orders-default`.
- While the release runs, Argo Rollouts asks Prometheus how `CreateOrder` is doing on the canary, using metrics the Linkerd proxies record. If the answer is bad, it aborts and the weights go back to 100 / 0.

## What you need

Docker, kind, kubectl, Helm, and the Argo Rollouts kubectl plugin. BEL needs a license key, which is free from the Buoyant portal at https://enterprise.buoyant.io/. Keep the key out of the repo.

## What is in this repo

| Path                                 | What it is                                                                                                           |
| ------------------------------------ | -------------------------------------------------------------------------------------------------------------------- |
| `app/`                               | The demo gRPC service (`orders.v1.OrderService`) and a traffic client, in Go                                         |
| `platform/prometheus-values.yaml`    | Helm values: a Prometheus that scrapes only the Linkerd proxies                                                      |
| `platform/argo-rollouts-values.yaml` | Helm values: plugin loaded from an init container, provider RBAC turned off                                          |
| `k8s/00-namespace.yaml`              | The meshed `orders` namespace                                                                                        |
| `k8s/01-services.yaml`               | The parent, stable, and canary Services                                                                              |
| `k8s/02-grpcroutes.yaml`             | One GRPCRoute for `CreateOrder` (the canaried one) and a catch-all for everything else                               |
| `k8s/03-rbac.yaml`                   | The only route access Argo Rollouts gets: get and update on GRPCRoutes in `orders`                                   |
| `k8s/04-analysistemplate.yaml`       | Request volume, success rate (against a 99% floor and against stable) and p99 latency for one route's canary backend |
| `k8s/05-rollout.yaml`                | The Rollout: 5%, 25%, 50%, 100%, with the analysis running in the background                                         |
| `k8s/06-client.yaml`                 | Steady traffic: 20 `GetOrder`, 5 `ListOrders`, 20 `CreateOrder` calls a second                                       |
| `experiments/`                       | Test files for the extra checks: circuit breaker, regex match, header-only match, three-rule route, open streams     |
