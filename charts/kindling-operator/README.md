# Kindling Operator

Run models on your Kubernetes GPUs. Pin a model to specific nodes with `kubectl`, or connect to the [Kindling portal](https://app.kindlingai.dev/kubernetes) to choose a model and replica count. For portal deployments, Kindling finds nodes with enough free memory, replaces failed replicas and balances requests across them.

## Before you install

- Use Kubernetes 1.29 or later and Helm with OCI support. You need permission to install CRDs and cluster roles.
- Choose a dedicated namespace. The operator labels it for privileged workloads. Node services use host storage and host networking. Review the [network and security requirements](https://github.com/kindlingai/kindling-operator/blob/main/docs/security.md) before installing.
- Identify the GPU nodes you want to use and check which GPU resources they advertise. Without an `inferenceSelector` or a manual node class, Kindling reports discovered GPUs in status without joining nodes.

## Start without a Kindling account

Label the GPU workers you want to join (for example `kubectl label node worker-1 kindlingai.dev/inference=true`). See [GPU access and device plugins](https://github.com/kindlingai/kindling-operator/blob/main/docs/node-classes.md) for AMD, runtime access, sharing, RDMA and manual classes.

Save as `values.yaml`:

```yaml
cluster:
  discovery:
    inferenceSelector:
      matchLabels:
        kindlingai.dev/inference: "true"
```

```sh
helm install kindling-operator oci://ghcr.io/kindlingai/charts/kindling-operator \
  --namespace kindling-system --create-namespace -f values.yaml
kubectl get kindlingcluster default
kubectl get kindlingnodes
```

Check that your GPU nodes appear. If the list is empty, compare `kubectl get nodes --show-labels` with your selector. The chart does not start a model by default.

## Run a model

- **With kubectl:** [Create a KindlingModel](https://github.com/kindlingai/kindling-operator/blob/main/docs/install.md#offline) with the model recipe and node names. Use [KindlingWeights](https://github.com/kindlingai/kindling-operator/blob/main/docs/model-store.md) to prefetch weights or share a NAS cache.
- **With the portal:** [Connect the cluster](https://github.com/kindlingai/kindling-operator/blob/main/docs/install.md#portal) and store its token in a Kubernetes Secret, not in `values.yaml`. Expose the portal-mode `kindling-gateway` Service with `gateway.ingress`, `gateway.httpRoute`, or `cluster.gateway.serviceType`. Models you pinned with `kubectl` stay under your control and keep their own Services.

## Upgrade or remove

Use `helm upgrade` with your values file and the desired chart version. To keep channel updates from restarting running models outside a schedule, set [`cluster.maintenance`](https://github.com/kindlingai/kindling-operator/blob/main/docs/install.md#maintenance-windows). `helm uninstall` leaves the CRDs, cluster object and managed workloads in place. To remove the workloads too, follow the [uninstall steps](https://github.com/kindlingai/kindling-operator/blob/main/docs/install.md#uninstall) **before** uninstalling the operator.
