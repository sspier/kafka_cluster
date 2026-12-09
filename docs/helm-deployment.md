# Kafka with Helm

The application chart is in [`charts/kafka`](../charts/kafka/). Install the pinned
Strimzi 1.2.0 operator separately, then install this chart. Helm manages the Kafka
and node-pool custom resources, verification client, metrics, and optional local
MinIO. Strimzi reconciles the Kafka pods, TLS certificates, Services and generated
`<cluster>-kafka` ServiceAccount.

Local Kubernetes uses no AWS account or paid cloud resources. The existing Docker
Compose stack is separate and remains available. EKS deployment uses paid AWS
infrastructure and is optional; the chart does not create an EKS cluster, IAM
role, or S3 bucket.

## Local Kubernetes with MinIO

Use an existing local Kubernetes cluster, Helm 3, kubectl, Bash, Python, Docker
Linux containers, and GNU Make. Assign at least 8 GiB to Kubernetes and allow
additional capacity if running Compose at the same time. The current host has
approximately 8 GiB of total Windows RAM, 4 GiB assigned to Docker, and no
Kubernetes context. The current local profile plus Strimzi requests 4 GiB before
Kubernetes overhead, so it cannot fit that Docker allocation. Keep the working
Compose setup until sufficient Kubernetes capacity is available; see the
[readiness check](validation.md#local-helm-readiness-check-2026-10-05).
Strimzi 1.2.0 is [tested with Kubernetes 1.30–1.36](https://strimzi.io/downloads/).
A single-node local cluster can use
the profile's preferred anti-affinity; EKS requires separate hosts for each pool.
The local cluster needs a default StorageClass that provisions filesystem PVCs.

Keep the existing `.env` if already configured. On a fresh checkout, copy
`.env.example` to `.env`, set development `MINIO_ROOT_USER` and
`MINIO_ROOT_PASSWORD`, and select a unique `S3_PREFIX` for this Kafka cluster.
These credentials go into an existing Kubernetes Secret, never Helm values.

Build the custom **Strimzi** target and the source-built MinIO image:

```bash
KAFKA_EKS_IMAGE=kafka-tiered-strimzi:4.3.1-rsm1.1.1-strimzi1.2.0 make docker-build-eks
docker build --file docker/minio/Dockerfile \
  --tag kafka-minio:RELEASE.2025-10-15T17-29-55Z .
```

The Compose Apache image is unsuitable for this chart. Make both images available
to Kubernetes. For an existing kind cluster named `kafka-local`, use:

```bash
kind load docker-image --name kafka-local \
  kafka-tiered-strimzi:4.3.1-rsm1.1.1-strimzi1.2.0 \
  kafka-minio:RELEASE.2025-10-15T17-29-55Z
```

Other local clusters may share Docker's images or require their own image import
command. Check `kubectl config current-context` before deployment. The chart does
not create a Kubernetes cluster or change Docker Desktop settings.

```bash
# Default HELM_DEPLOYMENT_MODE=local reads the existing .env.
make helm-lint
make helm-render > .cache/kafka-helm.yaml
make helm-install-operator
make helm-create-minio-secret
make helm-deploy
make helm-status
```

Without GNU Make, run `bash scripts/helm.sh` with `lint`, `render`,
`install-operator`, `create-minio-secret`, `deploy`, or `status` respectively.
The operator installer creates and watches `HELM_NAMESPACE` (defaults to
`KAFKA_NAMESPACE`, normally `kafka`). `HELM_RELEASE_NAME` defaults to
`KAFKA_CLUSTER_NAME`. Local brokers use three combined KRaft nodes, 512 MiB heaps,
10 GiB retained PVCs, and a 128 MiB tiered cache; size storage for your partition
count and retention. `.env` retention settings remain in effect.

The local chart deploys MinIO with a retained PVC. A post-install/post-upgrade Job
uses the same AWS SDK as the brokers to create the bucket idempotently. Kafka
startup and the TLS verifier do not require a bucket before any tiered topic is
created. Deployment waits for Helm resources, the bucket Job, Kafka readiness,
the TLS user and the verifier, then checks bucket access from the verifier.

Run the existing acceptance tests through the Kubernetes verifier:

```bash
TARGET=kubernetes make verify-cluster
TARGET=kubernetes KUBERNETES_S3_ENDPOINT=http://kafka-minio:9000 \
  make verify-tiered-storage
```

If changing namespace or cluster name, set `KAFKA_NAMESPACE` and
`KAFKA_CLUSTER_NAME` to match the Helm deployment and adjust the MinIO endpoint
to `http://<cluster>-minio:9000`. The verifier name remains `kafka-verifier`.
`verify-failover` currently exercises Docker Compose only.

To test ordinary Kafka without an object store, render or deploy a **fresh**
local cluster with `TIERED_STORAGE_ENABLED=false`. The generated values disable
both MinIO and remote storage. Do not disable tiering on an existing cluster
containing remote-enabled topics without the migration described in
[tiered storage](tiered-storage.md).

## EKS with S3

Follow the prerequisites and Terraform workflow in [EKS deployment](eks-deployment.md)
first. Helm replaces the `eks-deploy` manifest step; it does not replace Terraform.
Set `KAFKA_EKS_IMAGE` to a published custom Strimzi image and align `S3_BUCKET`,
`S3_REGION`, `S3_PREFIX`, `KAFKA_NAMESPACE`, `KAFKA_CLUSTER_NAME`, and the
Terraform Pod Identity association. Its ServiceAccount must be
`<KAFKA_CLUSTER_NAME>-kafka`, independent of the Helm release name.

```bash
HELM_DEPLOYMENT_MODE=eks make helm-lint
HELM_DEPLOYMENT_MODE=eks make helm-render > .cache/kafka-helm-eks.yaml
HELM_DEPLOYMENT_MODE=eks make helm-install-operator
HELM_DEPLOYMENT_MODE=eks EKS_CLUSTER_NAME=YOUR_EXISTING_CLUSTER make helm-deploy
TARGET=eks make verify-cluster
TARGET=eks make verify-tiered-storage
```

The EKS profile creates three brokers and three dedicated controllers, gp3
storage, host anti-affinity, zone spread, and mutual TLS. It uses the AWS SDK's
default credential chain and EKS Pod Identity. Static AWS credential Secrets
and MinIO are forbidden in this profile. Set `HELM_CREATE_STORAGE_CLASS=false`
when the named gp3 class is already managed outside this release. Optional
external access remains an internal NLB with explicit allowed IPv4 CIDRs.

## Chart values and upgrades

[`values.yaml`](../charts/kafka/values.yaml) contains the EKS defaults;
[`values-local.yaml`](../charts/kafka/values-local.yaml) supplies local overrides.
The shell commands translate exported `.env` settings into temporary JSON values
and remove the file afterwards. Credentials are excluded. To use Helm directly,
provide explicit values and the existing local Secret:

```bash
helm lint charts/kafka --strict -f charts/kafka/values-local.yaml \
  --set-string minio.existingSecret=kafka-minio-credentials
helm upgrade --install kafka charts/kafka --namespace kafka \
  -f charts/kafka/values-local.yaml \
  --set-string minio.existingSecret=kafka-minio-credentials \
  --wait --timeout 900s
```

Install the operator and create the Secret before this direct installation.
Optional ServiceMonitor settings are under `metrics.serviceMonitor`; an existing
Prometheus Operator is required. Chart versions and replica counts are guarded
by a strict values schema and template checks.

Use a new namespace/cluster for a new Helm deployment. Helm does not automatically
adopt resources already created by `eks-deploy`, kubectl, or another release.
Migrating an existing Kafka cluster requires reviewing ownership and storage;
do not force ownership or recreate its custom resources. Review configuration
changes before upgrading, especially bucket, prefix, storage and topology.
Changing bucket or prefix requires a planned tiered-topic migration; rotating
an existing Secret requires restarting the workloads that read its environment.
The verifier assembles its TLS key and certificate at startup; restart
`deployment/kafka-verifier` after Strimzi renews its KafkaUser Secret. Restrict or
remove this test client's broad topic permissions after acceptance.

**`helm uninstall` leaves Kafka, its node pools, metrics support, and local MinIO
running.** These resources use `helm.sh/resource-policy: keep`, Kafka PVCs have
`deleteClaim: false`, and the MinIO PVC is retained. Uninstall removes the release
record, verifier Deployment and client ConfigMap; the verifier KafkaUser is
retained. Uninstall does not stop resource usage or AWS charges. To stop a
cluster, use a deliberate operator-aware cleanup of its Kafka custom resource;
retained volumes and object storage need separate decisions. Avoid `--atomic`
or automatic rollback on initial installation.

## Validation

```bash
python -m pip install -r tests/static/requirements.txt
python tests/static/check_strimzi_schema.py
python tests/static/check_helm.py --offline
```

The Helm suite runs real lint/template commands, validates official pinned
Strimzi CRDs with unknown-field rejection, tests both profiles with tiering on
and off, and rejects unsafe configuration combinations. It checks packaged
configuration against the existing source files to prevent drift.

`HELM_BIN` selects a native Helm executable. For validation when native Helm is
unavailable, `HELM_DOCKER_IMAGE` selects an **already present** image containing
Helm as its entrypoint. The renderer and test harness run it with no network,
no image pulls, and a read-only repository mount. It supports lint/render only;
deployment requires host Helm and kubeconfig. See the dated
[validation record](validation.md) for the checks actually run on this host.
