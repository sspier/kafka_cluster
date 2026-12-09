```mermaid
flowchart LR
  subgraph LOCAL
    LC[Producer / Consumer] --> LK[3 Kafka KRaft brokers\ncombined controllers]
    LK --> LV[Local Kafka volumes]
    LK --> LR[Aiven RemoteStorageManager] --> M[MinIO]
  end
  subgraph AWS
    AC[Producer / Consumer] --> E[EKS: Strimzi]
    E --> AK[3 Kafka brokers]
    E --> C[3 dedicated KRaft controllers]
    AK --> V[EBS gp3 local storage]
    AK --> AR[Aiven RemoteStorageManager] --> S[S3 via Pod Identity]
  end
```

# Apache Kafka with tiered storage

Apache Kafka **4.3.1**, KRaft only, exactly three brokers, RF=3 and min ISR=2.
Compose uses combined controllers; EKS uses Strimzi **1.2.0**, three dedicated
controllers, TLS/mTLS listeners, EBS and workload identity. Aiven **1.1.1** performs
Kafka KIP-405 segment upload and remote fetch; no file-copy simulation or Confluent
libraries are shipped. Optional Confluent and ZooKeeper integrations bundled in
the upstream archive are removed and the standard Kafka/S3 path is linkage-checked.

Version/configuration sources were checked against [Kafka 4.3 docs](https://kafka.apache.org/43/configuration/tiered-storage-configs/),
[Strimzi supported versions](https://strimzi.io/downloads/) and the
[Aiven 1.1.1 release](https://github.com/Aiven-Open/tiered-storage-for-apache-kafka/releases/tag/v1.1.1).
Aiven does not explicitly certify this Kafka version: the image checks class
loading/configuration and the live remote-read suite is the compatibility gate.

Start locally (Docker Linux containers, GNU Make, Bash, Python; about 8 GiB free
Docker memory):

```bash
cp .env.example .env
# Set MINIO_ROOT_USER and MINIO_ROOT_PASSWORD in .env; no secrets are supplied.
make local-up
make verify-cluster
make create-tiered-topic
make produce
make consume
make verify-tiered-storage
make verify-failover
```

Host bootstrap: `localhost:19092,localhost:29092,localhost:39092`; Compose
bootstrap: `kafka-1:9092,kafka-2:9092,kafka-3:9092`. Local PLAINTEXT is bound to
loopback and intended for isolated development. `TIERED_STORAGE_ENABLED=false`
starts Kafka without MinIO; follow the documented topic migration before disabling
it on a cluster containing tiered topics. `make local-down` retains volumes;
`make local-reset` warns and requires `DELETE` before deleting data.

Deploy to an **existing** EKS cluster:

```bash
cp terraform/environments/eks/terraform.tfvars.example terraform/environments/eks/terraform.tfvars
# Set cluster_name, aws_region, bucket_name; align .env S3_* and namespace/SA.
make terraform-init
make terraform-plan
make terraform-apply
aws eks update-kubeconfig --name YOUR_CLUSTER --region YOUR_REGION
# Set KAFKA_EKS_IMAGE to your versioned registry tag in .env.
make docker-build-eks
docker push YOUR_REGISTRY/kafka:4.3.1-rsm1.1.1-strimzi1.2.0
make eks-install-operator
EKS_CLUSTER_NAME=YOUR_CLUSTER make eks-deploy
make eks-status
TARGET=eks make verify-cluster
TARGET=eks make verify-tiered-storage
```

The existing cluster needs EBS CSI and Pod Identity Agent add-ons, at least three
worker nodes, available zone capacity, and registry pull access. Terraform creates
the private encrypted S3 bucket, prefix-scoped IAM policy, role and Pod Identity
association; it does not create or destroy EKS. No static AWS keys are used in
Kubernetes. Optional external TLS uses an internal NLB and requires its controller
and an allowed CIDR list. Full details: [EKS deployment](docs/eks-deployment.md).

`make verify-tiered-storage` creates a fresh RF=3 topic, writes deterministic
records, checks topic-scoped objects and healthy remote metadata, waits for Kafka's
earliest local offset to advance and old segment files to disappear on **all three**
replicas, then consumes from offset zero and compares every byte. It exits nonzero
on failure and saves evidence in `.artifacts/`. Objects alone cannot pass this test.
The aggressive segment/retention values are confined to demo/test topics.

Helm deployment is also available through [`charts/kafka`](charts/kafka/), with
local Kubernetes + MinIO and EKS + S3 profiles. `make helm-lint` and
`make helm-render` validate the local profile without a cluster or AWS account.
Follow [Helm deployment](docs/helm-deployment.md) for image loading, operator
installation, Secret setup, deployment and verification. Local Kubernetes needs
at least 8 GiB of cluster memory. EKS is optional and uses paid AWS resources.
Helm uninstall retains the Kafka and MinIO workloads and their data.

The repository separates [Docker](docker/), [Helm](charts/kafka/), [Kubernetes](kubernetes/),
[Terraform](terraform/README.md), [shared configuration](config/), and
[verification tools](tests/integration/java/). JMX Prometheus metrics are exposed
locally and via a Kubernetes Service; ServiceMonitor is optional. No Prometheus
or Grafana deployment is required.

See [architecture](docs/architecture.md), [local setup](docs/local-development.md),
[tiered storage](docs/tiered-storage.md), [troubleshooting](docs/troubleshooting.md),
and [validation results](docs/validation.md). Run `make help` for all commands and
`make check` for offline configuration checks. Live tests are available in CI.
Local upload, eviction, remote-read, failover and disabled-tiering acceptance
passed. EKS manifests and Terraform passed static checks; live EKS acceptance
must be run against your cluster before production use.
