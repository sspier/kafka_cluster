# Deploy to an existing Amazon EKS cluster

This deployment uses Strimzi **1.2.0**, Kafka **4.3.1**, and Aiven RemoteStorageManager **1.1.1**. It creates three broker pods and three controller pods through `KafkaNodePool` resources. Terraform manages the tiered-storage S3 bucket and workload IAM integration; it does not create, replace, or destroy the existing EKS cluster.

## Prerequisites

Use Bash, GNU Make, Python 3, Docker BuildKit, AWS CLI v2, Terraform, Helm 3, and kubectl. On Windows, WSL with Docker Desktop integration is recommended; Git Bash is also supported for the repository scripts. Configure AWS credentials and Kubernetes access for the existing cluster.

The cluster must provide:

- A Kubernetes version supported by Strimzi 1.2.0: **1.30–1.36**, subject to the versions Amazon EKS currently offers.
- At least three schedulable worker nodes with enough capacity for both Kafka roles. Three availability zones are recommended; topology spread uses the zones actually present.
- The Amazon EBS CSI driver with its own workload permissions. The repository creates an encrypted `gp3` StorageClass using `WaitForFirstConsumer` and a `Retain` reclaim policy.
- The EKS Pod Identity Agent on the worker nodes. The Terraform association alone does not install this agent.
- Network access to S3 and EKS Auth, through NAT or appropriate VPC endpoints, and access to the image registry. Restricted networks must permit the Pod Identity credential agent endpoint.

Use the [Strimzi supported-version table](https://strimzi.io/downloads/) and [AWS Pod Identity prerequisites](https://docs.aws.amazon.com/eks/latest/userguide/pod-identities.html) when preparing the cluster. From Strimzi 1.0 onward, the supported custom-resource API is `kafka.strimzi.io/v1`; upgrading an existing older Strimzi installation requires its documented CRD conversion and upgrade procedure.

## Configure the application and Terraform

Create `.env` if it does not exist, then set these values. The bucket must be globally unique and must agree with Terraform. Use a different `S3_PREFIX` for each Kafka cluster and keep it stable for the lifetime of that cluster.

```bash
cp .env.example .env
# Edit .env:
# EKS_CLUSTER_NAME=your-existing-cluster
# S3_BUCKET=your-globally-unique-kafka-bucket
# S3_REGION=us-east-1
# S3_PREFIX=kafka
# KAFKA_NAMESPACE=kafka
# KAFKA_CLUSTER_NAME=kafka
# KAFKA_SERVICE_ACCOUNT_NAME=kafka-kafka
# KAFKA_VOLUME_SIZE=100Gi
# KAFKA_CONTROLLER_VOLUME_SIZE=20Gi
# EKS_RSM_CACHE_DIR=/var/lib/kafka/data-0/tiered-cache

cp terraform/environments/eks/terraform.tfvars.example \
   terraform/environments/eks/terraform.tfvars
# Edit cluster_name, aws_region, namespace, service_account_name,
# bucket_name, and s3_prefix to match .env.
make terraform-init
make terraform-plan
make terraform-apply
```

`service_account_name` must be `<KAFKA_CLUSTER_NAME>-kafka`. Strimzi creates and reconciles that account for all Kafka pods; its Kafka CRD does not offer a custom ServiceAccount name. Pod Identity requires no IAM role annotation on this ServiceAccount. The Aiven plugin uses the AWS SDK default credential chain. Static AWS access keys are neither rendered nor mounted into Kubernetes.

The default verifier Deployment also uses this account so the acceptance tests exercise the same S3 identity as the brokers. The verifier's KafkaUser has broad topic administration permissions for testing. Restrict or remove the verifier after acceptance and create separate application KafkaUsers with scoped topic and group ACLs.

## Build and publish the Strimzi image

Build the `strimzi` Dockerfile target; this preserves Strimzi's startup scripts and installs the pinned Aiven distribution. The local Apache-image target is for Docker Compose.

An existing ECR repository can be used. This example creates an immutable repository if you have not already provisioned one; set the three variables for your account and region.

```bash
export AWS_REGION=us-east-1
export AWS_ACCOUNT_ID=123456789012
export ECR_REPOSITORY=kafka-tiered
aws ecr create-repository --repository-name "$ECR_REPOSITORY" \
  --image-tag-mutability IMMUTABLE --region "$AWS_REGION"

export ECR_REGISTRY="$AWS_ACCOUNT_ID.dkr.ecr.$AWS_REGION.amazonaws.com"
export KAFKA_EKS_IMAGE="$ECR_REGISTRY/$ECR_REPOSITORY:4.3.1-rsm1.1.1-strimzi1.2.0"
aws ecr get-login-password --region "$AWS_REGION" | \
  docker login --username AWS --password-stdin "$ECR_REGISTRY"
docker build --target strimzi -f docker/kafka/Dockerfile \
  -t "$KAFKA_EKS_IMAGE" .
docker push "$KAFKA_EKS_IMAGE"
```

Write the published reference into `.env` as `KAFKA_EKS_IMAGE`. A registry digest is preferred; a versioned tag requires an immutable-tag registry policy. If the worker nodes use a different CPU architecture, build that platform explicitly with `docker buildx build --platform linux/amd64 --target strimzi --push ...`, or publish a tested multi-platform image. EKS worker-node IAM must permit pulling the repository. No image-pull credentials are committed.

## Install, review, and deploy

```bash
aws eks update-kubeconfig --name your-existing-cluster --region us-east-1
kubectl config current-context
kubectl get nodes -L topology.kubernetes.io/zone
make eks-install-operator
bash scripts/eks.sh render > kafka-rendered.json
make eks-deploy
make eks-status
```

The renderer produces a Kubernetes JSON List from the checked-in templates and exported `.env` configuration. The deploy command performs server-side dry-run validation before each application step, waits for Kafka and its verifier to become Ready, and checks bucket access using the verifier's workload credentials. Review `kafka-rendered.json` when changing image references, resources, or storage. This generated manifest contains configuration, but no credentials or private keys.

Both `internal` on 9092 and `client` on 9093 require mutual TLS. In-cluster applications bootstrap through `<cluster>-kafka-bootstrap.<namespace>.svc:9093`; Strimzi advertises the actual broker pod DNS names. The operator separately manages the TLS replication listener `REPLICATION-9091` and the controller listener. Its custom tiered-storage configuration wires the RLMM to that replication listener, including broker TLS credentials. Do not override these operator-owned properties through raw Kafka configuration.

The User Operator issues the `kafka-verifier` certificate. Its Deployment mounts the public cluster CA and the user certificate/key, combines the key and chain into a mode-0600 temporary PEM keystore, and reads `/opt/kafka/verification/client.properties`. The helper needs a restart after its mounted user certificate is renewed:

```bash
kubectl -n kafka rollout restart deployment/kafka-verifier
kubectl -n kafka rollout status deployment/kafka-verifier
```

## Run the same acceptance checks against EKS

```bash
make verify-cluster TARGET=eks
make create-tiered-topic TARGET=eks
make produce TARGET=eks
make verify-tiered-storage TARGET=eks
```

These commands run the bundled Java tools inside the verifier Deployment. The tiered-storage check produces deterministic records into a fresh test topic, waits for S3 objects and actual deletion of old local segments across replicas, consumes old offsets, and compares every value with its expected content. An empty bucket passes deployment connectivity checks but does not pass the tiered-storage verification.

For a cluster configured with `TIERED_STORAGE_ENABLED=false`, run `make verify-cluster TARGET=eks`; the operator deploys Kafka without a RemoteStorageManager and no Pod Identity association is required by the deployment script. Before disabling tiered storage on an existing cluster, follow the topic disable/retention procedure in [tiered-storage.md](tiered-storage.md); changing the broker flag while remote-only topic data remains is unsafe.

## Optional external clients and Prometheus

Set `EKS_EXTERNAL_ENABLED=true` and provide `EKS_EXTERNAL_CIDRS`, such as `10.20.0.0/16`, before running `make eks-deploy`. The cluster must already have the AWS Load Balancer Controller. This creates an **internal** AWS NLB for bootstrap and one for each broker, with IP targets and TLS passthrough. Clients outside EKS need a route to these private addresses, such as a VPN or another connected VPC. The listener still requires the Kafka client certificate and cluster CA; use the advertised external bootstrap address printed by `make eks-status`. An external bootstrap address alone cannot make Kafka reachable: all three advertised broker NLB addresses must also be reachable. See the [controller's service annotations](https://kubernetes-sigs.github.io/aws-load-balancer-controller/latest/guide/service/annotations/).

Kafka JMX metrics are exposed at port 9404 through the `kafka-metrics` Service. If an existing Prometheus Operator is available, install the optional ServiceMonitor:

```bash
bash scripts/eks.sh monitors
```

Configure your Prometheus installation to select its `app.kubernetes.io/part-of=kafka-cluster` label and namespace. The exporter includes partition counts, under-replication and ISR metrics, request latency, local log sizes, Kafka remote uploads/reads/errors, and additional numeric plugin JMX metrics. Local log-size metrics describe used Kafka log bytes; kubelet volume statistics or node-exporter are needed to alert on filesystem capacity and the plugin cache.

`EKS_RSM_CACHE_DIR` defaults to the broker's EBS volume at `/var/lib/kafka/data-0/tiered-cache`. Strimzi's `/tmp` is a small in-memory volume and must not hold the default 1GiB cache. The image startup wrapper creates the cache after volume mounting. Include its size when provisioning `KAFKA_VOLUME_SIZE`.

## Remove the Kafka deployment

```bash
make eks-destroy-kafka
```

This removes Kafka application resources while retaining PVCs, their EBS volumes, the namespace, the StorageClass, the operator, and Terraform-managed S3/IAM resources. It is not a topic-retention operation and does not clean remote objects. Keep Kafka cluster metadata, PVC mappings, and the cluster ID when planning a recovery; recreating a cluster from retained volumes requires a deliberate restore procedure. Delete retained application data only under your storage recovery policy. Terraform's bucket safeguards prevent accidental removal of a populated bucket.
