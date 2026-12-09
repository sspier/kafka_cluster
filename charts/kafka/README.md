This application chart submits Kafka resources to a separately installed
**Strimzi 1.2.0** operator. It pins Kafka **4.3.1**, KRaft metadata **4.3-IV0**,
and Aiven RemoteStorageManager **1.1.1**. The operator must watch the Helm release
namespace. The chart contains no CRDs, operator subchart, AWS infrastructure,
IAM credentials, or Secret values.

The default EKS profile creates three brokers and three dedicated controllers,
encrypted retained gp3 storage, mutual TLS listeners, a verifier KafkaUser and
Deployment, metrics, and optional ServiceMonitor/private AWS NLB resources.
Associate Pod Identity with `<kafka.name>-kafka` in the release namespace using
the existing Terraform. Use a unique S3 prefix per cluster. Build the custom
`strimzi` Docker target and publish it to an immutable registry tag or digest;
set `kafka.image` to that image. The Apache `local` image target is not suitable
for this chart.

For local Kubernetes, layer `values-local.yaml` over the defaults. It uses three
combined broker/controller nodes, preferred host separation, existing default
storage, and a single MinIO instance with a retained PVC. Allocate **at least
8 GiB** to the Kubernetes cluster before using this profile; the repository's
Docker Compose stack is independent. Build and load both custom images into the
local cluster using its supported image-loading command. Create a Secret in the
release namespace with keys `root-user` and `root-password`, then pass only its
name in `minio.existingSecret`. Never put credential values in a Helm values file
or command line. MinIO is reachable inside the namespace at
`http://<kafka.name>-minio:9000`; no host ports or public Service are created.

For example, after prerequisites are in place:

```bash
# EKS: use a values file containing your custom image and bucket/region/prefix.
helm lint charts/kafka --values my-eks-values.yaml
helm template kafka charts/kafka --namespace kafka --values my-eks-values.yaml
helm upgrade --install kafka charts/kafka --namespace kafka --create-namespace \
  --values my-eks-values.yaml --wait --wait-for-jobs --timeout 15m

# Local Kubernetes: an existing Secret named kafka-minio-credentials is required.
helm template kafka charts/kafka --namespace kafka \
  --values charts/kafka/values-local.yaml \
  --set-string minio.existingSecret=kafka-minio-credentials
helm upgrade --install kafka charts/kafka --namespace kafka --create-namespace \
  --values charts/kafka/values-local.yaml \
  --set-string minio.existingSecret=kafka-minio-credentials \
  --wait --wait-for-jobs --timeout 15m
```

The post-install/post-upgrade bucket initialization Job uses `StorageProbe` and
the same pinned AWS SDK as the plugin. It creates only the local MinIO bucket,
after the MinIO Service is available. It never creates an AWS S3 bucket. In EKS,
brokers and the verifier use the default SDK credential chain with Pod Identity;
no static access-key environment variables or endpoint override are rendered.
Setting `tieredStorage.enabled=false` omits the plugin and RLMM settings, MinIO,
the bucket Job, and local credential references, even with the local values file.

The verifier user has broad topic administration permissions for acceptance
tests. Restrict or remove it after validation and create scoped application
users. Generated client Secrets contain its mutual TLS credentials. Release
namespace and Kafka name are explicit and stable; changing the Helm release
name does not change the Pod Identity ServiceAccount. This chart is intended for
one Kafka cluster per namespace because verifier names are fixed for the existing
repository scripts.

The verifier combines its key and certificate into a restricted PEM file when
the pod starts. Restart `deployment/kafka-verifier` after its KafkaUser TLS Secret
is renewed. In local mode, also restart MinIO and affected Kafka/verifier pods
after rotating values within the existing MinIO credential Secret; environment
variables do not refresh in running containers.

`helm uninstall` **leaves Kafka and MinIO workloads running**. Kafka,
KafkaNodePools, the gp3 StorageClass, supporting metrics resources, KafkaUser,
and local MinIO StatefulSet/Service/PVC use `helm.sh/resource-policy: keep`.
Strimzi data volumes also set `deleteClaim: false`. PVCs and remote objects
therefore survive routine Helm uninstall. Review retained resources, reclaim
policies, and backups before any explicit cleanup; deleting a retained PVC can
still delete its underlying local volume. Avoid `--atomic` and automatic rollback
on the first installation. Helm does not automatically adopt resources deployed
by the existing raw-manifest workflow or another release.

Files under `files/` are byte-for-byte copies of the repository's shared broker,
metrics, and JSON resource templates. Helm edits those objects structurally and
renders native Kubernetes YAML manifests. Repository tests check
copy drift and validate rendered custom resources against checksum-pinned
official Strimzi CRDs. Offline schema validation cannot evaluate Kubernetes CEL
rules or prove operator reconciliation, scheduling, or live tiered reads.
