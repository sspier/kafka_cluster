# Kafka tiered storage on an existing EKS cluster

This Terraform creates a dedicated S3 bucket, its security controls, a prefix-scoped IAM policy, an IAM role and an EKS Pod Identity association. The EKS cluster is a read-only data source. It does not create, update or delete the cluster, its nodes, cluster add-ons, Kubernetes resources or EBS volumes.

The reusable module is `modules/tiered-storage`; the deployable entry point is `environments/eks`. Use Terraform 1.14.3 (recorded in `.terraform-version`) and the exact AWS provider 6.38.0. Provider lock files are committed; use `terraform init -lockfile=readonly` in CI.

## Apply

Prerequisites: an existing EKS cluster in the same account and region as the bucket, the EKS Pod Identity Agent on the Kafka worker nodes, the AWS EBS CSI driver and an authenticated AWS CLI/SDK profile with permission to manage S3, IAM and EKS Pod Identity associations. The executing IAM identity needs `iam:PassRole` for the created workload role. Kafka pods must reach S3 and the Pod Identity agent; private worker subnets need suitable VPC endpoints or NAT.

From the repository root:

```sh
cp terraform/environments/eks/terraform.tfvars.example terraform/environments/eks/terraform.tfvars
# Edit the cluster, region and globally unique bucket name.
aws sts get-caller-identity
terraform -chdir=terraform/environments/eks init
terraform -chdir=terraform/environments/eks validate
terraform -chdir=terraform/environments/eks plan -out=tfplan
terraform -chdir=terraform/environments/eks apply tfplan
terraform -chdir=terraform/environments/eks output
```

The repository's `make terraform-init`, `make terraform-plan` and `make terraform-apply` target this entry point. `terraform.tfvars`, state and saved plans must remain untracked. The default backend is local so the example has no dependency on a pre-existing state bucket. For a shared deployment, configure a separate encrypted, restricted remote backend with state locking before applying; migrate existing state with `terraform init -migrate-state`. Do not reuse the tiered-storage bucket for Terraform state.

Set Kafka's `S3_BUCKET`, `S3_REGION` and `S3_PREFIX` from the Terraform outputs. Defaults bind the association to namespace `kafka` and Strimzi's generated service account `kafka-kafka` for the Kafka resource named `kafka`. Changing the Kafka resource name requires updating `service_account_name`. EKS Pod Identity uses the service account association directly: it needs no IRSA annotation or static AWS access keys. Restart already running Kafka pods after creating an association so the EKS admission webhook injects the container credential settings.

## IAM and prefix boundaries

`s3_prefix` accepts a nonempty literal path such as `kafka` or `production/kafka`, without a leading or trailing slash. The Kafka startup configuration appends `/` before passing the prefix to Aiven. The same normalized prefix must be used by Terraform and Kafka. Aiven concatenates the configured prefix with its object key; it does not insert a separator. Do not change the bucket or prefix on a populated cluster: remote metadata references existing objects.

The workload role grants these permissions:

| Permission | Scope | Use |
| --- | --- | --- |
| `s3:GetObject` | `<bucket>/<prefix>/*` | Read segment chunks, indexes and manifests, including ranged reads. |
| `s3:PutObject` | `<bucket>/<prefix>/*` | Put objects and create, upload parts and complete multipart uploads. |
| `s3:DeleteObject` | `<bucket>/<prefix>/*` | Kafka-controlled remote segment deletion, including DeleteObjects. |
| `s3:AbortMultipartUpload` | `<bucket>/<prefix>/*` | Cancel failed multipart uploads. |
| `s3:ListBucket` | Bucket, conditioned on `<prefix>`, `<prefix>/` or `<prefix>/*` | Operational verification lists only Kafka's objects. |

The pinned Aiven S3 backend does not call ListParts or ListMultipartUploads, so the role omits `s3:ListMultipartUploadParts` and `s3:ListBucketMultipartUploads`. It also omits bucket administration, ACL, object tagging, version deletion and KMS permissions. The default AWS SDK credential chain obtains Pod Identity credentials. Its Java v2 SDK 2.34.7 exceeds AWS's documented Pod Identity minimum of 2.21.30. The role trust policy restricts EKS session request tags to the exact cluster ARN, namespace and service account; session tags must remain enabled.

S3 uses AES-256 server-side encryption, BucketOwnerEnforced ownership, all four public-access protections and a bucket policy denying HTTP. No lifecycle expiration, noncurrent-version expiration or storage-class transition is configured. The only lifecycle action aborts incomplete multipart uploads under the Kafka prefix after seven days. Kafka controls object retention.

Versioning defaults to disabled (`Suspended`) and can be enabled with `enable_versioning=true`. With versioning enabled, Kafka's DeleteObject calls create delete markers: old object versions accumulate and remain billable indefinitely. Suspending versioning later does not remove old versions. Assess that cost before enabling it. The bucket also has `prevent_destroy=true` and `force_destroy=false`; teardown intentionally protects remote Kafka data. `make eks-destroy-kafka` removes Kubernetes workloads, not this bucket or the EKS cluster.

## Verification without AWS

Mock-provider tests perform plan assertions for prefix restrictions, actual allowed operations, Pod Identity trust, public access, encryption and retention. They require the provider schema but make no AWS requests:

```sh
terraform fmt -check -recursive terraform
terraform -chdir=terraform/environments/eks init -backend=false
terraform -chdir=terraform/environments/eks validate
terraform -chdir=terraform/modules/tiered-storage init -backend=false
terraform -chdir=terraform/modules/tiered-storage validate
terraform -chdir=terraform/modules/tiered-storage test
```

AWS integration still requires a real plan/apply and Kafka remote-read test. After apply, inspect the association and bucket with:

```sh
aws eks describe-pod-identity-association \
  --cluster-name YOUR_CLUSTER \
  --association-id "$(terraform -chdir=terraform/environments/eks output -raw pod_identity_association_id)" \
  --region YOUR_REGION
aws s3api get-public-access-block --bucket YOUR_BUCKET --region YOUR_REGION
aws s3api get-bucket-encryption --bucket YOUR_BUCKET --region YOUR_REGION
aws s3api list-objects-v2 --bucket YOUR_BUCKET --prefix kafka/ --region YOUR_REGION
```

The last command uses the operator's AWS credentials; the repository's EKS tiered-storage test additionally proves broker workload credentials and Kafka's remote-read path.

## Sources

- [AWS Pod Identity trust policy and request-tag conditions](https://docs.aws.amazon.com/eks/latest/userguide/pod-id-role.html), [session tags](https://docs.aws.amazon.com/eks/latest/userguide/pod-id-abac.html), [supported SDK versions](https://docs.aws.amazon.com/eks/latest/userguide/pod-id-minimum-sdk.html).
- [Pinned provider Pod Identity schema](https://github.com/hashicorp/terraform-provider-aws/blob/v6.38.0/website/docs/r/eks_pod_identity_association.html.markdown).
- [Aiven v1.1.1 S3 backend](https://github.com/Aiven-Open/tiered-storage-for-apache-kafka/blob/v1.1.1/storage/s3/src/main/java/io/aiven/kafka/tieredstorage/storage/s3/S3Storage.java), [multipart upload implementation](https://github.com/Aiven-Open/tiered-storage-for-apache-kafka/blob/v1.1.1/storage/s3/src/main/java/io/aiven/kafka/tieredstorage/storage/s3/S3UploadOutputStream.java), [object key formatting](https://github.com/Aiven-Open/tiered-storage-for-apache-kafka/blob/v1.1.1/core/src/main/java/io/aiven/kafka/tieredstorage/ObjectKeyFactory.java).
