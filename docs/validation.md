# Validation record

Implementation was checked on 2026-10-01 using Windows, Git Bash, JDK 21,
Python 3.14.2, Terraform 1.14.3, Docker Desktop and Linux containers. GNU Make
was absent, so local Make recipes were executed via their exact Bash scripts.
The ignored local `.env` contains generated development MinIO credentials and
512MiB broker heaps for this host's approximately 4GiB Docker memory allocation.
The committed defaults remain 1GiB broker heaps and recommend 8GiB Docker memory.

## Full local revalidation: 2026-10-05

All checks passed again using the retained local cluster. Docker Desktop was
started, the local Kafka/MinIO and Strimzi image targets built, and disposable
runtime plugin checks succeeded for both Kafka images. No AWS account APIs,
Terraform plans/applies, image pushes, or cloud deployments were performed.

- Offline repository checks: 11/11; cached official Strimzi schema combinations:
  4/4; Terraform formatting, both configurations, and mock security tests: 5/5.
- Healthy three-broker startup, status/description, RF=3/ISR=3 and 300 exact
  cluster-test records. A fresh six-partition topic also produced and consumed
  12,000 4096-byte records exactly.
- Fresh `tiered-verify-1791223082-551`: topic-scoped MinIO objects, healthy 50-partition
  remote metadata, global-start=0/local-start=3773, physical deletion of the
  base-zero segment on every replica, and 12,000 exact reads from offset zero.
- Controlled failure of broker/controller 2: reads and another 300 `acks=all`
  writes succeeded with two ISR; all 600 records matched, and ISR recovered to 3.
- All three host CLIENT bootstrap addresses passed independently. A native host
  consumer read all 12,000 verification records exactly.
- Tiering disabled in a fresh disposable project: three healthy brokers,
  RF=3/ISR=3, ordinary producer/consumer checks, 300 4096-byte records, blank
  object-store credentials, and no MinIO service or running original MinIO.
- Only the disposable project's containers and volumes were removed. The original
  Kafka/MinIO volumes were retained and the tiered cluster restored.
- After container recreation, global-start remained 0 while local-start reached
  12000. All 12,000 original records were read exactly through Kafka, with the
  entire test range below the local start. Prometheus reported positive remote
  fetch bytes, zero under-replicated partitions on all brokers, and disk/request
  metrics at all three endpoints.

The restored startup logs included three transient `NotControllerException`
registration errors during a controller election. Subsequent logs confirmed
successful registration; the stable-runtime log check found no error/fatal,
class-loading or out-of-memory messages. No configuration changes were needed.

The original three Kafka brokers and MinIO are healthy and running. Runtime
logs, metrics and restoration evidence are in ignored
`.artifacts/validation-20261005/`; tiered proof is also retained in
`.artifacts/tiered-verify-1791223082-551.txt`. GNU Make remains unavailable on this
host, so its exact Bash recipes were executed.

## Helm validation: 2026-10-05

The new application chart passed all 10 Helm test groups using Helm 3.19.4 and
the cached, checksum-pinned official Strimzi 1.2.0 CRDs. Checks cover EKS and
local Kubernetes with tiering enabled/disabled, TLS and role topology, Pod Identity
and Secret references, bucket-hook configuration, private external access,
invalid values, environment-renderer integration, and packaged source-file drift.
All 11 existing repository checks passed again after the script changes. CI now
installs checksum-pinned Helm and runs the chart checks alongside the existing
schema tests.

The Bash Helm wrapper rendered all four mode/tiering combinations successfully;
container cache paths were preserved through Git Bash, and its temporary values
were removed. Rendered evidence is under ignored
`.artifacts/helm-validation-20261005/`. The same Git Bash environment preservation
was applied to the existing EKS manifest renderer.

Windows Application Control blocked the installed native Helm executable. Tests
therefore used an isolated Docker runner built from the official Linux archive,
whose SHA-256 was verified as
`759c656fbd9c11e6a47784ecbeac6ad1eb16a9e76d202e51163ab78504848862`.
Runner containers used a read-only repository mount, no network, no image pulls,
and were removed after each command. No application policy was changed.

No Kubernetes context is configured on this host. The chart was not installed
into a live Kubernetes cluster, so operator reconciliation, admission/CEL,
scheduling, and tiered reads through the Helm deployment still need live
acceptance. The earlier Docker Compose remote-read results remain separate.
The existing Compose cluster was preserved; no AWS APIs, provisioning, or paid
cloud deployment was performed.

### Local Helm readiness check: 2026-10-05

A follow-up read-only check found approximately 8 GiB of total Windows RAM,
3.75 GiB available to Docker, and no configured Kubernetes contexts. The three
Kafka brokers and MinIO remained healthy; their combined measured memory use
was approximately 2.2 GiB. No containers were stopped and no cluster was created.

The default local Helm application and Strimzi Cluster Operator request 4 GiB
before Kubernetes and the Kafka entity operators. They cannot fit within the
current Docker allocation, even if Compose is stopped. The documented 8 GiB
Kubernetes recommendation therefore remains in effect. A smaller experimental
profile would require reducing heaps and resource requests, accounting for the
User Operator and other overhead, and live acceptance testing. It has not been
implemented or validated; the existing Compose setup remains the working local
deployment.

## Initial validation: 2026-10-01

Passed:

- Offline configuration suite: 11 tests, including invalid inputs, tiering on/off,
  TLS, replica topology, shared-image build paths, Bash/Python syntax and the
  assembled plugin's checksum/no-Confluent audit.
- Official checksum-pinned Strimzi 1.2.0 Kafka/KafkaNodePool/KafkaUser schema
  validation with unknown-field rejection, for all four tiering/external-listener
  enabled/disabled combinations.
- Terraform formatting, provider/schema validation and all five mocked security
  and retention tests. Exact AWS provider 6.38.0 and signed lock checksums used.
- Native Java compilation against Kafka 4.3.1 clients/storage SPI; Aiven 1.1.1
  filtered runtime construction and configuration using Kafka's child-first loader.
- Local Kafka and source-built MinIO images; Strimzi image build and plugin gate.
- Local healthy startup with exactly three brokers and a successfully initialized
  MinIO bucket.
- Cluster acceptance: RF=3, ISR=3, topic creation, 300 acknowledged writes and
  byte-exact reads.
- `tiered-demo`: six partitions, tiering enabled, 12,000 4096-byte records produced
  and consumed exactly.
- Remote storage acceptance on fresh `tiered-verify-1790860034-22515`: objects
  appeared beneath its MinIO prefix, all 50 metadata partitions were RF=3/ISR=3,
  global-start stayed zero while local-start advanced to 5031 then 8300, the
  base-zero segment disappeared physically from all three replicas, and every
  one of 12,000 records was fetched through Kafka from offset zero and compared.
- Repeated remote storage acceptance with the final image on fresh
  `tiered-verify-1790861027-29233`: all replicas lost their base-zero segment,
  local-start advanced to 9306 before the read and 11570 afterward, global-start
  stayed zero, and all 12,000 records matched byte-for-byte from offset zero.
- Local failover: broker/controller 2 stopped, another 300 `acks=all` records
  written with two ISR, all 600 records read exactly, broker restored and ISR=3
  recovered.
- Host CLIENT listener: a native Windows Kafka 4.3.1 Admin client discovered
  all three reachable `localhost:19092/29092/39092` advertised brokers.
- Prometheus scrape: under-replicated partition and remote counters were present;
  the verification topic recorded 34,272,682 remotely fetched bytes.
- Final image with tiering disabled in a separate fresh project: three healthy
  brokers, ordinary topic creation and 300 4096-byte records produced/consumed
  with MinIO stopped and no MinIO service in the project.

The temporary disabled-tiering project's containers and volumes were removed.
The original tiered cluster was restored with its retained Kafka/MinIO volumes
and is running with all three brokers healthy.

Per-run tiered evidence is retained in ignored `.artifacts/`. Tests do not manually
copy, delete or replace log segments. The successful old-offset fetch demonstrates
Kafka's remote read path; existence of object-store files alone cannot satisfy it.

Reproduce local acceptance:

```bash
make check
make local-up
make verify-cluster
make create-tiered-topic
make produce
make consume
make verify-tiered-storage
make verify-failover
```

The deterministic `tiered-demo` produce/consume walkthrough assumes a fresh topic.
The verification targets create unique topics and can be repeated independently.

Reproduce upstream-schema and Terraform checks:

```bash
python3 -m venv .cache/schema-venv
.cache/schema-venv/bin/python -m pip install -r tests/static/requirements.txt
.cache/schema-venv/bin/python tests/static/check_strimzi_schema.py
terraform fmt -check -recursive terraform
terraform -chdir=terraform/environments/eks init -backend=false -lockfile=readonly
terraform -chdir=terraform/environments/eks validate
terraform -chdir=terraform/modules/tiered-storage init -backend=false -lockfile=readonly
terraform -chdir=terraform/modules/tiered-storage test
```

On Windows use the virtual environment's `Scripts/python.exe` instead of
`bin/python`; the schema checker supports `--offline` after its first download.

Live EKS/S3/Pod Identity acceptance has **not** been run: an existing cluster name,
globally unique bucket, AWS account access and Kubernetes context must be supplied.
Static/schema validation cannot establish real zone capacity, CSI/IAM behavior,
registry pulling, S3 networking or workload identity credentials. Follow
[eks-deployment.md](eks-deployment.md), then run:

```bash
make terraform-init
make terraform-plan
make terraform-apply
make docker-build-eks
docker push YOUR_VERSIONED_EKS_IMAGE
make eks-install-operator
make eks-deploy
make eks-status
TARGET=eks make verify-cluster
TARGET=eks make verify-tiered-storage
```

Aiven has no explicit Kafka 4.3.1 certification. Local tests demonstrate this
repository's standard Kafka-format S3 path; they do not certify every plugin
feature, workload, platform, or failure scenario. The optional Iceberg/Confluent
structure-provider path is intentionally excluded from the image.
