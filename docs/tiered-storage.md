# Tiered storage

Kafka's [KIP-405 implementation](https://kafka.apache.org/43/operations/tiered-storage/) controls remote segment lifecycle. Aiven supplies the object-storage implementation of `RemoteStorageManager`; scripts create topics, produce records, inspect results, and verify consumption. They do not copy Kafka segment files to object storage.

## Broker and topic switches

Set `TIERED_STORAGE_ENABLED=true` to render the following broker configuration. The metadata listener is INTERNAL locally and Strimzi's `REPLICATION-9091` in EKS. Strimzi adds the internal TLS metadata-client configuration automatically through its custom tiered-storage support.

```properties
remote.log.storage.system.enable=true
remote.log.storage.manager.class.name=io.aiven.kafka.tieredstorage.RemoteStorageManager
remote.log.storage.manager.class.path=<assembled plugin JAR directory>/*
remote.log.storage.manager.impl.prefix=rsm.config.
remote.log.metadata.manager.class.name=org.apache.kafka.server.log.remote.metadata.storage.TopicBasedRemoteLogMetadataManager
remote.log.metadata.manager.impl.prefix=rlmm.config.
remote.log.metadata.manager.listener.name=<internal listener>
rlmm.config.remote.log.metadata.topic.replication.factor=3
rlmm.config.remote.log.metadata.topic.min.isr=2
rlmm.config.remote.log.metadata.topic.retention.ms=-1
rsm.config.storage.backend.class=io.aiven.kafka.tieredstorage.storage.s3.S3Storage
```

These names come from the Kafka 4.3 [tiered-storage configuration reference](https://kafka.apache.org/43/configuration/tiered-storage-configs/) and the pinned [Aiven configuration reference](https://github.com/Aiven-Open/tiered-storage-for-apache-kafka/blob/v1.1.1/docs/configs.rst). Plugin properties receive `rsm.config.`; S3 backend properties additionally receive `storage.`. Do not substitute similarly named Kafka Connect S3 settings.

Broker enablement allows tiered topics; it does not enable tiering on every topic. A topic needs `remote.storage.enable=true` and `cleanup.policy=delete`. Compacted topics, including `delete,compact`, are unsupported.

## Configuration mapping

| Repository setting | Rendered Kafka/Aiven property | Unit or behavior |
|---|---|---|
| `S3_BUCKET` | `rsm.config.storage.s3.bucket.name` | Existing bucket name |
| `S3_REGION` | `rsm.config.storage.s3.region` | AWS signing region; required for MinIO too |
| `LOCAL_S3_ENDPOINT` | `rsm.config.storage.s3.endpoint.url` | `http://minio:9000` inside Compose; omitted for AWS |
| Local MinIO mode | `rsm.config.storage.s3.path.style.access.enabled=true` | AWS uses normal virtual-host addressing |
| `MINIO_ROOT_USER` | `AWS_ACCESS_KEY_ID` in broker environment | Local `.env` secret, read by the SDK default chain |
| `MINIO_ROOT_PASSWORD` | `AWS_SECRET_ACCESS_KEY` in broker environment | Local `.env` secret, read by the SDK default chain |
| `S3_PREFIX` | `rsm.config.key.prefix` | Renderer normalizes a trailing `/` |
| `RSM_CHUNK_SIZE` | `rsm.config.chunk.size` | Bytes; 4 MiB starting point |
| `RSM_CACHE_DIR` / `EKS_RSM_CACHE_DIR` | `rsm.config.fetch.chunk.cache.path` | Local cache / EKS cache directory |
| `RSM_CACHE_BYTES` | `rsm.config.fetch.chunk.cache.size` | Bytes; 1 GiB default |
| Disk cache implementation | `rsm.config.fetch.chunk.cache.class=io.aiven.kafka.tieredstorage.fetch.cache.DiskChunkCache` | Expendable remote-read cache |
| `RSM_UPLOAD_BYTES_PER_SECOND` | `rsm.config.upload.rate.limit.bytes.per.second` | Bytes/second per broker; minimum 1 MiB/second |
| `KAFKA_LOCAL_RETENTION_BYTES` | `log.local.retention.bytes` | Broker default, bytes per partition |
| `KAFKA_LOCAL_RETENTION_MS` | `log.local.retention.ms` | Broker default, milliseconds |
| `KAFKA_RETENTION_BYTES` | `log.retention.bytes` | Broker default total retention per partition |
| `KAFKA_RETENTION_MS` | `log.retention.ms` | Broker default total retention time |

For deployments that explicitly supply static plugin credentials, the actual Aiven names are `rsm.config.storage.aws.access.key.id` and `rsm.config.storage.aws.secret.access.key`; this repository uses the SDK environment chain locally and workload identity in EKS. Credentials do not enter the generated broker properties.

Other valid cache settings are `rsm.config.fetch.chunk.cache.prefetch.max.size`, `.retention.ms`, `.get.timeout.ms`, and `.thread.pool.size`. Prefetching, multipart buffers, cache storage, and concurrent fetches consume additional resources; size them against measured workloads.

Local startup creates `RSM_CACHE_DIR`, default `/tmp/tiered-cache`. The Strimzi startup wrapper creates `EKS_RSM_CACHE_DIR`, default `/var/lib/kafka/data-0/tiered-cache`, on the broker's EBS volume outside its Kafka log subdirectory. That cache shares the volume's capacity budget. Strimzi mounts `/tmp` as a small memory volume, so EKS cache configuration must remain outside `/tmp`. Creating a directory in the container image under `/tmp` would not survive that mount.

Aiven [concatenates the prefix directly](https://github.com/Aiven-Open/tiered-storage-for-apache-kafka/blob/v1.1.1/core/src/main/java/io/aiven/kafka/tieredstorage/ObjectKeyFactory.java). With `S3_PREFIX=kafka`, the renderer uses `kafka/`, giving keys like `kafka/<topic>-<topic-id>/<partition>/<base-offset>-<segment-id>.log`. Keep the bucket and prefix stable after remote data exists. Each Kafka cluster needs an exclusive prefix; changing it can make old data unreachable.

## AWS credentials and IAM

EKS sets no static access key, secret key, session token, credentials file, or custom credentials-provider class. The AWS SDK's [default credential chain](https://docs.aws.amazon.com/sdk-for-java/latest/developer-guide/credentials-chain.html) obtains temporary credentials from EKS Pod Identity. The bundled SDK 2.34.7 exceeds the [Pod Identity minimum of Java SDK v2 2.21.30](https://docs.aws.amazon.com/eks/latest/userguide/pod-id-minimum-sdk.html). The cluster needs the Pod Identity Agent, a Terraform-created association for the broker ServiceAccount, and network access to the agent and S3. Earlier credential sources in the chain take precedence, so avoid adding AWS key environment variables or IRSA annotations to a Pod Identity workload.

The pinned [S3 backend](https://github.com/Aiven-Open/tiered-storage-for-apache-kafka/blob/v1.1.1/storage/s3/src/main/java/io/aiven/kafka/tieredstorage/storage/s3/S3Storage.java) uses whole/ranged GetObject and single/batch DeleteObject. Its [upload stream](https://github.com/Aiven-Open/tiered-storage-for-apache-kafka/blob/v1.1.1/storage/s3/src/main/java/io/aiven/kafka/tieredstorage/storage/s3/S3UploadOutputStream.java) uses PutObject and create/upload/complete/abort multipart calls. The object policy grants `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject`, and `s3:AbortMultipartUpload` only beneath the configured prefix. Prefix-scoped `s3:ListBucket` permits the verification listing. The plugin does not currently list multipart uploads or parts. Bucket encryption is SSE-S3; selecting SSE-KMS later also requires the appropriate key policy and KMS permissions.

Kafka deletes completed remote objects. Terraform's lifecycle rule aborts incomplete multipart uploads only. Never add independent expiration or archival transitions that make retained Kafka data unavailable. Optional S3 versioning may retain noncurrent versions after Kafka deletes an object; account for that cost explicitly.

## Demo and production retention

`make create-tiered-topic` creates `tiered-demo` with six partitions and RF=3. Demo overrides are intentionally small:

| Setting | Demo value | Broker starting default |
|---|---|---|
| `segment.bytes` | 1 MiB | Kafka's ordinary segment default |
| `segment.ms` | 10 seconds | Kafka's ordinary roll default |
| `local.retention.bytes` | 1 MiB per partition | 10 GiB per partition |
| `local.retention.ms` | 60 seconds | 1 day |
| `retention.bytes` | 1 GiB per partition | 100 GiB per partition |
| `retention.ms` | 1 day | 7 days |

Time and size bounds act independently; the first applicable bound can remove a completed segment. Local bounds must not exceed total bounds. Upload completion and segment rolling precede local eviction. Retention scans and file-delete delays mean expiry is asynchronous.

The demo values are unsuitable for production workloads. Production retention must reflect replay/recovery objectives, measured ingest rate, partition count, and available disk. Reserve space for active segments, replication, temporary upload backlog during object-store outages, and the cache. At RF=3, local partition storage is replicated across three brokers. Aiven's 4 MiB chunks and 100 MiB/second upload cap are starting points for benchmarking, not service-level guarantees.

## Prove the remote-read path

```bash
make verify-cluster
make create-tiered-topic
make produce
make verify-tiered-storage
# For the deployed EKS cluster:
make verify-cluster TARGET=eks
make verify-tiered-storage TARGET=eks
```

The decisive test creates a fresh one-partition RF=3 verification topic, produces deterministic 4,096-byte records with `acks=all`, and waits for multiple completed segments. It checks that the new topic's remote objects exist, that `__remote_log_metadata` has healthy RF=3/ISR=3 partitions, and that Kafka's `OffsetSpec.earliestLocal()` advances beyond zero. On both local and EKS targets, it also requires the zero-base local `.log` segment and its pending-deletion files to disappear from all three replicas; broker filesystem inspection must be permitted.

The consumer then explicitly seeks offset zero and compares every record byte-for-byte with its deterministic expected value. Reading offset zero successfully when the serving replica's local start is greater than zero requires Kafka's remote-fetch path. This is stronger evidence than object listing, a replay while records still exist locally, or an increase in a broad request counter. Aiven's cache may serve remote-fetched chunks; this remains the remote tier read path. The fresh test topic prevents a previous run's cache/data from satisfying the test accidentally.

The script fails on an upload timeout, inaccessible object store, unhealthy metadata, missing local-retention progress, or any missing/mismatched record. It does not delete local Kafka files or restart brokers to manufacture a result. Allow the full configured timeout, normally ten minutes, for asynchronous upload and retention. Inspect [`troubleshooting.md`](troubleshooting.md) if it expires.

Each run writes its evidence to `.artifacts/<verification-topic>.txt` and leaves the uniquely named verification topic available for inspection. Repeated runs consume topic and storage resources. When finished, delete those topics through Kafka so Kafka also handles their remote-object cleanup; do not remove their S3 keys independently.

## Enable and disable safely

For a clean new cluster, `TIERED_STORAGE_ENABLED=false` omits plugin configuration and MinIO services. Ordinary topics continue to use replicated local storage.

An existing tiered cluster needs a topic-first transition. To stop copying while preserving remote reads, alter each topic to `remote.storage.enable=true,remote.log.copy.disable=true,local.retention.ms=-2,local.retention.bytes=-2`; retain broker remote storage. To discard remote history, use `remote.storage.enable=false,remote.log.delete.on.disable=true` and wait for Kafka's deletion work. Both actions change storage behavior; the latter deletes remote data.

Before disabling broker-level remote storage, account for every tiered topic and finish its supported transition while the plugin still runs. Kafka's [4.3 operational guide](https://kafka.apache.org/43/operations/tiered-storage/) recommends explicitly deleting tiered topics before setting `remote.log.storage.system.enable=false`. Do not merely flip `.env` on a populated cluster; startup may fail or historical records may become inaccessible. Preserve data needed for replay before deleting topics.
