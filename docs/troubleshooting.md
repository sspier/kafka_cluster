# Troubleshooting

Start with `make status` and `make verify-cluster` locally, or `make eks-status` and `make verify-cluster TARGET=eks` on EKS. Verification commands return a nonzero exit code on a failed assertion. Keep the command output and relevant broker logs; they distinguish readiness, authentication, and remote-storage failures.

## Local prerequisites and startup

Run Bash scripts from Linux, macOS, or WSL with Docker Compose v2, GNU Make, and Python 3 available. On Windows, the recommended shell is WSL with Docker Desktop's WSL integration. Check `docker version`, `docker compose version`, `make --version`, and `python3 --version`. A Docker CLI with an unreachable daemon cannot run the integration suite.

Copy `.env.example` to `.env` and set both MinIO values before starting with tiering enabled. Secrets remain in `.env`, which is ignored by Git. Use `make local-up`, then inspect individual brokers:

```bash
docker compose --env-file .env -f docker/docker-compose.yml logs --tail=150 kafka-1 kafka-2 kafka-3
docker compose --env-file .env -f docker/docker-compose.yml ps
```

Use the same Compose invocation and tiered-storage profile used by `make local-up` when operating directly. The Make commands handle those choices. If ports 19092, 29092, 39092 or metrics ports 19404, 29404, 39404 are already allocated, stop the conflicting service or adjust the deployment consistently. Three JVMs plus MinIO need adequate Docker memory and disk. Exit 137 or `OOMKilled` indicates memory pressure.

Do not change the KRaft cluster ID or node IDs while retaining formatted volumes. A cluster-ID mismatch means new configuration is targeting old storage. Restore the original identity, or use `make local-reset` only when intentionally discarding Kafka and MinIO data. `make local-down` preserves named volumes.

## Bootstrap succeeds but produce or consume fails

Inspect the addresses returned by `make describe-cluster`. A host application uses `localhost:19092` by default; a Compose container uses `kafka-1:9092`. Each broker advertises an address appropriate to the listener used for bootstrap. A container's `localhost` points back to that container.

For a client on another machine, set `KAFKA_HOST_ADDRESS` to the reachable Docker host name or IP and configure bind/firewall rules. For EKS, use the internal TLS Service from within the cluster or the optional external listener's advertised addresses. Forwarding only a bootstrap Service is insufficient because clients subsequently connect to per-broker addresses. TLS hostname checks require the proper Strimzi CA and advertised DNS; use a TLS client identity with the necessary ACLs.

## Cluster has too few brokers or incomplete ISR

The verification suite expects exactly three registered brokers and RF=3/ISR=3. All three must be started before replicated internal topics can become healthy. Look for quorum DNS failures, mismatched node/cluster IDs, disk failures, and listener connection errors.

RF=3 with `min.insync.replicas=2` requires at least two ISR members for `acks=all` writes. One stopped broker can be tolerated after leader election; two cannot. Allow recovery before expecting the baseline suite to report ISR=3. `make verify-failover` intentionally stops a local broker and restores it on exit; run it outside other tests. EKS failover exercises require an operational maintenance plan and are not performed by the routine verification command.

## Plugin missing or cannot load

`ClassNotFoundException`, `NoClassDefFoundError`, or `NoSuchMethodError` is a build/classpath failure. Rebuild with `make docker-build` and preserve the build validation output. The image must contain the filtered core distribution and complete S3 distribution, including AWS auth, STS, SDK, and HTTP client libraries. Copying only `core-1.1.1.jar` and `storage-s3-1.1.1.jar` is insufficient. Both the image build and tiering-enabled startup check the manager.

Aiven v1.1.1 ships optional Confluent serializers for its Iceberg/Avro extension. The repository excludes those JARs to satisfy its dependency boundary. Keep `segment.format=kafka`; selecting optional Iceberg or Avro Schema Registry providers is unsupported. Upstream compiles against Kafka 3.8 APIs, so any upgrade requires the class-construction gate and the complete remote-read integration test. See [`architecture.md`](architecture.md) for the compatibility evidence and limits.

## No MinIO/S3 objects appear

Check that the broker renders `remote.log.storage.system.enable=true` and that the topic has `remote.storage.enable=true`, `cleanup.policy=delete`. Run `make create-tiered-topic` and `make produce`. An active segment is not uploaded until it rolls; a small record count may never fill a segment. The verification test produces approximately 47 MiB of uncompressed record values in one partition to trigger several rolls.

For local MinIO, the endpoint used by Kafka is `http://minio:9000`; a host-only URL is unreachable from a broker container. Ensure bucket initialization finished and the configured bucket exists. Check MinIO and broker logs for connection, signing-region, checksum, and authentication errors. Path-style access must be enabled for MinIO. The Aiven [S3 configuration](https://github.com/Aiven-Open/tiered-storage-for-apache-kafka/blob/v1.1.1/docs/configs.rst) includes `s3.legacy.md5.plugin.enabled` for older S3-compatible servers; do not disable TLS verification or change checksum settings without diagnosing the exact error.

For EKS, confirm the Pod Identity Agent is healthy, Terraform's association names the actual broker ServiceAccount and namespace, and AWS region/bucket/prefix agree between infrastructure and Kafka. No static AWS credentials should override the default provider chain. An `AccessDenied` can indicate a missing object permission, prefix mismatch, bucket policy denial, or KMS key policy when a custom KMS key is used. `SignatureDoesNotMatch` can indicate wrong local credentials, signing region, or clock skew. Ensure private subnets can reach S3 through NAT or an appropriately configured VPC endpoint.

The operator's AWS identity and your workstation's AWS identity do not prove the broker's identity. Check the actual Pod's ServiceAccount and association:

```bash
kubectl -n kafka get pods -o wide
kubectl -n kafka get pod <broker-pod> -o jsonpath='{.spec.serviceAccountName}'
aws eks list-pod-identity-associations --cluster-name <existing-cluster> --region <region>
kubectl -n kube-system get pods -l app.kubernetes.io/name=eks-pod-identity-agent
```

Replace namespace, cluster, region, and pod names with your deployment values. Commands inspect metadata; they do not print temporary credential tokens.

## Upload succeeds but remote-read verification times out

Object presence alone is not success. Check that the test's fresh topic objects exist beneath the exact normalized prefix, that the remote metadata topic has complete ISR, and that local retention is less than total retention. Wait for segment rolling, upload completion, retention scans, and the file-delete delay. The cache directory must exist and be writable by the broker user. EKS uses `EKS_RSM_CACHE_DIR=/var/lib/kafka/data-0/tiered-cache`; Strimzi's small memory-backed `/tmp` is unsuitable for the disk cache. Check EBS headroom because the cache and local logs share that volume.

`earliestLocal` greater than zero is the key retention observation. A remaining zero-base `.log.deleted` file is pending physical deletion; a `.log` file is still a local segment. Never delete files from broker volumes by hand to accelerate the test. If local retention does not progress, inspect `__remote_log_metadata` and upload failures. If consumption fails after retention, inspect remote-fetch errors, bucket/prefix changes, lifecycle deletion, cache errors, and S3 latency. Kafka's `remote.fetch.max.wait.ms` bounds fetch waiting; benchmark it before adjusting for slow storage. The [Aiven fetch guidance](https://github.com/Aiven-Open/tiered-storage-for-apache-kafka#fetching) explains this timeout.

When tiering is disabled, skip the tiered suite and use `make verify-cluster`. For an existing tiered cluster, follow the topic-first procedure in [`tiered-storage.md`](tiered-storage.md) before disabling the broker feature.

## EKS Pods remain Pending or NotReady

Inspect events and storage before changing Kafka configuration:

```bash
kubectl -n kafka get kafka,kafkanodepool,pods,pvc
kubectl -n kafka get events --sort-by=.lastTimestamp
kubectl -n kafka describe pod <pending-pod>
kubectl -n kafka describe pvc <pending-pvc>
kubectl -n strimzi-system logs deployment/strimzi-cluster-operator --tail=150
```

The EBS CSI driver must be installed and authorized. Confirm the configured gp3 StorageClass, `WaitForFirstConsumer` placement, volume size, AZ capacity, and node resources. Anti-affinity intentionally prevents all brokers from sharing one worker. A retained EBS volume cannot attach across availability zones. ImagePullBackOff indicates an inaccessible or nonexistent custom image; build the Strimzi target and publish it to a registry reachable from the nodes, then set `KAFKA_EKS_IMAGE`.

An unsupported Kafka version usually means the wrong Strimzi operator version or broker image was installed. Verify the pinned operator and its supported-image mapping before reconciling. Readiness probes do not validate historical remote reads; use `make verify-tiered-storage TARGET=eks` after Pods become Ready.

## Terraform and monitoring

Use `aws sts get-caller-identity`, `make terraform-init`, and `make terraform-plan` to distinguish missing tools, credentials, or authorization. Terraform manages application storage and IAM on an existing EKS cluster. Review the plan before apply; configure a protected remote state backend for team use. Do not remove the tiered bucket or prefix while Kafka still refers to its objects.

Local Prometheus-format metrics are exposed on 19404, 29404, and 39404. A ServiceMonitor requires Prometheus Operator CRDs and matching selection labels; it is optional. JMX metrics report Kafka and Aiven activity, but filesystem/volume capacity also needs node/container storage telemetry. A green metrics scrape does not establish replication or remote-read correctness.
