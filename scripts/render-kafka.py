#!/usr/bin/env python3
"""Render the pinned Strimzi deployment as JSON (also valid Kubernetes YAML).

Configuration comes from exported environment variables; scripts/common.sh loads
the user's .env. JSON serialization prevents dotenv values becoming YAML syntax.
"""

from __future__ import annotations

import argparse
import ipaddress
import json
import os
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[1]


def value(name: str, default: str = "") -> str:
    return os.environ.get(name, default).strip()


def boolean(name: str, default: bool = False) -> bool:
    raw = value(name, str(default).lower()).lower()
    if raw not in {"true", "false"}:
        raise ValueError(f"{name} must be true or false")
    return raw == "true"


def integer(name: str, default: int, minimum: int = 1) -> int:
    try:
        result = int(value(name, str(default)))
    except ValueError as error:
        raise ValueError(f"{name} must be an integer") from error
    if result < minimum:
        raise ValueError(f"{name} must be at least {minimum}")
    return result


def template(path: str) -> dict:
    return json.loads((ROOT / "kubernetes" / path).read_text(encoding="utf-8"))


def metadata(name: str, namespace: str, cluster: str | None = None) -> dict:
    result: dict = {"name": name, "namespace": namespace}
    if cluster:
        result["labels"] = {"strimzi.io/cluster": cluster}
    return result


def common_config(tiered: bool) -> dict:
    result = {}
    for line in (ROOT / "config" / "broker.properties").read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        key, raw = line.split("=", 1)
        if key.startswith("rlmm.config.") and not tiered:
            continue
        if raw in {"true", "false"}:
            parsed: str | int | bool = raw == "true"
        elif re.fullmatch(r"-?\d+", raw):
            parsed = int(raw)
        else:
            parsed = raw
        result[key] = parsed
    # These are production defaults; DEMO_* values belong to test topics.
    for key, env_name, default in (
        ("log.local.retention.bytes", "KAFKA_LOCAL_RETENTION_BYTES", 10 * 1024**3),
        ("log.local.retention.ms", "KAFKA_LOCAL_RETENTION_MS", 86400000),
        ("log.retention.bytes", "KAFKA_RETENTION_BYTES", 100 * 1024**3),
        ("log.retention.ms", "KAFKA_RETENTION_MS", 604800000),
        ("log.retention.check.interval.ms", "KAFKA_LOG_RETENTION_CHECK_INTERVAL_MS", 30000),
        ("log.segment.delete.delay.ms", "KAFKA_LOG_DELETE_DELAY_MS", 60000),
    ):
        result[key] = integer(env_name, default, -1 if "retention" in key and "interval" not in key else 1)
    for local_key, total_key in (("log.local.retention.bytes", "log.retention.bytes"), ("log.local.retention.ms", "log.retention.ms")):
        if result[total_key] != -1 and (result[local_key] == -1 or result[local_key] > result[total_key]):
            raise ValueError(f"{local_key} must not exceed {total_key}")
    if tiered:
        result["remote.log.manager.task.interval.ms"] = integer("REMOTE_LOG_TASK_INTERVAL_MS", 30000)
    return result


def pool(role: str, namespace: str, cluster: str, storage_class: str) -> dict:
    result = template("kafka/node-pool.json")
    name = "brokers" if role == "broker" else "controllers"
    result["metadata"] = metadata(name, namespace, cluster)
    result["spec"]["roles"] = [role]
    volume = result["spec"]["storage"]["volumes"][0]
    volume["class"] = storage_class
    env_size = "KAFKA_VOLUME_SIZE" if role == "broker" else "KAFKA_CONTROLLER_VOLUME_SIZE"
    volume["size"] = value(env_size, "100Gi" if role == "broker" else "20Gi")
    if not re.fullmatch(r"[1-9]\d*(?:Mi|Gi|Ti)", volume["size"]):
        raise ValueError(f"{env_size} must be a positive Mi, Gi, or Ti quantity")
    resource_prefix = "KAFKA_BROKER" if role == "broker" else "KAFKA_CONTROLLER"
    result["spec"]["resources"] = {
        "requests": {"cpu": value(resource_prefix + "_CPU_REQUEST", "2" if role == "broker" else "500m"), "memory": value(resource_prefix + "_MEMORY_REQUEST", "4Gi" if role == "broker" else "2Gi")},
        "limits": {"cpu": value(resource_prefix + "_CPU_LIMIT", "4" if role == "broker" else "2"), "memory": value(resource_prefix + "_MEMORY_LIMIT", "8Gi" if role == "broker" else "4Gi")},
    }
    heap = value(resource_prefix + "_HEAP", "2g" if role == "broker" else "1g")
    result["spec"]["jvmOptions"] = {"-Xms": heap, "-Xmx": heap}
    container_env = [{"name": "AWS_EC2_METADATA_DISABLED", "value": "true"}]
    if role == "broker":
        container_env.append({"name": "RSM_CACHE_DIR", "value": value("EKS_RSM_CACHE_DIR", "/var/lib/kafka/data-0/tiered-cache")})
    result["spec"]["template"]["kafkaContainer"] = {"env": container_env}
    match_labels = {"strimzi.io/cluster": cluster, f"strimzi.io/{role}-role": "true"}
    pod = result["spec"]["template"]["pod"]
    pod["securityContext"] = {"runAsNonRoot": True, "fsGroup": 1001}
    pod["affinity"] = {
        "podAntiAffinity": {
            "requiredDuringSchedulingIgnoredDuringExecution": [{"topologyKey": "kubernetes.io/hostname", "labelSelector": {"matchLabels": match_labels}}]
        }
    }
    # Spread over whatever AZs are present, while requiring separate hosts.
    pod["topologySpreadConstraints"] = [{"maxSkew": 1, "topologyKey": "topology.kubernetes.io/zone", "whenUnsatisfiable": "DoNotSchedule", "labelSelector": {"matchLabels": match_labels}}]
    return result


def tiered_config() -> dict:
    bucket = value("S3_BUCKET", "kafka-tiered-storage")
    region = value("S3_REGION", "us-east-1")
    prefix = value("S3_PREFIX", "kafka")
    if not bucket or not region or not prefix:
        raise ValueError("S3_BUCKET, S3_REGION, and a nonempty S3_PREFIX are required")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._/-]*", prefix) or prefix.endswith("/") or "//" in prefix or ".." in prefix:
        raise ValueError("S3_PREFIX must be a literal prefix without wildcards, doubled slash, .., or trailing slash")
    cache_path = value("EKS_RSM_CACHE_DIR", "/var/lib/kafka/data-0/tiered-cache")
    if not cache_path.startswith("/"):
        raise ValueError("EKS_RSM_CACHE_DIR must be an absolute container path")
    if cache_path == "/tmp" or cache_path.startswith("/tmp/"):
        raise ValueError("EKS_RSM_CACHE_DIR must be outside Strimzi's small in-memory /tmp volume; use /var/lib/kafka/data-0/tiered-cache")
    config = {
        "storage.backend.class": "io.aiven.kafka.tieredstorage.storage.s3.S3Storage",
        "storage.s3.bucket.name": bucket,
        "storage.s3.region": region,
        "key.prefix": prefix + "/",
        "chunk.size": str(integer("RSM_CHUNK_SIZE", 4194304)),
        "upload.rate.limit.bytes.per.second": str(integer("RSM_UPLOAD_BYTES_PER_SECOND", 104857600, 1048576)),
        "fetch.chunk.cache.class": "io.aiven.kafka.tieredstorage.fetch.cache.DiskChunkCache",
        "fetch.chunk.cache.path": cache_path,
        "fetch.chunk.cache.size": str(integer("RSM_CACHE_BYTES", 1073741824)),
    }
    # No access keys, endpoint override, or credential provider: AWS SDK chain
    # obtains short-lived EKS Pod Identity credentials from the injected agent.
    return {
        "type": "custom",
        "remoteStorageManager": {
            "className": "io.aiven.kafka.tieredstorage.RemoteStorageManager",
            "classPath": "/opt/kafka/plugins/tiered-storage/*",
            "config": config,
        },
    }


def render(section: str = "all") -> dict:
    if value("KAFKA_VERSION", "4.3.1") != "4.3.1" or value("STRIMZI_VERSION", "1.2.0") != "1.2.0" or value("AIVEN_RSM_VERSION", "1.1.1") != "1.1.1":
        raise ValueError("This repository pins Kafka 4.3.1, Strimzi 1.2.0, and Aiven RSM 1.1.1; validate upgrades before changing them")
    if integer("KAFKA_BROKER_COUNT", 3) != 3:
        raise ValueError("This architecture requires exactly three Kafka brokers")
    namespace = value("KAFKA_NAMESPACE", "kafka")
    cluster = value("KAFKA_CLUSTER_NAME", "kafka")
    for env_name, name in (("KAFKA_NAMESPACE", namespace), ("KAFKA_CLUSTER_NAME", cluster)):
        if not re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,38}[a-z0-9])?", name):
            raise ValueError(f"{env_name} must be a DNS label with at most 40 characters")
    expected_account = cluster + "-kafka"
    service_account = value("KAFKA_SERVICE_ACCOUNT_NAME", expected_account)
    if service_account != expected_account:
        raise ValueError(f"Strimzi generates ServiceAccount {expected_account}; KAFKA_SERVICE_ACCOUNT_NAME must match it for Pod Identity")
    tiered = boolean("TIERED_STORAGE_ENABLED", True)
    image = value("KAFKA_EKS_IMAGE")
    if not image or image.endswith(":latest") or not re.search(r"(?:@sha256:[a-f0-9]{64}|:[A-Za-z0-9_][A-Za-z0-9_.-]*)$", image):
        raise ValueError("Set KAFKA_EKS_IMAGE to the published strimzi image target with a versioned immutable registry tag or sha256 digest")
    storage_class = value("KAFKA_STORAGE_CLASS", "kafka-gp3")
    sc = template("storage/gp3.json")
    sc["metadata"]["name"] = storage_class
    metrics = {"apiVersion": "v1", "kind": "ConfigMap", "metadata": metadata("kafka-metrics", namespace), "data": {"kafka-metrics-config.yml": (ROOT / "kubernetes" / "monitoring" / "jmx-exporter.yaml").read_text(encoding="utf-8")}}
    base = [{"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": namespace}}, sc, metrics]
    kafka = template("kafka/kafka.json")
    kafka["metadata"] = metadata(cluster, namespace)
    kafka_spec = kafka["spec"]["kafka"]
    kafka_spec["image"] = image
    kafka_spec["config"] = common_config(tiered)
    if tiered:
        kafka_spec["tieredStorage"] = tiered_config()
    if boolean("EKS_EXTERNAL_ENABLED"):
        raw_cidrs = value("EKS_EXTERNAL_CIDRS")
        if not raw_cidrs:
            raise ValueError("EKS_EXTERNAL_CIDRS is mandatory for the optional external listener")
        cidrs = [str(ipaddress.ip_network(item.strip(), strict=False)) for item in raw_cidrs.split(",")]
        annotations = {"service.beta.kubernetes.io/aws-load-balancer-scheme": "internal", "service.beta.kubernetes.io/aws-load-balancer-nlb-target-type": "ip"}
        kafka_spec["listeners"].append({
            "name": "external", "port": 9094, "type": "loadbalancer", "tls": True, "authentication": {"type": "tls"},
            "configuration": {"class": "service.k8s.aws/nlb", "allocateLoadBalancerNodePorts": False, "loadBalancerSourceRanges": cidrs, "bootstrap": {"annotations": annotations}, "perBrokerAnnotationsTemplate": annotations},
        })
    cluster_resources = [pool("controller", namespace, cluster, storage_class), pool("broker", namespace, cluster, storage_class), kafka]
    user = template("kafka/verifier-user.json")
    user["metadata"] = metadata("kafka-verifier", namespace, cluster)
    deployment = template("kafka/verifier-deployment.json")
    deployment["metadata"]["namespace"] = namespace
    pod_spec = deployment["spec"]["template"]["spec"]
    pod_spec["serviceAccountName"] = service_account
    pod_spec["containers"][0]["image"] = image
    pod_spec["containers"][0]["env"] = [{"name": "AWS_EC2_METADATA_DISABLED", "value": "true"}]
    pod_spec["volumes"][1]["secret"]["secretName"] = cluster + "-cluster-ca-cert"
    # Kafka treats ssl.keystore.key/certificate.chain as PEM *contents*, so use
    # a restricted PEM file containing both key and chain via keystore.location.
    client_config = "\n".join([
        f"bootstrap.servers={cluster}-kafka-bootstrap.{namespace}.svc:9093",
        "security.protocol=SSL", "ssl.truststore.type=PEM", "ssl.truststore.location=/opt/kafka/client/ca/ca.crt",
        "ssl.keystore.type=PEM", "ssl.keystore.location=/tmp/kafka-verifier-keystore.pem",
        "ssl.endpoint.identification.algorithm=https", "",
    ])
    pod_spec["containers"][0]["command"] = ["/bin/bash", "-ec", "cat /opt/kafka/client/user/user.key /opt/kafka/client/user/user.crt > /tmp/kafka-verifier-keystore.pem; chmod 600 /tmp/kafka-verifier-keystore.pem; exec sleep infinity"]
    client_cm = {"apiVersion": "v1", "kind": "ConfigMap", "metadata": metadata("kafka-verifier-config", namespace), "data": {"client.properties": client_config}}
    client_resources = [user, client_cm, deployment]
    metrics_service = {
        "apiVersion": "v1", "kind": "Service", "metadata": {**metadata("kafka-metrics", namespace), "labels": {"app": "kafka-metrics"}},
        "spec": {"selector": {"strimzi.io/cluster": cluster, "strimzi.io/name": cluster + "-kafka"}, "ports": [{"name": "metrics", "port": 9404, "targetPort": "tcp-prometheus"}]},
    }
    monitor = template("monitoring/service-monitor.json")
    monitor["metadata"]["namespace"] = namespace
    sections = {"base": base, "cluster": cluster_resources, "client": client_resources, "metrics": [metrics_service], "monitors": [monitor]}
    if section == "all":
        items = base + cluster_resources + client_resources + [metrics_service]
    else:
        items = sections[section]
    return {"apiVersion": "v1", "kind": "List", "items": items}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--section", choices=["all", "base", "cluster", "client", "metrics", "monitors"], default="all")
    args = parser.parse_args()
    try:
        print(json.dumps(render(args.section), indent=2))
    except (ValueError, OSError) as error:
        print(f"Cannot render Kafka: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
