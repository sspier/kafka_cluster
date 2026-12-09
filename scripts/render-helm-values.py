#!/usr/bin/env python3
"""Translate exported dotenv settings into secret-free Helm values (JSON)."""

from __future__ import annotations

import argparse
import ipaddress
import json
import os
import sys


def value(name: str, default: str = "") -> str:
    return os.environ.get(name, default).strip()


def boolean(name: str, default: bool) -> bool:
    raw = value(name, str(default).lower()).lower()
    if raw not in {"true", "false"}:
        raise ValueError(f"{name} must be true or false")
    return raw == "true"


def integer(name: str, default: int, minimum: int = 1) -> int:
    result = int(value(name, str(default)))
    if result < minimum:
        raise ValueError(f"{name} must be at least {minimum}")
    return result


def render(mode: str) -> dict:
    local = mode == "local"
    tiered = boolean("TIERED_STORAGE_ENABLED", True)
    cluster = value("KAFKA_CLUSTER_NAME", "kafka")
    if integer("KAFKA_BROKER_COUNT", 3) != 3:
        raise ValueError("This chart requires exactly three Kafka brokers")
    if not local and value("KAFKA_SERVICE_ACCOUNT_NAME", cluster + "-kafka") != cluster + "-kafka":
        raise ValueError("Pod Identity must target the Strimzi-generated <cluster>-kafka ServiceAccount")
    image = value("HELM_KAFKA_IMAGE") or ("kafka-tiered-strimzi:4.3.1-rsm1.1.1-strimzi1.2.0" if local else value("KAFKA_EKS_IMAGE"))
    if not image:
        raise ValueError("Set KAFKA_EKS_IMAGE or HELM_KAFKA_IMAGE to the built Strimzi image")
    result = {
        "deploymentMode": mode,
        "strimziVersion": value("STRIMZI_VERSION", "1.2.0"),
        "aivenRsmVersion": value("AIVEN_RSM_VERSION", "1.1.1"),
        "kafka": {
            "name": cluster, "version": value("KAFKA_VERSION", "4.3.1"), "image": image,
            "retention": {
                "localBytes": integer("KAFKA_LOCAL_RETENTION_BYTES", 10737418240, -1),
                "localMs": integer("KAFKA_LOCAL_RETENTION_MS", 86400000, -1),
                "totalBytes": integer("KAFKA_RETENTION_BYTES", 107374182400, -1),
                "totalMs": integer("KAFKA_RETENTION_MS", 604800000, -1),
                "checkIntervalMs": integer("KAFKA_LOG_RETENTION_CHECK_INTERVAL_MS", 30000),
                "deleteDelayMs": integer("KAFKA_LOG_DELETE_DELAY_MS", 60000),
            },
        },
        "tieredStorage": {
            "enabled": tiered, "bucket": value("S3_BUCKET", "kafka-tiered-storage"),
            "region": value("S3_REGION", "us-east-1"), "prefix": value("S3_PREFIX", "kafka"),
            "chunkBytes": integer("RSM_CHUNK_SIZE", 4194304),
            "uploadBytesPerSecond": integer("RSM_UPLOAD_BYTES_PER_SECOND", 104857600, 1048576),
            "cachePath": value("EKS_RSM_CACHE_DIR", "/var/lib/kafka/data-0/tiered-cache"),
            "cacheBytes": integer("HELM_LOCAL_CACHE_BYTES", 134217728) if local else integer("RSM_CACHE_BYTES", 1073741824),
            "taskIntervalMs": integer("REMOTE_LOG_TASK_INTERVAL_MS", 30000),
        },
        "minio": {"enabled": local and tiered, "existingSecret": value("HELM_MINIO_SECRET", "kafka-minio-credentials") if local and tiered else ""},
        "external": {"enabled": False, "allowedCidrs": []},
    }
    if local:
        storage_class = value("HELM_LOCAL_STORAGE_CLASS")
        result["kafka"].update({"storageClass": storage_class, "brokers": {"storage": {"size": value("HELM_LOCAL_VOLUME_SIZE", "10Gi")}}})
        result["minio"]["storage"] = {"size": value("HELM_LOCAL_MINIO_VOLUME_SIZE", "10Gi"), "class": storage_class}
    else:
        result["kafka"]["storageClass"] = value("KAFKA_STORAGE_CLASS", "kafka-gp3")
        result["storageClass"] = {"create": boolean("HELM_CREATE_STORAGE_CLASS", True)}
        for role, size_default, heap_default in (("BROKER", "100Gi", "2g"), ("CONTROLLER", "20Gi", "1g")):
            size_key = "KAFKA_VOLUME_SIZE" if role == "BROKER" else "KAFKA_CONTROLLER_VOLUME_SIZE"
            pool = {"storage": {"size": value(size_key, size_default)}, "heap": value(f"KAFKA_{role}_HEAP", heap_default)}
            resources = {}
            for kind, suffix in (("requests", "REQUEST"), ("limits", "LIMIT")):
                quantities = {resource: value(f"KAFKA_{role}_{resource.upper()}_{suffix}") for resource in ("cpu", "memory")}
                if any(quantities.values()):
                    resources[kind] = {key: val for key, val in quantities.items() if val}
            if resources:
                pool["resources"] = resources
            result["kafka"]["brokers" if role == "BROKER" else "controllers"] = pool
        external = boolean("EKS_EXTERNAL_ENABLED", False)
        cidrs = []
        if external:
            if not value("EKS_EXTERNAL_CIDRS"):
                raise ValueError("EKS_EXTERNAL_CIDRS is required for the external listener")
            for item in value("EKS_EXTERNAL_CIDRS").split(","):
                network = ipaddress.ip_network(item.strip(), strict=False)
                if network.version != 4:
                    raise ValueError("The optional NLB listener requires IPv4 CIDRs")
                cidrs.append(str(network))
        result["external"] = {"enabled": external, "allowedCidrs": cidrs}
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=["local", "eks"], default=value("HELM_DEPLOYMENT_MODE", "local"))
    args = parser.parse_args()
    try:
        if args.mode not in {"local", "eks"}:
            raise ValueError("HELM_DEPLOYMENT_MODE must be local or eks")
        print(json.dumps(render(args.mode), indent=2))
    except ValueError as error:
        print(f"Cannot render Helm values: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
