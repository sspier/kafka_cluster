#!/usr/bin/env python3
"""Validate rendered resources against checksum-pinned official Strimzi CRDs.

Install optional dependencies with:
    python -m pip install -r tests/static/requirements.txt

Schemas are downloaded once to .cache/strimzi-1.2.0. Pass --offline to require
an existing verified cache. No Kubernetes cluster or AWS account is contacted.
Kubernetes CEL validation still runs during scripts/eks.sh server-side dry-run.
"""

from __future__ import annotations

import argparse
import copy
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[2]
STRIMZI_VERSION = "1.2.0"
SCHEMA_SOURCE = (
    "https://raw.githubusercontent.com/strimzi/strimzi-kafka-operator/"
    f"{STRIMZI_VERSION}/install/cluster-operator/"
)
SCHEMAS = {
    "Kafka": ("040-Crd-kafka.yaml", "b5b27fc8d52068a77cde7c40d47c068023c7b4e92fc266c45200db2d2506392a"),
    "KafkaUser": ("044-Crd-kafkauser.yaml", "c7e91b9b027a516b43dc7d369e781ee23a6ea177ae15fe0c33af6f722e26e05f"),
    "KafkaNodePool": ("045-Crd-kafkanodepool.yaml", "411c1b32ef8c1a6408ac9d4fe791115a6ce2b41107204588f976a3ed19be2430"),
}


def verified_bytes(cache: Path, name: str, checksum: str, offline: bool) -> bytes:
    path = cache / name
    if path.is_file():
        content = path.read_bytes()
    elif offline:
        raise ValueError(f"Missing cached schema {path}; rerun without --offline to download the pinned official release")
    else:
        url = SCHEMA_SOURCE + name
        print(f"Downloading official Strimzi {STRIMZI_VERSION} schema: {name}")
        with urllib.request.urlopen(url, timeout=30) as response:
            content = response.read(10 * 1024 * 1024 + 1)
        if len(content) > 10 * 1024 * 1024:
            raise ValueError(f"Unexpectedly large schema download: {name}")
    actual = hashlib.sha256(content).hexdigest()
    if actual != checksum:
        raise ValueError(f"Schema SHA256 mismatch for {name}: expected {checksum}, received {actual}")
    if not path.is_file():
        cache.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
    return content


def reject_unknown_fields(schema: object) -> None:
    """Treat structural properties as closed unless the CRD explicitly opens them.

    Kubernetes normally prunes unknown properties. Reject them here so a typo
    cannot silently disappear. Do not close oneOf fragments: their properties
    complement the containing schema and are not independent object schemas.
    """
    if isinstance(schema, dict):
        if schema.get("type") == "object" and "properties" in schema and not schema.get("x-kubernetes-preserve-unknown-fields"):
            schema.setdefault("additionalProperties", False)
        for item in tuple(schema.values()):
            reject_unknown_fields(item)
    elif isinstance(schema, list):
        for item in schema:
            reject_unknown_fields(item)


def environment(tiered: bool, external: bool) -> dict[str, str]:
    result = {
        name: setting for name, setting in os.environ.items()
        if not name.startswith(("KAFKA_", "RSM_", "EKS_", "S3_", "STRIMZI_", "AIVEN_", "TIERED_STORAGE_"))
    }
    result.update({
        "KAFKA_EKS_IMAGE": "example.invalid/kafka:4.3.1-rsm1.1.1-strimzi1.2.0",
        "KAFKA_NAMESPACE": "schema-check",
        "KAFKA_CLUSTER_NAME": "schema-kafka",
        "KAFKA_SERVICE_ACCOUNT_NAME": "schema-kafka-kafka",
        "TIERED_STORAGE_ENABLED": str(tiered).lower(),
        "EKS_EXTERNAL_ENABLED": str(external).lower(),
        "EKS_EXTERNAL_CIDRS": "10.20.0.0/16,192.168.1.0/24",
        "S3_BUCKET": "schema-validation-only",
        "S3_REGION": "us-east-1",
        "S3_PREFIX": "schema-validation/kafka",
    })
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--offline", action="store_true", help="Require cached schemas; perform no downloads")
    parser.add_argument("--schema-cache", type=Path, default=ROOT / ".cache" / f"strimzi-{STRIMZI_VERSION}")
    args = parser.parse_args()
    try:
        import yaml
        from jsonschema import Draft7Validator
    except ImportError as error:
        print(f"Schema checker dependency missing: {error}. Run: python -m pip install -r tests/static/requirements.txt", file=sys.stderr)
        return 1
    try:
        validators = {}
        for kind, (name, checksum) in SCHEMAS.items():
            crd = yaml.safe_load(verified_bytes(args.schema_cache, name, checksum, args.offline))
            version = next(entry for entry in crd["spec"]["versions"] if entry["name"] == "v1" and entry["served"])
            schema = copy.deepcopy(version["schema"]["openAPIV3Schema"])
            reject_unknown_fields(schema)
            validators[kind] = Draft7Validator(schema)
        for tiered, external in ((True, False), (False, False), (True, True), (False, True)):
            result = subprocess.run(
                [sys.executable, str(ROOT / "scripts" / "render-kafka.py")],
                cwd=ROOT, env=environment(tiered, external), capture_output=True,
                text=True, encoding="utf-8", timeout=30, check=False,
            )
            if result.returncode:
                raise ValueError(f"Renderer failed: {result.stderr.strip()}")
            manifest = json.loads(result.stdout)
            validated = 0
            errors = []
            for resource in manifest["items"]:
                if resource["kind"] not in validators:
                    continue
                validated += 1
                validator = validators[resource["kind"]]
                for error in validator.iter_errors(resource):
                    errors.append(f"{resource['kind']}/{resource['metadata']['name']} {error.json_path}: {error.message}")
            if validated != 4:
                raise ValueError(f"Expected Kafka, KafkaUser, and two KafkaNodePools; found {validated} Strimzi resources")
            if errors:
                raise ValueError("\n".join(errors))
            print(f"Official Strimzi {STRIMZI_VERSION} schemas pass: tiered={str(tiered).lower()}, external={str(external).lower()}")
        print("Schemas and unknown-field checks passed. Kubernetes CEL checks run during the EKS server-side dry-run.")
    except (OSError, ValueError, KeyError, StopIteration, subprocess.SubprocessError, urllib.error.URLError) as error:
        print(f"Strimzi schema verification failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
