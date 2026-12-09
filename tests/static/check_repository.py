#!/usr/bin/env python3
"""Offline deployment checks; no broker, AWS account or Kubernetes API required.

Run from any directory: python tests/static/check_repository.py
Docker Compose configuration and Bash syntax checks run when those CLIs exist.
Assembled plugin JAR auditing runs when .cache/assembled is available.
"""

from __future__ import annotations

import ast
import hashlib
import json
import os
from pathlib import Path
import shlex
import shutil
import subprocess
import sys
import unittest
import zipfile

ROOT = Path(__file__).resolve().parents[2]
RENDERER = ROOT / "scripts" / "render-kafka.py"


def test_environment(**overrides: str) -> dict[str, str]:
    environment = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("KAFKA_", "RSM_", "S3_", "AWS_", "MINIO_", "EKS_", "AIVEN_", "STRIMZI_", "TIERED_STORAGE_", "COMPOSE_"))
    }
    environment.update({
        "KAFKA_EKS_IMAGE": "example.invalid/kafka:4.3.1-rsm1.1.1",
        "KAFKA_BROKER_COUNT": "3",
        "TIERED_STORAGE_ENABLED": "true",
        "S3_BUCKET": "kafka-static-test",
        "S3_REGION": "us-east-1",
        "S3_PREFIX": "kafka",
        # These synthetic values exist only for Compose interpolation. No
        # infrastructure is started and no credentials are sent anywhere.
        "MINIO_ROOT_USER": "static-test-only",
        "MINIO_ROOT_PASSWORD": "static-test-password-only",
        "TARGET": "local",
    })
    environment.update(overrides)
    return environment


def render(**overrides: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(RENDERER)], cwd=ROOT,
        env=test_environment(**overrides), capture_output=True, text=True,
        encoding="utf-8", timeout=30, check=False,
    )


def discover_bash() -> str | None:
    # Prefer Git Bash on Windows; System32/bash.exe can be an unusable WSL stub.
    candidates: list[str] = []
    if os.name == "nt":
        for location in ("C:/Program Files/Git/bin/bash.exe", "C:/Program Files/Git/usr/bin/bash.exe"):
            if Path(location).is_file():
                candidates.append(location)
    located = shutil.which("bash")
    if located:
        candidates.append(located)
    for candidate in candidates:
        try:
            result = subprocess.run([candidate, "--noprofile", "--norc", "-c", "true"],
                                    capture_output=True, timeout=10, check=False)
            if result.returncode == 0:
                return candidate
        except (OSError, subprocess.TimeoutExpired):
            continue
    return None


class KafkaDeploymentTests(unittest.TestCase):
    def deployment(self, **overrides: str) -> dict:
        result = render(**overrides)
        self.assertEqual(result.returncode, 0, result.stderr)
        result_json = json.loads(result.stdout)
        self.assertEqual(result_json["kind"], "List")
        return result_json

    def resource(self, deployment: dict, kind: str) -> dict:
        resources = [item for item in deployment["items"] if item["kind"] == kind]
        self.assertEqual(len(resources), 1, f"Expected one {kind}, found {len(resources)}")
        return resources[0]

    def test_three_brokers_and_three_separate_controllers(self) -> None:
        deployment = self.deployment()
        pools = [item for item in deployment["items"] if item["kind"] == "KafkaNodePool"]
        self.assertEqual(len(pools), 2)
        roles = {tuple(pool["spec"]["roles"]): pool for pool in pools}
        self.assertEqual(set(roles), {("broker",), ("controller",)})
        for pool in pools:
            self.assertEqual(pool["spec"]["replicas"], 3)
            self.assertEqual(pool["metadata"]["labels"]["strimzi.io/cluster"], "kafka")
            for volume in pool["spec"]["storage"]["volumes"]:
                self.assertEqual(volume["type"], "persistent-claim")
                self.assertFalse(volume["deleteClaim"])
                self.assertEqual(volume["class"], "kafka-gp3")
            pod = pool["spec"]["template"]["pod"]
            anti_affinity = pod["affinity"]["podAntiAffinity"]["requiredDuringSchedulingIgnoredDuringExecution"]
            self.assertTrue(any(term["topologyKey"] == "kubernetes.io/hostname" for term in anti_affinity))
            self.assertTrue(any(rule["topologyKey"] == "topology.kubernetes.io/zone" for rule in pod["topologySpreadConstraints"]))

    def test_tls_and_replication_defaults(self) -> None:
        kafka = self.resource(self.deployment(), "Kafka")["spec"]["kafka"]
        self.assertEqual(kafka["version"], "4.3.1")
        self.assertEqual({listener["name"] for listener in kafka["listeners"]}, {"internal", "client"})
        for listener in kafka["listeners"]:
            self.assertTrue(listener["tls"])
            self.assertEqual(listener["authentication"]["type"], "tls")
        for name in ("default.replication.factor", "offsets.topic.replication.factor", "transaction.state.log.replication.factor"):
            self.assertEqual(kafka["config"][name], 3)
        for name in ("min.insync.replicas", "transaction.state.log.min.isr"):
            self.assertEqual(kafka["config"][name], 2)
        self.assertFalse(kafka["config"]["auto.create.topics.enable"])

    def test_tiered_storage_uses_s3_and_workload_identity(self) -> None:
        deployment = self.deployment(S3_PREFIX="production/kafka")
        kafka = self.resource(deployment, "Kafka")["spec"]["kafka"]
        manager = kafka["tieredStorage"]["remoteStorageManager"]
        self.assertEqual(manager["className"], "io.aiven.kafka.tieredstorage.RemoteStorageManager")
        self.assertEqual(manager["classPath"], "/opt/kafka/plugins/tiered-storage/*")
        self.assertEqual(manager["config"]["storage.backend.class"], "io.aiven.kafka.tieredstorage.storage.s3.S3Storage")
        self.assertEqual(manager["config"]["key.prefix"], "production/kafka/")
        self.assertEqual(kafka["config"]["rlmm.config.remote.log.metadata.topic.replication.factor"], 3)
        serialized = json.dumps(deployment).lower()
        for forbidden in ("aws_access_key_id", "aws_secret_access_key", "aws_session_token", "access.key.id", "secret.access.key", "storage.s3.endpoint.url"):
            self.assertNotIn(forbidden, serialized)
        client = self.resource(deployment, "Deployment")["spec"]["template"]["spec"]
        self.assertEqual(client["serviceAccountName"], "kafka-kafka")
        self.assertTrue(all(item["kind"] != "Secret" for item in deployment["items"]))

    def test_disabled_tiering_does_not_configure_remote_components(self) -> None:
        kafka = self.resource(self.deployment(TIERED_STORAGE_ENABLED="false", S3_BUCKET="", S3_REGION="", S3_PREFIX=""), "Kafka")["spec"]["kafka"]
        self.assertNotIn("tieredStorage", kafka)
        self.assertFalse(any(name.startswith(("rsm.config.", "rlmm.config.", "remote.log.")) for name in kafka["config"]))

    def test_optional_external_listener_requires_tls_and_allowed_networks(self) -> None:
        kafka = self.resource(self.deployment(EKS_EXTERNAL_ENABLED="true", EKS_EXTERNAL_CIDRS="10.20.0.0/16"), "Kafka")["spec"]["kafka"]
        external = next(listener for listener in kafka["listeners"] if listener["name"] == "external")
        self.assertTrue(external["tls"])
        self.assertEqual(external["authentication"]["type"], "tls")
        self.assertEqual(external["configuration"]["loadBalancerSourceRanges"], ["10.20.0.0/16"])

    def test_invalid_configuration_is_rejected(self) -> None:
        invalid = [
            {"KAFKA_BROKER_COUNT": "2"}, {"KAFKA_BROKER_COUNT": "4"},
            {"KAFKA_VERSION": "4.3.0"}, {"STRIMZI_VERSION": "latest"}, {"AIVEN_RSM_VERSION": "latest"},
            {"TIERED_STORAGE_ENABLED": "yes"}, {"S3_BUCKET": ""}, {"S3_REGION": ""},
            {"S3_PREFIX": ""}, {"S3_PREFIX": "*"}, {"S3_PREFIX": "kafka/../other"}, {"S3_PREFIX": "kafka//other"},
            {"EKS_RSM_CACHE_DIR": "relative/cache"}, {"EKS_RSM_CACHE_DIR": "/tmp/tiered-cache"},
            {"RSM_CACHE_BYTES": "0"}, {"RSM_CACHE_BYTES": "invalid"},
            {"RSM_CHUNK_SIZE": "0"}, {"RSM_UPLOAD_BYTES_PER_SECOND": "1"},
            {"KAFKA_LOCAL_RETENTION_MS": "700000000", "KAFKA_RETENTION_MS": "600000000"},
            {"KAFKA_EKS_IMAGE": ""}, {"KAFKA_EKS_IMAGE": "example.invalid/kafka:latest"},
            {"KAFKA_SERVICE_ACCOUNT_NAME": "unrelated"}, {"KAFKA_VOLUME_SIZE": "0Gi"},
            {"EKS_EXTERNAL_ENABLED": "true", "EKS_EXTERNAL_CIDRS": ""},
            {"EKS_EXTERNAL_ENABLED": "true", "EKS_EXTERNAL_CIDRS": "not-a-network"},
        ]
        for values in invalid:
            with self.subTest(values=values):
                result = render(**values)
                self.assertNotEqual(result.returncode, 0, f"Invalid configuration was accepted: {values}")
                self.assertIn("Cannot render Kafka:", result.stderr)
                self.assertFalse(result.stdout.strip(), "A failed render must not emit partially deployable resources")


class RepositoryChecks(unittest.TestCase):
    def test_python_source_syntax(self) -> None:
        sources = []
        for directory in ("scripts", "tests", "docker/scripts"):
            sources.extend((ROOT / directory).rglob("*.py"))
        self.assertTrue(sources)
        for source in sources:
            with self.subTest(source=source.relative_to(ROOT)):
                ast.parse(source.read_text(encoding="utf-8"), filename=str(source))

    def test_bash_syntax(self) -> None:
        bash = discover_bash()
        if not bash:
            self.skipTest("Bash is unavailable; install Bash or Git Bash to validate shell syntax")
        sources = []
        for directory in ("scripts", "tests/integration", "docker/scripts"):
            sources.extend((ROOT / directory).rglob("*.sh"))
        self.assertTrue(sources)
        for source in sources:
            with self.subTest(source=source.relative_to(ROOT)):
                result = subprocess.run([bash, "--noprofile", "--norc", "-n", source.as_posix()],
                                        cwd=ROOT, capture_output=True, text=True, timeout=15, check=False)
                self.assertEqual(result.returncode, 0, result.stderr)

    def test_compose_configuration_with_and_without_minio(self) -> None:
        docker = shutil.which("docker")
        if not docker:
            self.skipTest("Docker CLI is unavailable; install Docker Compose to validate local configuration")
        version = subprocess.run([docker, "compose", "version"], capture_output=True, text=True, timeout=15, check=False)
        if version.returncode:
            self.skipTest("Docker Compose plugin is unavailable")
        base = [docker, "compose", "--project-name", "kafka-static-check", "-f", str(ROOT / "docker/docker-compose.yml")]
        for tiered in (False, True):
            with self.subTest(tiered=tiered):
                command = list(base)
                if tiered:
                    command += ["-f", str(ROOT / "docker/docker-compose.tiered.yml"), "--profile", "tiered"]
                command += ["config", "--format", "json"]
                result = subprocess.run(command, cwd=ROOT, env=test_environment(TIERED_STORAGE_ENABLED=str(tiered).lower()),
                                        capture_output=True, text=True, encoding="utf-8", timeout=30, check=False)
                self.assertEqual(result.returncode, 0, result.stderr)
                config = json.loads(result.stdout)
                brokers = {name: service for name, service in config["services"].items() if name in {"kafka-1", "kafka-2", "kafka-3"}}
                self.assertEqual(len(brokers), 3)
                kafka_image = brokers["kafka-1"]["image"]
                kafka_builders = [name for name, service in config["services"].items()
                                  if service.get("image") == kafka_image and "build" in service]
                self.assertEqual(kafka_builders, ["kafka-1"],
                                 "Only kafka-1 should build the shared image to prevent concurrent BuildKit tag exports")
                for index, name in enumerate(("kafka-1", "kafka-2", "kafka-3"), 1):
                    service = brokers[name]
                    self.assertEqual(str(service["environment"]["KAFKA_NODE_ID"]), str(index))
                    self.assertEqual(str(service["environment"]["TIERED_STORAGE_ENABLED"]).lower(), str(tiered).lower())
                    self.assertTrue(any(int(port["target"]) == 9094 for port in service["ports"]))
                    self.assertEqual(service["image"], kafka_image)
                for name, service in config["services"].items():
                    if "build" in service:
                        context = Path(service["build"]["context"]).resolve()
                        self.assertEqual(context, ROOT, f"{name} build context must be the repository")
                        self.assertTrue((context / service["build"]["dockerfile"]).is_file())
                self.assertEqual("minio" in config["services"], tiered)
                self.assertEqual("minio-init" in config["services"], tiered)
                if tiered:
                    self.assertEqual(config["services"]["minio-init"]["image"], kafka_image)
                    self.assertNotIn("build", config["services"]["minio-init"])
                    self.assertIn("build", config["services"]["minio"])

    def test_compose_script_uses_the_repository_build_context(self) -> None:
        bash = discover_bash()
        if not bash or not shutil.which("docker"):
            self.skipTest("Bash and Docker Compose are required to check the common script's build paths")
        command = f"source {shlex.quote((ROOT / 'scripts/common.sh').as_posix())}; compose config --format json"
        result = subprocess.run([bash, "--noprofile", "--norc", "-c", command],
                                cwd=ROOT, env=test_environment(TIERED_STORAGE_ENABLED="false"),
                                capture_output=True, text=True, encoding="utf-8", timeout=30, check=False)
        self.assertEqual(result.returncode, 0, result.stderr)
        config = json.loads(result.stdout)
        context = Path(config["services"]["kafka-1"]["build"]["context"]).resolve()
        self.assertEqual(context, ROOT, "The shell wrapper must not move Compose's relative build context outside the repository")
        for broker in ("kafka-2", "kafka-3"):
            self.assertNotIn("build", config["services"][broker])

    def test_cached_plugin_contains_no_confluent_classes(self) -> None:
        assembled = ROOT / ".cache" / "assembled"
        inventory_path = assembled / "plugin-inventory.json"
        if not inventory_path.is_file():
            self.skipTest("No assembled plugin cache; Docker image assembly audits every release JAR during build")
        inventory = json.loads(inventory_path.read_text(encoding="utf-8"))
        self.assertIn("core-1.1.1.jar", inventory["included"])
        self.assertIn("storage-s3-1.1.1.jar", inventory["included"])
        for name, checksum in inventory["included"].items():
            with self.subTest(jar=name):
                jar_path = assembled / "plugin" / name
                self.assertEqual(hashlib.sha256(jar_path.read_bytes()).hexdigest(), checksum)
                self.assertFalse(name.startswith(("zookeeper-", "curator-")))
                with zipfile.ZipFile(jar_path) as jar:
                    self.assertFalse(any(entry.startswith("io/confluent/") and entry.endswith(".class") for entry in jar.namelist()))


if __name__ == "__main__":
    unittest.main(verbosity=2)
