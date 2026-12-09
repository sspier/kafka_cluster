#!/usr/bin/env python3
"""Exercise the application chart with real Helm and pinned official CRDs.

Install tests/static/requirements.txt, then run:
    python tests/static/check_helm.py --offline

Only `helm lint` and `helm template` run. No Kubernetes API or AWS account is
used. --offline requires the verified Strimzi schema cache.
HELM_BIN or --helm-bin can select a Helm executable explicitly. Alternatively,
HELM_DOCKER_IMAGE selects a local Helm image run without network access, with
the repository mounted read-only. Temporary synthetic values stay in .cache.
"""

from __future__ import annotations

import argparse
import copy
import importlib.util
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
CHART = ROOT / "charts" / "kafka"
HELM = "helm"
HELM_DOCKER_IMAGE = os.environ.get("HELM_DOCKER_IMAGE", "")
YAML = None
VALIDATORS: dict = {}


def schema_helpers():
    spec = importlib.util.spec_from_file_location("kafka_official_schemas", ROOT / "tests/static/check_strimzi_schema.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def overlay(original: dict, changes: dict) -> dict:
    result = copy.deepcopy(original)
    for key, value in changes.items():
        if isinstance(value, dict) and isinstance(result.get(key), dict):
            result[key] = overlay(result[key], value)
        else:
            result[key] = copy.deepcopy(value)
    return result


def fixture(mode: str = "eks", tiered: bool = True) -> dict:
    values = {
        "deploymentMode": mode,
        "kafka": {"image": "example.invalid/kafka:4.3.1-rsm1.1.1-strimzi1.2.0"},
        "tieredStorage": {
            "enabled": tiered, "bucket": "helm-validation-only", "region": "us-east-1",
            "prefix": "helm-validation/kafka",
        },
    }
    if mode == "local":
        values["minio"] = {"existingSecret": "helm-minio-credentials"}
    return values


def helm_path(path: Path) -> str:
    if HELM_DOCKER_IMAGE:
        return "/work/" + path.resolve().relative_to(ROOT).as_posix()
    return str(path)


def helm_command(arguments: list[str]) -> list[str]:
    if HELM_DOCKER_IMAGE:
        return [shutil.which("docker") or "docker", "run", "--rm", "--pull=never", "--network", "none",
                "--mount", f"type=bind,source={ROOT.as_posix()},target=/work,readonly",
                "--workdir", "/work", HELM_DOCKER_IMAGE, *arguments]
    return [HELM, *arguments]


def invoke(action: str, values: dict, *, local: bool = False, namespace: str = "helm-check", release: str = "helm-check") -> subprocess.CompletedProcess[str]:
    temporary_root = ROOT / ".cache"
    temporary_root.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="helm-check-", dir=temporary_root) as temporary:
        values_path = Path(temporary) / "values.json"
        values_path.write_text(json.dumps(values), encoding="utf-8")
        if action == "lint":
            arguments = ["lint", helm_path(CHART), "--strict", "--kube-version", "1.34.0"]
        else:
            arguments = ["template", release, helm_path(CHART), "--namespace", namespace, "--kube-version", "1.34.0"]
        if local:
            arguments += ["--values", helm_path(CHART / "values-local.yaml")]
        arguments += ["--values", helm_path(values_path)]
        environment = {key: value for key, value in os.environ.items() if not key.startswith("AWS_")}
        environment["AWS_EC2_METADATA_DISABLED"] = "true"
        return subprocess.run(helm_command(arguments), cwd=ROOT, env=environment, capture_output=True,
                              text=True, encoding="utf-8", timeout=60, check=False)


def dictionaries(value):
    if isinstance(value, dict):
        yield value
        for child in value.values():
            yield from dictionaries(child)
    elif isinstance(value, list):
        for child in value:
            yield from dictionaries(child)


class HelmChartTests(unittest.TestCase):
    def render(self, values: dict | None = None, *, mode: str = "eks", tiered: bool = True, namespace: str = "helm-check", release: str = "helm-check") -> list[dict]:
        result = invoke("template", overlay(fixture(mode, tiered), values or {}),
                        local=mode == "local", namespace=namespace, release=release)
        self.assertEqual(result.returncode, 0, result.stderr or result.stdout)
        resources = [resource for resource in YAML.safe_load_all(result.stdout) if resource]
        self.assertTrue(resources)
        for resource in resources:
            kind = resource["kind"]
            if kind in VALIDATORS:
                errors = sorted(VALIDATORS[kind].iter_errors(resource), key=lambda error: error.json_path)
                self.assertFalse(errors, "\n".join(f"{kind}/{resource['metadata']['name']} {error.json_path}: {error.message}" for error in errors))
                self.assertEqual(resource["apiVersion"], "kafka.strimzi.io/v1")
            if kind not in {"StorageClass", "Namespace"}:
                self.assertEqual(resource["metadata"].get("namespace"), namespace)
        return resources

    def one(self, resources: list[dict], kind: str) -> dict:
        matches = [resource for resource in resources if resource["kind"] == kind]
        self.assertEqual(len(matches), 1, f"Expected one {kind}; got {len(matches)}")
        return matches[0]

    def kafka_defaults(self, resources: list[dict]) -> dict:
        kafka = self.one(resources, "Kafka")["spec"]["kafka"]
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
        self.assertFalse(any(resource["kind"] == "Secret" for resource in resources))
        return kafka

    def durable_pools(self, pools: list[dict]) -> None:
        for pool in pools:
            self.assertEqual(pool["spec"]["replicas"], 3)
            self.assertEqual(pool["metadata"]["annotations"]["helm.sh/resource-policy"], "keep")
            for volume in pool["spec"]["storage"]["volumes"]:
                self.assertEqual(volume["type"], "persistent-claim")
                self.assertFalse(volume["deleteClaim"])

    def test_helm_lint_all_profiles(self) -> None:
        for mode in ("eks", "local"):
            for tiered in (True, False):
                with self.subTest(mode=mode, tiered=tiered):
                    result = invoke("lint", fixture(mode, tiered), local=mode == "local")
                    self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_eks_uses_separate_durable_pools_and_workload_identity(self) -> None:
        resources = self.render()
        kafka = self.kafka_defaults(resources)
        pools = [resource for resource in resources if resource["kind"] == "KafkaNodePool"]
        self.assertEqual(len(pools), 2)
        self.assertEqual({tuple(pool["spec"]["roles"]) for pool in pools}, {("broker",), ("controller",)})
        self.durable_pools(pools)
        for pool in pools:
            pod = pool["spec"]["template"]["pod"]
            self.assertTrue(pod["affinity"]["podAntiAffinity"]["requiredDuringSchedulingIgnoredDuringExecution"])
            self.assertTrue(any(rule["topologyKey"] == "topology.kubernetes.io/zone" for rule in pod["topologySpreadConstraints"]))
            for volume in pool["spec"]["storage"]["volumes"]:
                self.assertEqual(volume["class"], "kafka-gp3")
        storage = self.one(resources, "StorageClass")
        self.assertEqual(storage["provisioner"], "ebs.csi.aws.com")
        self.assertEqual(storage["parameters"]["type"], "gp3")
        self.assertEqual(storage["reclaimPolicy"], "Retain")
        self.assertEqual(storage["volumeBindingMode"], "WaitForFirstConsumer")
        manager = kafka["tieredStorage"]["remoteStorageManager"]
        self.assertEqual(manager["className"], "io.aiven.kafka.tieredstorage.RemoteStorageManager")
        self.assertEqual(manager["classPath"], "/opt/kafka/plugins/tiered-storage/*")
        self.assertEqual(manager["config"]["storage.backend.class"], "io.aiven.kafka.tieredstorage.storage.s3.S3Storage")
        self.assertEqual(manager["config"]["key.prefix"], "helm-validation/kafka/")
        self.assertEqual(kafka["config"]["rlmm.config.remote.log.metadata.topic.replication.factor"], 3)
        serialized = json.dumps(resources).lower()
        for forbidden in ("aws_access_key_id", "aws_secret_access_key", "aws_session_token", "storage.aws.access.key.id", "storage.aws.secret.access.key", "storage.s3.endpoint.url"):
            self.assertNotIn(forbidden, serialized)

    def test_local_minio_credentials_and_bucket_initialization(self) -> None:
        resources = self.render(mode="local")
        kafka = self.kafka_defaults(resources)
        pools = [resource for resource in resources if resource["kind"] == "KafkaNodePool"]
        self.assertEqual(len(pools), 1)
        self.assertEqual(set(pools[0]["spec"]["roles"]), {"broker", "controller"})
        self.durable_pools(pools)
        self.assertFalse(any(resource["kind"] == "StorageClass" for resource in resources))
        config = kafka["tieredStorage"]["remoteStorageManager"]["config"]
        self.assertEqual(config["storage.s3.endpoint.url"], "http://kafka-minio:9000")
        self.assertEqual(str(config["storage.s3.path.style.access.enabled"]).lower(), "true")
        minio = self.one(resources, "StatefulSet")
        self.assertEqual(minio["metadata"]["name"], "kafka-minio")
        pvc = self.one(resources, "PersistentVolumeClaim")
        self.assertEqual(pvc["metadata"]["annotations"]["helm.sh/resource-policy"], "keep")
        initialization = self.one(resources, "Job")
        hooks = initialization["metadata"]["annotations"]
        self.assertEqual(initialization["metadata"]["name"], "kafka-minio-init")
        self.assertEqual(set(hooks["helm.sh/hook"].split(",")), {"post-install", "post-upgrade"})
        self.assertEqual(set(hooks["helm.sh/hook-delete-policy"].split(",")), {"before-hook-creation", "hook-succeeded"})
        self.assertIn("StorageProbe", json.dumps(initialization))
        for workload in (pools[0], minio, initialization):
            references = [item["secretKeyRef"] for item in dictionaries(workload) if "secretKeyRef" in item]
            self.assertEqual({reference["key"] for reference in references}, {"root-user", "root-password"})
            self.assertTrue(all(reference["name"] == "helm-minio-credentials" for reference in references))

    def test_local_can_choose_separate_roles(self) -> None:
        resources = self.render({"kafka": {"combinedRoles": False}}, mode="local")
        pools = [resource for resource in resources if resource["kind"] == "KafkaNodePool"]
        self.assertEqual(len(pools), 2)
        self.assertEqual({tuple(pool["spec"]["roles"]) for pool in pools}, {("broker",), ("controller",)})
        self.durable_pools(pools)

    def test_disabled_tiering_needs_no_bucket_or_minio_secret(self) -> None:
        for mode in ("eks", "local"):
            with self.subTest(mode=mode):
                resources = self.render({"tieredStorage": {"bucket": "", "region": "", "prefix": ""}, "minio": {"existingSecret": ""}}, mode=mode, tiered=False)
                kafka = self.kafka_defaults(resources)
                self.assertNotIn("tieredStorage", kafka)
                self.assertFalse(any(name.startswith(("rsm.config.", "rlmm.config.", "remote.log.")) for name in kafka["config"]))
                self.assertFalse(any(resource["kind"] in {"StatefulSet", "Job", "PersistentVolumeClaim"} for resource in resources))
                self.assertNotIn("aws_access_key_id", json.dumps(resources).lower())

    def test_external_listener_is_private_and_tls(self) -> None:
        resources = self.render({"external": {"enabled": True, "allowedCidrs": ["10.20.0.0/16"]}})
        kafka = self.one(resources, "Kafka")["spec"]["kafka"]
        listener = next(item for item in kafka["listeners"] if item["name"] == "external")
        self.assertTrue(listener["tls"])
        self.assertEqual(listener["authentication"]["type"], "tls")
        self.assertEqual(listener["configuration"]["loadBalancerSourceRanges"], ["10.20.0.0/16"])
        self.assertEqual(listener["configuration"]["bootstrap"]["annotations"]["service.beta.kubernetes.io/aws-load-balancer-scheme"], "internal")

    def test_service_account_is_stable_across_release_names(self) -> None:
        for release in ("helm-first", "helm-second"):
            with self.subTest(release=release):
                resources = self.render(release=release)
                kafka = self.one(resources, "Kafka")
                self.assertEqual(kafka["metadata"]["name"], "kafka")
                verifier = self.one(resources, "Deployment")
                self.assertEqual(verifier["spec"]["template"]["spec"]["serviceAccountName"], "kafka-kafka")
        renamed = self.render({"kafka": {"name": "other-kafka"}})
        self.assertEqual(self.one(renamed, "Deployment")["spec"]["template"]["spec"]["serviceAccountName"], "other-kafka-kafka")

    def test_exported_environment_renders_secret_free_helm_values(self) -> None:
        renderer = ROOT / "scripts/render-helm-values.py"
        environment = {
            key: value for key, value in os.environ.items()
            if not key.startswith(("HELM_", "KAFKA_", "RSM_", "AWS_", "S3_", "STRIMZI_", "AIVEN_", "EKS_", "MINIO_", "TIERED_STORAGE_"))
        }
        environment.update({
            "KAFKA_CLUSTER_NAME": "rendered-kafka", "KAFKA_SERVICE_ACCOUNT_NAME": "rendered-kafka-kafka",
            "KAFKA_EKS_IMAGE": "example.invalid/kafka:4.3.1-rsm1.1.1-strimzi1.2.0",
            "TIERED_STORAGE_ENABLED": "true", "S3_BUCKET": "renderer-validation-only",
            "S3_REGION": "us-east-1", "S3_PREFIX": "renderer-validation/kafka",
            "KAFKA_VOLUME_SIZE": "120Gi", "HELM_LOCAL_VOLUME_SIZE": "12Gi",
            "HELM_MINIO_SECRET": "rendered-minio-credentials",
            # Synthetic markers prove credential contents never enter values.
            "MINIO_ROOT_USER": "must-not-appear-user", "MINIO_ROOT_PASSWORD": "must-not-appear-password",
            "AWS_ACCESS_KEY_ID": "must-not-appear-aws-id", "AWS_SECRET_ACCESS_KEY": "must-not-appear-aws-secret",
        })
        for mode in ("eks", "local"):
            with self.subTest(mode=mode):
                result = subprocess.run([sys.executable, str(renderer), "--mode", mode],
                                        cwd=ROOT, env=environment, capture_output=True, text=True,
                                        encoding="utf-8", timeout=30, check=False)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertNotIn("must-not-appear", result.stdout)
                for forbidden in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "MINIO_ROOT_PASSWORD", "root-password"):
                    self.assertNotIn(forbidden, result.stdout)
                values = json.loads(result.stdout)
                self.assertEqual(values["deploymentMode"], mode)
                self.assertEqual(values["tieredStorage"]["prefix"], "renderer-validation/kafka")
                resources = self.render(values, mode=mode, namespace="renderer-check")
                kafka = self.one(resources, "Kafka")
                self.assertEqual(kafka["metadata"]["name"], "rendered-kafka")
                pools = [resource for resource in resources if resource["kind"] == "KafkaNodePool"]
                self.durable_pools(pools)
                if mode == "eks":
                    self.assertEqual({tuple(pool["spec"]["roles"]) for pool in pools}, {("broker",), ("controller",)})
                    broker = next(pool for pool in pools if pool["spec"]["roles"] == ["broker"])
                    self.assertEqual(broker["spec"]["storage"]["volumes"][0]["size"], "120Gi")
                    self.assertNotIn("aws_access_key_id", json.dumps(resources).lower())
                else:
                    self.assertEqual(len(pools), 1)
                    self.assertEqual(set(pools[0]["spec"]["roles"]), {"broker", "controller"})
                    self.assertEqual(pools[0]["spec"]["storage"]["volumes"][0]["size"], "12Gi")
                    self.assertEqual(values["minio"]["existingSecret"], "rendered-minio-credentials")
                verifier = self.one(resources, "Deployment")
                self.assertEqual(verifier["spec"]["template"]["spec"]["serviceAccountName"], "rendered-kafka-kafka")
        for changes in ({"KAFKA_BROKER_COUNT": "2"}, {"KAFKA_SERVICE_ACCOUNT_NAME": "wrong-account"},
                        {"TIERED_STORAGE_ENABLED": "yes"}, {"EKS_EXTERNAL_ENABLED": "true", "EKS_EXTERNAL_CIDRS": ""}):
            with self.subTest(invalid_environment=changes):
                result = subprocess.run([sys.executable, str(renderer), "--mode", "eks"],
                                        cwd=ROOT, env={**environment, **changes}, capture_output=True,
                                        text=True, encoding="utf-8", timeout=30, check=False)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("Cannot render Helm values:", result.stderr)
                self.assertFalse(result.stdout.strip())

    def test_invalid_values_are_rejected(self) -> None:
        invalid = [
            {"deploymentMode": "unknown"}, {"strimziVersion": "latest"}, {"aivenRsmVersion": "latest"},
            {"kafka": {"version": "4.3.0"}}, {"kafka": {"metadataVersion": "4.2-IV0"}},
            {"kafka": {"image": ""}}, {"kafka": {"image": "example.invalid/kafka"}},
            {"kafka": {"image": "example.invalid/kafka:latest"}},
            {"kafka": {"brokers": {"replicas": 2}}}, {"kafka": {"brokers": {"replicas": 4}}},
            {"kafka": {"controllers": {"replicas": 2}}}, {"kafka": {"combinedRoles": True}},
            {"kafka": {"serviceAccountName": "unrelated"}},
            {"kafka": {"brokers": {"storage": {"size": "0Gi"}}}},
            {"scheduling": {"hostnameAntiAffinity": "preferred"}}, {"scheduling": {"zoneSpread": False}},
            {"minio": {"enabled": True}},
            {"tieredStorage": {"bucket": ""}}, {"tieredStorage": {"region": ""}},
            {"tieredStorage": {"prefix": ""}}, {"tieredStorage": {"prefix": "*"}},
            {"tieredStorage": {"prefix": "kafka/../other"}}, {"tieredStorage": {"prefix": "kafka//other"}},
            {"tieredStorage": {"prefix": "kafka/"}}, {"tieredStorage": {"cachePath": "relative/cache"}},
            {"tieredStorage": {"cachePath": "/tmp/tiered-cache"}}, {"tieredStorage": {"cacheBytes": 0}},
            {"tieredStorage": {"chunkBytes": 0}}, {"tieredStorage": {"uploadBytesPerSecond": 1}},
            {"kafka": {"retention": {"localMs": 700000000, "totalMs": 600000000}}},
            {"external": {"enabled": True, "allowedCidrs": []}},
            {"external": {"enabled": True, "allowedCidrs": ["not-a-network"]}},
            {"metrics": {"enabled": False, "serviceMonitor": {"enabled": True}}},
        ]
        for changes in invalid:
            with self.subTest(changes=changes):
                result = invoke("template", overlay(fixture(), changes))
                self.assertNotEqual(result.returncode, 0, f"Invalid Helm values were accepted: {changes}")
                self.assertFalse(result.stdout.strip(), "Invalid values must not emit partial deployment manifests")
        for namespace in ("Invalid_Namespace", "x" * 41):
            with self.subTest(namespace=namespace):
                result = invoke("template", fixture(), namespace=namespace)
                self.assertNotEqual(result.returncode, 0)
        for changes in ({"minio": {"existingSecret": ""}}, {"minio": {"image": "minio:latest"}},
                        {"external": {"enabled": True, "allowedCidrs": ["10.20.0.0/16"]}}):
            with self.subTest(local_changes=changes):
                result = invoke("template", overlay(fixture("local"), changes), local=True)
                self.assertNotEqual(result.returncode, 0)

    def test_packaged_shared_configuration_matches_repository(self) -> None:
        sources = {
            "broker.properties": ROOT / "config/broker.properties",
            "jmx-exporter.yaml": ROOT / "kubernetes/monitoring/jmx-exporter.yaml",
            "kafka.json": ROOT / "kubernetes/kafka/kafka.json",
            "node-pool.json": ROOT / "kubernetes/kafka/node-pool.json",
            "verifier-user.json": ROOT / "kubernetes/kafka/verifier-user.json",
            "verifier-deployment.json": ROOT / "kubernetes/kafka/verifier-deployment.json",
            "service-monitor.json": ROOT / "kubernetes/monitoring/service-monitor.json",
            "gp3.json": ROOT / "kubernetes/storage/gp3.json",
        }
        for name, source in sources.items():
            with self.subTest(file=name):
                self.assertEqual((CHART / "files" / name).read_bytes(), source.read_bytes(),
                                 f"Packaged {name} drifted from the configuration used by Docker/Python rendering")
        resources = self.render()
        metrics = next(resource for resource in resources if resource["kind"] == "ConfigMap" and resource["metadata"]["name"] == "kafka-metrics")
        self.assertEqual(YAML.safe_load(metrics["data"]["kafka-metrics-config.yml"]),
                         YAML.safe_load((ROOT / "kubernetes/monitoring/jmx-exporter.yaml").read_text(encoding="utf-8")))


def main() -> int:
    global CHART, HELM, YAML, VALIDATORS
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--offline", action="store_true")
    parser.add_argument("--schema-cache", type=Path, default=ROOT / ".cache/strimzi-1.2.0")
    parser.add_argument("--chart", type=Path, default=CHART)
    parser.add_argument("--helm-bin", default=os.environ.get("HELM_BIN", "helm"))
    args = parser.parse_args()
    CHART = args.chart.resolve()
    HELM = shutil.which(args.helm_bin) or args.helm_bin
    try:
        import yaml
        from jsonschema import Draft7Validator
        YAML = yaml
        if not (CHART / "Chart.yaml").is_file():
            raise ValueError(f"Missing application chart: {CHART}")
        version = subprocess.run(helm_command(["version", "--short"]), capture_output=True, text=True, timeout=30, check=False)
        if version.returncode:
            raise ValueError(f"Cannot run Helm: {version.stderr or version.stdout}; use --helm-bin if needed")
        print(f"Helm: {version.stdout.strip()}", flush=True)
        helper = schema_helpers()
        for kind, (name, checksum) in helper.SCHEMAS.items():
            crd = YAML.safe_load(helper.verified_bytes(args.schema_cache, name, checksum, args.offline))
            served = next(item for item in crd["spec"]["versions"] if item["name"] == "v1" and item["served"])
            schema = copy.deepcopy(served["schema"]["openAPIV3Schema"])
            helper.reject_unknown_fields(schema)
            VALIDATORS[kind] = Draft7Validator(schema)
    except ImportError as error:
        print(f"Helm checker dependency missing: {error}; install tests/static/requirements.txt", file=sys.stderr)
        return 1
    except (OSError, ValueError, KeyError, StopIteration, subprocess.SubprocessError) as error:
        print(f"Cannot prepare Helm checks: {error}", file=sys.stderr)
        return 1
    result = unittest.main(argv=[sys.argv[0]], verbosity=2, exit=False).result
    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    raise SystemExit(main())
