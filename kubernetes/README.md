# Kubernetes configuration

The application resources can also be installed using [`charts/kafka`](../charts/kafka/).
See [Helm deployment](../docs/helm-deployment.md) for local Kubernetes with MinIO
and EKS with S3. The original manifest workflow below remains available.

Run `bash scripts/eks.sh render` to produce a complete manifest from these templates and the exported `.env` settings. `make eks-deploy` validates resources against the live API before applying them. See [EKS deployment](../docs/eks-deployment.md) for the image, Terraform, workload identity, and acceptance-test workflow.

- `operator/values.yaml` supplies resource limits to the pinned Strimzi 1.2.0 Helm chart.
- `kafka/kafka.json` configures Kafka 4.3.1, mutual TLS client listeners, rack awareness, health probes, metrics, and the operator-managed PDB and ServiceAccount template.
- `kafka/node-pool.json` is rendered into separate three-node broker and controller pools with EBS storage, hostname anti-affinity, and availability-zone spread.
- `kafka/verifier-user.json` and `kafka/verifier-deployment.json` provide the acceptance-test client and mounted TLS credentials.
- `storage/gp3.json` provisions encrypted EBS with retained PVCs and `WaitForFirstConsumer` volume binding.
- `monitoring/` contains JMX exporter rules and an optional ServiceMonitor. Prometheus is not required for Kafka startup.

Strimzi creates the broker/controller Services, `<cluster>-kafka` ServiceAccount, and the PDB from the Kafka custom resource. Creating another manually named ServiceAccount or replacing the operator's Services would break this integration. The tiered-storage block and optional private NLB listener are rendered by `scripts/render-kafka.py` using the pinned CRD schema.

Validate all tiered-storage and external-listener combinations against the official, checksum-pinned Strimzi 1.2.0 CRDs:

```bash
python -m pip install -r tests/static/requirements.txt
python tests/static/check_strimzi_schema.py
```

The first run caches the release schemas in `.cache/strimzi-1.2.0`. Later runs support `--offline`. The checker rejects unknown fields that Kubernetes could otherwise prune; Kubernetes CEL validations still run during deployment's server-side dry-run.
