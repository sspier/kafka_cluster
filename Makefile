SHELL := bash
.SHELLFLAGS := -eu -o pipefail -c
.DEFAULT_GOAL := help
.NOTPARALLEL: integration
.PHONY: help local-up local-down local-reset status create-topic create-tiered-topic produce consume verify-cluster verify-tiered-storage verify-failover docker-build docker-build-eks terraform-init terraform-plan terraform-apply eks-install-operator eks-deploy eks-status eks-destroy-kafka eks-render eks-monitors helm-lint helm-render helm-install-operator helm-create-minio-secret helm-deploy helm-status helm-check check integration

help: ## Show commands; TARGET=eks selects the same verification scripts on EKS
	@awk 'BEGIN {FS = ":.*## "} /^[a-zA-Z0-9_-]+:.*## / {printf "%-25s %s\n", $$1, $$2}' $(MAKEFILE_LIST)
local-up: ## Build images, initialize MinIO when enabled, and wait for three healthy brokers
	bash scripts/local.sh up
local-down: ## Stop containers and preserve Kafka/MinIO volumes
	bash scripts/local.sh down
local-reset: ## Delete local data after typing DELETE (or CONFIRM_RESET=DELETE)
	bash scripts/local.sh reset
status: ## Show local services
	bash scripts/local.sh status
create-topic: ## Create demo with six partitions and RF=3 (override TOPIC/PARTITIONS)
	bash scripts/create-topic.sh false
create-tiered-topic: ## Create tiered-demo using explicitly small DEMO topic settings
	bash scripts/create-topic.sh true
produce: ## Produce deterministic data (fresh topic only; default tiered-demo)
	bash scripts/produce-test-data.sh
consume: ## Check every deterministic record from offset zero
	bash scripts/consume-test-data.sh
verify-cluster: ## Verify broker count, RF, ISR, producer and consumer
	bash scripts/verify-cluster.sh
verify-tiered-storage: ## Prove uploads, local deletion and byte-exact remote Kafka reads
	bash scripts/verify-tiered-storage.sh
verify-failover: ## Local controlled broker failure, writes/reads, and ISR recovery
	bash scripts/verify-failover.sh
docker-build: ## Build local Kafka and enabled support images
	bash scripts/local.sh build
docker-build-eks: ## Build Strimzi image target with KAFKA_EKS_IMAGE registry tag
	bash scripts/build-eks-image.sh
terraform-init: ## Initialize pinned Terraform provider
	bash scripts/terraform.sh init
terraform-plan: ## Preview S3/IAM/Pod Identity for existing EKS
	bash scripts/terraform.sh plan
terraform-apply: ## Apply Terraform resources (Terraform asks for confirmation)
	bash scripts/terraform.sh apply
eks-install-operator: ## Install pinned Strimzi 1.2.0 with Helm
	bash scripts/eks.sh install-operator
eks-deploy: ## Server-validate manifests and deploy Kafka plus TLS verification client
	bash scripts/eks.sh deploy
eks-status: ## Describe EKS Kafka pods, storage and listeners
	bash scripts/eks.sh status
eks-destroy-kafka: ## Remove Kafka resources while retaining EBS PVCs and S3
	bash scripts/eks.sh destroy-kafka
eks-render: ## Render all manifests as Kubernetes JSON
	bash scripts/eks.sh render
eks-monitors: ## Install optional ServiceMonitor into an existing Prometheus Operator
	bash scripts/eks.sh monitors
helm-lint: ## Lint the application chart using .env (local Kubernetes by default)
	bash scripts/helm.sh lint
helm-render: ## Render the chart without accessing Kubernetes or AWS
	bash scripts/helm.sh render
helm-install-operator: ## Install pinned Strimzi into the selected Kubernetes context
	bash scripts/helm.sh install-operator
helm-create-minio-secret: ## Create local Kubernetes MinIO credentials from .env
	bash scripts/helm.sh create-minio-secret
helm-deploy: ## Install or upgrade Kafka via Helm (HELM_DEPLOYMENT_MODE=local|eks)
	bash scripts/helm.sh deploy
helm-status: ## Show Helm release and Kubernetes resources
	bash scripts/helm.sh status
helm-check: ## Test Helm rendering against the pinned official Strimzi schemas
	python tests/static/check_helm.py --offline
check: ## Run offline configuration and shell checks
	bash scripts/check.sh
integration: verify-cluster verify-tiered-storage verify-failover ## Run live local acceptance suite
