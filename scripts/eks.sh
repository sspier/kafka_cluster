#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.sh
source "$SCRIPT_DIR/common.sh"

KAFKA_NAMESPACE="${KAFKA_NAMESPACE:-kafka}"
KAFKA_CLUSTER_NAME="${KAFKA_CLUSTER_NAME:-kafka}"
STRIMZI_NAMESPACE="${STRIMZI_NAMESPACE:-strimzi-system}"
STRIMZI_VERSION="${STRIMZI_VERSION:-1.2.0}"
EKS_WAIT_TIMEOUT="${EKS_WAIT_TIMEOUT:-900s}"

check_cluster() {
  require_command kubectl
  kubectl --request-timeout=10s cluster-info >/dev/null || fail "Kubernetes cluster is unreachable. Configure the existing EKS cluster with aws eks update-kubeconfig --name <cluster> --region <region>."
}

render() {
  require_command "${PYTHON:-python3}"
  MSYS2_ENV_CONV_EXCL='*' "${PYTHON:-python3}" "$ROOT_DIR/scripts/render-kafka.py" "$@"
}

apply_section() {
  local section="$1"
  local manifest
  manifest="$(mktemp)"
  # Materialize before kubectl so rendering failures cannot produce partial input.
  if ! render --section "$section" > "$manifest"; then
    rm -f -- "$manifest"
    fail "Failed to render Kubernetes $section resources."
  fi
  if ! kubectl apply --dry-run=server -f "$manifest" >/dev/null; then
    rm -f -- "$manifest"
    fail "Server validation of Kubernetes $section resources failed. Check the installed Strimzi 1.2.0 CRDs and cluster permissions."
  fi
  if ! kubectl apply -f "$manifest"; then
    rm -f -- "$manifest"
    fail "Applying Kubernetes $section resources failed."
  fi
  rm -f -- "$manifest"
}

case "${1:-status}" in
  install-operator)
    check_cluster
    require_command helm
    [[ "$STRIMZI_VERSION" == "1.2.0" ]] || fail "Only Strimzi 1.2.0 has been validated by this repository."
    kubectl create namespace "$KAFKA_NAMESPACE" --dry-run=client -o yaml | kubectl apply -f -
    helm repo add strimzi https://strimzi.io/charts/ --force-update
    helm repo update strimzi
    helm upgrade --install strimzi strimzi/strimzi-kafka-operator \
      --version "$STRIMZI_VERSION" --namespace "$STRIMZI_NAMESPACE" --create-namespace \
      --values "$ROOT_DIR/kubernetes/operator/values.yaml" \
      --set-string "watchNamespaces[0]=$KAFKA_NAMESPACE" \
      --wait --timeout "$EKS_WAIT_TIMEOUT"
    kubectl wait --for=condition=Established --timeout=120s \
      crd/kafkas.kafka.strimzi.io crd/kafkanodepools.kafka.strimzi.io crd/kafkausers.kafka.strimzi.io
    ;;
  deploy)
    check_cluster
    require_command aws
    aws sts get-caller-identity --region "${S3_REGION:-us-east-1}" >/dev/null || fail "AWS credentials are unavailable. Authenticate before deploying to EKS."
    kubectl get crd kafkas.kafka.strimzi.io >/dev/null || fail "Install the Strimzi operator first: make eks-install-operator."
    kubectl get csidriver ebs.csi.aws.com >/dev/null || fail "The existing EKS cluster requires the Amazon EBS CSI driver add-on with gp3 support."
    if [[ "${TIERED_STORAGE_ENABLED:-true}" == "true" ]]; then
      expected_account="${KAFKA_CLUSTER_NAME}-kafka"
      [[ "${KAFKA_SERVICE_ACCOUNT_NAME:-$expected_account}" == "$expected_account" ]] || fail "Pod Identity must target the Strimzi-generated ServiceAccount $expected_account."
      eks_cluster="${EKS_CLUSTER_NAME:-${TF_VAR_cluster_name:-}}"
      [[ -n "$eks_cluster" ]] || fail "Set EKS_CLUSTER_NAME (or TF_VAR_cluster_name) to the existing EKS cluster name."
      association_count="$(aws eks list-pod-identity-associations --cluster-name "$eks_cluster" \
        --namespace "$KAFKA_NAMESPACE" --service-account "$expected_account" \
        --region "${S3_REGION:-us-east-1}" --no-paginate --query 'length(associations)' --output text)"
      [[ "$association_count" == "1" ]] || fail "No unique EKS Pod Identity association exists for $KAFKA_NAMESPACE/$expected_account. Apply Terraform first."
      kubectl -n kube-system get daemonset eks-pod-identity-agent >/dev/null || fail "Install the EKS Pod Identity Agent add-on on the existing EKS cluster."
    fi
    if [[ "${EKS_EXTERNAL_ENABLED:-false}" == "true" ]]; then
      kubectl -n kube-system get deployment aws-load-balancer-controller >/dev/null || fail "The optional external listener requires the AWS Load Balancer Controller."
    fi
    apply_section base
    apply_section cluster
    kubectl -n "$KAFKA_NAMESPACE" wait kafka/"$KAFKA_CLUSTER_NAME" --for=condition=Ready --timeout="$EKS_WAIT_TIMEOUT"
    apply_section client
    kubectl -n "$KAFKA_NAMESPACE" wait kafkauser/kafka-verifier --for=condition=Ready --timeout=180s
    kubectl -n "$KAFKA_NAMESPACE" rollout status deployment/kafka-verifier --timeout=180s
    apply_section metrics
    if [[ "${TIERED_STORAGE_ENABLED:-true}" == "true" ]]; then
      # Check the workload's actual SDK credentials and bucket access, rather
      # than relying only on the deployer's own AWS permissions.
      MSYS_NO_PATHCONV=1 kubectl -n "$KAFKA_NAMESPACE" exec deployment/kafka-verifier -- \
        java -cp '/opt/kafka/verification:/opt/kafka/libs/*:/opt/kafka/plugins/tiered-storage/*' \
        StorageProbe check "${S3_BUCKET:?Set S3_BUCKET}" "${S3_REGION:-us-east-1}" "${S3_PREFIX:-kafka}/" - \
        || fail "The verifier workload cannot list the tiered bucket. Check Pod Identity, prefix-scoped IAM permissions, and bucket/region configuration."
    fi
    ;;
  status)
    check_cluster
    kubectl -n "$KAFKA_NAMESPACE" get kafka,kafkanodepool,kafkauser
    kubectl -n "$KAFKA_NAMESPACE" get pods,pvc,services,pdb
    kubectl -n "$KAFKA_NAMESPACE" get kafka "$KAFKA_CLUSTER_NAME" \
      -o jsonpath='{range .status.listeners[*]}{.name}{": "}{.bootstrapServers}{"\n"}{end}'
    ;;
  monitors)
    check_cluster
    kubectl get crd servicemonitors.monitoring.coreos.com >/dev/null || fail "ServiceMonitor requires an existing Prometheus Operator installation."
    apply_section monitors
    ;;
  destroy-kafka)
    check_cluster
    printf 'Removing Kafka cluster %s in namespace %s; retained PVCs and S3 objects remain.\n' "$KAFKA_CLUSTER_NAME" "$KAFKA_NAMESPACE"
    kubectl -n "$KAFKA_NAMESPACE" delete deployment kafka-verifier --ignore-not-found
    kubectl -n "$KAFKA_NAMESPACE" delete kafkauser kafka-verifier --ignore-not-found
    kubectl -n "$KAFKA_NAMESPACE" delete kafka "$KAFKA_CLUSTER_NAME" --ignore-not-found --wait=true --timeout="$EKS_WAIT_TIMEOUT"
    kubectl -n "$KAFKA_NAMESPACE" delete kafkanodepool brokers controllers --ignore-not-found
    kubectl -n "$KAFKA_NAMESPACE" delete configmap kafka-metrics kafka-verifier-config --ignore-not-found
    kubectl -n "$KAFKA_NAMESPACE" delete service kafka-metrics --ignore-not-found
    ;;
  render)
    shift
    render "$@"
    ;;
  *) fail "Usage: scripts/eks.sh {install-operator|deploy|status|monitors|destroy-kafka|render}" ;;
esac
