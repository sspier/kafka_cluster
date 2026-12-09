#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/common.sh"

: "${HELM_DEPLOYMENT_MODE:=local}" "${HELM_RELEASE_NAME:=$KAFKA_CLUSTER_NAME}"
: "${HELM_NAMESPACE:=$KAFKA_NAMESPACE}" "${HELM_WAIT_TIMEOUT:=900s}"
: "${HELM_BIN:=helm}" "${HELM_MINIO_SECRET:=kafka-minio-credentials}"
export HELM_DEPLOYMENT_MODE HELM_MINIO_SECRET
[[ "$HELM_DEPLOYMENT_MODE" == local || "$HELM_DEPLOYMENT_MODE" == eks ]] || fail 'HELM_DEPLOYMENT_MODE must be local or eks'
action=${1:-status}

# Lint/template can run in an existing local Helm image without a cluster or
# network. Deployment always uses the host Helm executable and kubeconfig.
helm_cmd() {
  if [[ -n ${HELM_DOCKER_IMAGE:-} ]]; then
    [[ "$action" == lint || "$action" == render ]] || fail 'HELM_DOCKER_IMAGE supports lint/render only; use host Helm for deployment'
    require_command docker
    MSYS_NO_PATHCONV=1 docker run --rm --pull=never --network none \
      --mount "type=bind,source=$(cli_path "$ROOT_DIR"),target=/work,readonly" \
      --workdir /work "$HELM_DOCKER_IMAGE" "$@"
  else
    require_command "$HELM_BIN"
    "$HELM_BIN" "$@"
  fi
}
helm_path() {
  if [[ -n ${HELM_DOCKER_IMAGE:-} ]]; then printf '/work/%s\n' "$1"; else cli_path "$ROOT_DIR/$1"; fi
}
check_cluster() {
  require_command kubectl
  kubectl --request-timeout=10s cluster-info >/dev/null || fail 'Kubernetes cluster unavailable; configure and check the intended kubectl context'
  [[ -z ${HELM_DOCKER_IMAGE:-} ]] || fail 'Deployment requires host Helm; unset HELM_DOCKER_IMAGE'
}
values_file=
secret_dir=
cleanup() {
  [[ -z "$values_file" ]] || rm -f -- "$values_file"
  if [[ -n "$secret_dir" ]]; then
    rm -f -- "$secret_dir/root-user" "$secret_dir/root-password"
    rmdir -- "$secret_dir"
  fi
}
trap cleanup EXIT
chart_args() {
  require_command "$PYTHON"
  mkdir -p "$ROOT_DIR/.cache"
  values_file=$(mktemp "$ROOT_DIR/.cache/helm-values.XXXXXX.json")
  # Git Bash must preserve container paths stored in exported dotenv variables.
  MSYS2_ENV_CONV_EXCL='*' "$PYTHON" "$ROOT_DIR/scripts/render-helm-values.py" --mode "$HELM_DEPLOYMENT_MODE" > "$values_file"
  CHART_ARGS=(--namespace "$HELM_NAMESPACE")
  if [[ "$HELM_DEPLOYMENT_MODE" == local ]]; then CHART_ARGS+=(--values "$(helm_path charts/kafka/values-local.yaml)"); fi
  CHART_ARGS+=(--values "$(helm_path "${values_file#"$ROOT_DIR/"}")")
}

case "$action" in
  lint|render)
    chart_args
    if [[ "$action" == lint ]]; then
      helm_cmd lint "$(helm_path charts/kafka)" --strict "${CHART_ARGS[@]}"
    else
      helm_cmd template "$HELM_RELEASE_NAME" "$(helm_path charts/kafka)" "${CHART_ARGS[@]}"
    fi
    ;;
  install-operator)
    check_cluster
    kubectl create namespace "$HELM_NAMESPACE" --dry-run=client -o yaml | kubectl apply -f -
    helm_cmd repo add strimzi https://strimzi.io/charts/ --force-update
    helm_cmd repo update strimzi
    helm_cmd upgrade --install strimzi strimzi/strimzi-kafka-operator \
      --version "$STRIMZI_VERSION" --namespace "${STRIMZI_NAMESPACE:-strimzi-system}" --create-namespace \
      --values "$(cli_path "$ROOT_DIR/kubernetes/operator/values.yaml")" \
      --set-string "watchNamespaces[0]=$HELM_NAMESPACE" --wait --timeout "$HELM_WAIT_TIMEOUT"
    kubectl wait --for=condition=Established --timeout=120s \
      crd/kafkas.kafka.strimzi.io crd/kafkanodepools.kafka.strimzi.io crd/kafkausers.kafka.strimzi.io
    ;;
  create-minio-secret)
    [[ "$HELM_DEPLOYMENT_MODE" == local && "$TIERED_STORAGE_ENABLED" == true ]] || fail 'MinIO credentials are only used for local Kubernetes with tiering enabled'
    check_cluster
    [[ -n ${MINIO_ROOT_USER:-} && -n ${MINIO_ROOT_PASSWORD:-} ]] || fail 'Set MINIO_ROOT_USER and MINIO_ROOT_PASSWORD in .env first'
    kubectl get namespace "$HELM_NAMESPACE" >/dev/null || fail 'Create the namespace first with helm-install-operator'
    # Avoid credentials in process arguments, chart values or Helm release data.
    umask 077
    mkdir -p "$ROOT_DIR/.cache"
    secret_dir=$(mktemp -d "$ROOT_DIR/.cache/helm-secret.XXXXXX")
    printf '%s' "$MINIO_ROOT_USER" > "$secret_dir/root-user"
    printf '%s' "$MINIO_ROOT_PASSWORD" > "$secret_dir/root-password"
    kubectl -n "$HELM_NAMESPACE" create secret generic "$HELM_MINIO_SECRET" \
      --from-file="root-user=$(cli_path "$secret_dir/root-user")" \
      --from-file="root-password=$(cli_path "$secret_dir/root-password")" \
      --dry-run=client -o yaml | kubectl apply -f -
    ;;
  deploy)
    chart_args
    check_cluster
    kubectl get crd kafkas.kafka.strimzi.io kafkanodepools.kafka.strimzi.io kafkausers.kafka.strimzi.io >/dev/null || fail 'Install Strimzi first with helm-install-operator'
    if [[ "$HELM_DEPLOYMENT_MODE" == local && "$TIERED_STORAGE_ENABLED" == true ]]; then
      kubectl -n "$HELM_NAMESPACE" get secret "$HELM_MINIO_SECRET" >/dev/null || fail 'Create the existing MinIO Secret with helm-create-minio-secret first'
    elif [[ "$HELM_DEPLOYMENT_MODE" == eks ]]; then
      require_command aws
      aws sts get-caller-identity --region "$S3_REGION" >/dev/null
      kubectl get csidriver ebs.csi.aws.com >/dev/null || fail 'EKS requires the EBS CSI driver'
      if [[ "$TIERED_STORAGE_ENABLED" == true ]]; then
        eks_cluster=${EKS_CLUSTER_NAME:-${TF_VAR_cluster_name:-}}
        [[ -n "$eks_cluster" ]] || fail 'Set EKS_CLUSTER_NAME for the existing EKS cluster'
        association_count=$(aws eks list-pod-identity-associations --cluster-name "$eks_cluster" \
          --namespace "$HELM_NAMESPACE" --service-account "$KAFKA_CLUSTER_NAME-kafka" \
          --region "$S3_REGION" --no-paginate --query 'length(associations)' --output text)
        [[ "$association_count" == 1 ]] || fail 'Apply Terraform first: a unique Pod Identity association is required for this namespace and ServiceAccount'
        kubectl -n kube-system get daemonset eks-pod-identity-agent >/dev/null
      fi
      if [[ ${EKS_EXTERNAL_ENABLED:-false} == true ]]; then kubectl -n kube-system get deployment aws-load-balancer-controller >/dev/null; fi
    fi
    # Existing kubectl-managed CRs are deliberately not force-adopted. Review
    # chart output and follow the migration guidance before switching a cluster.
    helm_cmd upgrade --install "$HELM_RELEASE_NAME" "$(helm_path charts/kafka)" \
      "${CHART_ARGS[@]}" --wait --timeout "$HELM_WAIT_TIMEOUT"
    kubectl -n "$HELM_NAMESPACE" wait kafka/"$KAFKA_CLUSTER_NAME" --for=condition=Ready --timeout="$HELM_WAIT_TIMEOUT"
    kubectl -n "$HELM_NAMESPACE" wait kafkauser/kafka-verifier --for=condition=Ready --timeout=180s
    kubectl -n "$HELM_NAMESPACE" rollout status deployment/kafka-verifier --timeout=180s
    if [[ "$TIERED_STORAGE_ENABLED" == true ]]; then
      endpoint=-
      if [[ "$HELM_DEPLOYMENT_MODE" == local ]]; then endpoint="http://$KAFKA_CLUSTER_NAME-minio:9000"; fi
      MSYS_NO_PATHCONV=1 kubectl -n "$HELM_NAMESPACE" exec deployment/kafka-verifier -- \
        java -cp '/opt/kafka/verification:/opt/kafka/libs/*:/opt/kafka/plugins/tiered-storage/*' \
        StorageProbe check "$S3_BUCKET" "$S3_REGION" "$S3_PREFIX/" "$endpoint"
    fi
    ;;
  status)
    check_cluster
    helm_cmd status "$HELM_RELEASE_NAME" --namespace "$HELM_NAMESPACE"
    kubectl -n "$HELM_NAMESPACE" get kafka,kafkanodepool,kafkauser,pods,pvc,services
    ;;
  *) fail 'Usage: scripts/helm.sh {lint|render|install-operator|create-minio-secret|deploy|status}' ;;
esac
