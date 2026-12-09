#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/common.sh"
require_command terraform
TF_DIR=$(cli_path "${TF_DIR:-"$ROOT_DIR/terraform/environments/eks"}")
case ${1:-} in
  init) terraform -chdir="$TF_DIR" init ;;
  plan|apply)
    require_command aws
    aws sts get-caller-identity >/dev/null || fail 'AWS credentials unavailable; configure your AWS profile/SSO session'
    terraform -chdir="$TF_DIR" "${1}"
    ;;
  *) fail 'Usage: terraform.sh init|plan|apply' ;;
esac
