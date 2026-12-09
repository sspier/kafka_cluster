#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/common.sh"
TARGET=local
case ${1:-} in
  up)
    need_target
    if [[ "$TIERED_STORAGE_ENABLED" == true ]]; then
      password=${MINIO_ROOT_PASSWORD:-}
      [[ -n ${MINIO_ROOT_USER:-} && ${#password} -ge 8 ]] || fail 'Set MINIO_ROOT_USER and a MINIO_ROOT_PASSWORD of at least 8 characters in .env'
      [[ "$MINIO_ROOT_PASSWORD" != '<set-me>' ]] || fail 'Replace the MinIO password placeholder in .env'
    fi
    compose up --build --wait --wait-timeout "$VERIFY_TIMEOUT_SECONDS"
    retry probe health
    ;;
  down) need_target; compose --profile tiered down --remove-orphans ;;
  reset)
    echo 'WARNING: This deletes ALL Kafka and MinIO volumes in this Compose project.' >&2
    if [[ ${CONFIRM_RESET:-} != DELETE ]]; then
      read -r -p 'Type DELETE to remove local data: ' confirmation
      [[ "$confirmation" == DELETE ]] || fail 'Reset cancelled'
    fi
    need_target
    compose --profile tiered down --volumes --remove-orphans
    ;;
  status) need_target; compose --profile tiered ps ;;
  build) need_target; compose build ;;
  *) fail 'Usage: local.sh up|down|reset|status|build' ;;
esac
