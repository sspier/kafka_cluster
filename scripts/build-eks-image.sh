#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/common.sh"
TARGET=local
need_target
[[ -n ${KAFKA_EKS_IMAGE:-} && "$KAFKA_EKS_IMAGE" != *:latest && "$KAFKA_EKS_IMAGE" == *:* && "$KAFKA_EKS_IMAGE" != *@* ]] || fail 'Set KAFKA_EKS_IMAGE to a versioned registry tag (not a digest) for the image build'
docker build --target strimzi --file "$ROOT_DIR/docker/kafka/Dockerfile" --tag "$KAFKA_EKS_IMAGE" "$ROOT_DIR"
echo "Built $KAFKA_EKS_IMAGE; publish with: docker push $KAFKA_EKS_IMAGE"
