#!/usr/bin/env bash
set -euo pipefail
umask 077
: "${KAFKA_NODE_ID:?KAFKA_NODE_ID is required}"
: "${KAFKA_HOST_PORT:?KAFKA_HOST_PORT is required}"
[[ ${KAFKA_BROKER_COUNT:-3} == 3 ]] || { echo 'Exactly three Kafka brokers are required' >&2; exit 1; }
[[ ${TIERED_STORAGE_ENABLED:-true} =~ ^(true|false)$ ]] || { echo 'TIERED_STORAGE_ENABLED must be true or false' >&2; exit 1; }
config=/tmp/server.properties
cp /opt/kafka/shared/broker.properties "$config"
cat >> "$config" <<EOF
node.id=${KAFKA_NODE_ID}
process.roles=broker,controller
controller.quorum.voters=1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093
controller.listener.names=CONTROLLER
listeners=INTERNAL://0.0.0.0:9092,CLIENT://0.0.0.0:9094,CONTROLLER://0.0.0.0:9093
advertised.listeners=INTERNAL://kafka-${KAFKA_NODE_ID}:9092,CLIENT://${KAFKA_HOST_ADDRESS:-localhost}:${KAFKA_HOST_PORT}
listener.security.protocol.map=INTERNAL:PLAINTEXT,CLIENT:PLAINTEXT,CONTROLLER:PLAINTEXT
inter.broker.listener.name=INTERNAL
log.dirs=/var/lib/kafka/data
log.local.retention.bytes=${KAFKA_LOCAL_RETENTION_BYTES:-10737418240}
log.local.retention.ms=${KAFKA_LOCAL_RETENTION_MS:-86400000}
log.retention.bytes=${KAFKA_RETENTION_BYTES:-107374182400}
log.retention.ms=${KAFKA_RETENTION_MS:-604800000}
log.retention.check.interval.ms=${KAFKA_LOG_RETENTION_CHECK_INTERVAL_MS:-30000}
log.segment.delete.delay.ms=${KAFKA_LOG_DELETE_DELAY_MS:-60000}
remote.log.storage.system.enable=${TIERED_STORAGE_ENABLED:-true}
EOF
if [[ ${TIERED_STORAGE_ENABLED:-true} == true ]]; then
  : "${S3_BUCKET:?S3_BUCKET is required}" "${MINIO_ROOT_USER:?MINIO_ROOT_USER is required}" "${MINIO_ROOT_PASSWORD:?MINIO_ROOT_PASSWORD is required}"
  mkdir -p "${RSM_CACHE_DIR:-/tmp/tiered-cache}"
  java -cp '/opt/kafka/libs/*:/opt/kafka/verification' PluginCheck /opt/kafka/plugins/tiered-storage
  cat >> "$config" <<EOF
remote.log.storage.manager.class.name=io.aiven.kafka.tieredstorage.RemoteStorageManager
remote.log.storage.manager.class.path=/opt/kafka/plugins/tiered-storage/*
remote.log.storage.manager.impl.prefix=rsm.config.
remote.log.metadata.manager.class.name=org.apache.kafka.server.log.remote.metadata.storage.TopicBasedRemoteLogMetadataManager
remote.log.metadata.manager.listener.name=INTERNAL
remote.log.metadata.manager.impl.prefix=rlmm.config.
remote.log.manager.task.interval.ms=${REMOTE_LOG_TASK_INTERVAL_MS:-30000}
remote.fetch.max.wait.ms=5000
rsm.config.storage.backend.class=io.aiven.kafka.tieredstorage.storage.s3.S3Storage
rsm.config.storage.s3.bucket.name=${S3_BUCKET}
rsm.config.storage.s3.region=${S3_REGION:-us-east-1}
rsm.config.storage.s3.endpoint.url=${LOCAL_S3_ENDPOINT:-http://minio:9000}
rsm.config.storage.s3.path.style.access.enabled=true
rsm.config.key.prefix=${S3_PREFIX:-kafka}/
rsm.config.chunk.size=${RSM_CHUNK_SIZE:-4194304}
rsm.config.fetch.chunk.cache.class=io.aiven.kafka.tieredstorage.fetch.cache.DiskChunkCache
rsm.config.fetch.chunk.cache.path=${RSM_CACHE_DIR:-/tmp/tiered-cache}
rsm.config.fetch.chunk.cache.size=${RSM_CACHE_BYTES:-1073741824}
rsm.config.upload.rate.limit.bytes.per.second=${RSM_UPLOAD_BYTES_PER_SECOND:-104857600}
EOF
  # AWS SDK's default chain consumes these; no credentials enter properties/logs.
  export AWS_ACCESS_KEY_ID="$MINIO_ROOT_USER" AWS_SECRET_ACCESS_KEY="$MINIO_ROOT_PASSWORD"
  export AWS_REGION="${S3_REGION:-us-east-1}"
fi
export KAFKA_HEAP_OPTS="${KAFKA_HEAP_OPTS:--Xms1g -Xmx1g}"
export KAFKA_OPTS="${KAFKA_OPTS:-} -javaagent:/opt/kafka/metrics/jmx-exporter.jar=9404:/opt/kafka/metrics/config.yaml"
# Static three-voter KRaft quorum; --ignore-formatted preserves durable metadata.
/opt/kafka/bin/kafka-storage.sh format --ignore-formatted --cluster-id "${KAFKA_CLUSTER_ID:?KAFKA_CLUSTER_ID required}" --config "$config"
exec /opt/kafka/bin/kafka-server-start.sh "$config"
