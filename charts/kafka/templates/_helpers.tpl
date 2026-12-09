{{/* Strimzi names and workload identity deliberately follow kafka.name,
     independently of the Helm release name. */}}
{{- define "kafka.labels" -}}
{{- dict "app.kubernetes.io/name" "kafka" "app.kubernetes.io/instance" .Release.Name "app.kubernetes.io/managed-by" .Release.Service "app.kubernetes.io/part-of" "kafka-cluster" "helm.sh/chart" (printf "%s-%s" .Chart.Name .Chart.Version) | toJson -}}
{{- end -}}

{{- define "kafka.metadata" -}}
{{- $root := .root -}}
{{- $labels := include "kafka.labels" $root | fromJson -}}
{{- range $key, $value := default dict .labels -}}{{- $_ := set $labels $key $value -}}{{- end -}}
{{- $meta := dict "name" .name "namespace" $root.Release.Namespace "labels" $labels -}}
{{- if .keep -}}{{- $_ := set $meta "annotations" (dict "helm.sh/resource-policy" "keep") -}}{{- end -}}
{{- $meta | toJson -}}
{{- end -}}

{{- define "kafka.localMinio" -}}
{{- and (eq .Values.deploymentMode "local") .Values.tieredStorage.enabled .Values.minio.enabled -}}
{{- end -}}

{{- define "kafka.awsEnv" -}}
{{- $items := list (dict "name" "AWS_EC2_METADATA_DISABLED" "value" "true") -}}
{{- if eq (include "kafka.localMinio" .) "true" -}}
{{- $items = append $items (dict "name" "AWS_ACCESS_KEY_ID" "valueFrom" (dict "secretKeyRef" (dict "name" .Values.minio.existingSecret "key" "root-user"))) -}}
{{- $items = append $items (dict "name" "AWS_SECRET_ACCESS_KEY" "valueFrom" (dict "secretKeyRef" (dict "name" .Values.minio.existingSecret "key" "root-password"))) -}}
{{- $items = append $items (dict "name" "AWS_REGION" "value" .Values.tieredStorage.region) -}}
{{- end -}}
{{- dict "items" $items | toJson -}}
{{- end -}}

{{- define "kafka.validate" -}}
{{- if not (regexMatch "^[a-z0-9]([a-z0-9-]{0,38}[a-z0-9])?$" .Release.Namespace) -}}
{{- fail "The release namespace must be a lowercase DNS label with at most 40 characters" -}}
{{- end -}}
{{- if or (ne .Values.kafka.version "4.3.1") (ne .Values.strimziVersion "1.2.0") (ne .Values.aivenRsmVersion "1.1.1") (ne .Values.kafka.metadataVersion "4.3-IV0") -}}
{{- fail "This chart pins Kafka 4.3.1 / metadata 4.3-IV0, Strimzi 1.2.0, and Aiven RSM 1.1.1" -}}
{{- end -}}
{{- $image := required "kafka.image must reference the custom Strimzi image target with an immutable tag or sha256 digest" .Values.kafka.image -}}
{{- if or (hasSuffix ":latest" $image) (not (regexMatch "(@sha256:[a-f0-9]{64}|:[A-Za-z0-9_][A-Za-z0-9_.-]*)$" $image)) -}}
{{- fail "kafka.image must use a versioned immutable tag or sha256 digest; latest and untagged images are forbidden" -}}
{{- end -}}
{{- if eq .Values.deploymentMode "eks" -}}
{{- if .Values.kafka.combinedRoles -}}{{- fail "EKS requires separate pools with three brokers and three dedicated controllers" -}}{{- end -}}
{{- if .Values.minio.enabled -}}{{- fail "EKS uses S3 and Pod Identity; minio.enabled must be false" -}}{{- end -}}
{{- if or (ne .Values.scheduling.hostnameAntiAffinity "required") (not .Values.scheduling.zoneSpread) -}}{{- fail "EKS requires hostnameAntiAffinity=required and zoneSpread=true" -}}{{- end -}}
{{- else -}}
{{- if .Values.storageClass.create -}}{{- fail "Local Kubernetes must use its existing StorageClass; storageClass.create must be false" -}}{{- end -}}
{{- if .Values.external.enabled -}}{{- fail "The optional private AWS NLB listener is supported only in EKS mode" -}}{{- end -}}
{{- if and .Values.tieredStorage.enabled (not .Values.minio.enabled) -}}{{- fail "Local tiered storage requires minio.enabled=true" -}}{{- end -}}
{{- end -}}
{{- if and .Values.storageClass.create (empty .Values.kafka.storageClass) -}}{{- fail "kafka.storageClass is required when storageClass.create=true" -}}{{- end -}}
{{- if .Values.tieredStorage.enabled -}}
{{- $prefix := .Values.tieredStorage.prefix -}}
{{- if or (not (regexMatch "^[A-Za-z0-9][A-Za-z0-9._/-]*$" $prefix)) (hasSuffix "/" $prefix) (contains "//" $prefix) (contains ".." $prefix) -}}
{{- fail "tieredStorage.prefix must be literal without wildcard, doubled slash, .., or trailing slash" -}}
{{- end -}}
{{- $path := .Values.tieredStorage.cachePath -}}
{{- if or (not (hasPrefix "/" $path)) (eq $path "/tmp") (hasPrefix "/tmp/" $path) -}}
{{- fail "tieredStorage.cachePath must be absolute and outside Strimzi's small memory-backed /tmp volume" -}}
{{- end -}}
{{- if eq (include "kafka.localMinio" .) "true" -}}
{{- $_ := required "minio.existingSecret is required in local tiered mode (keys: root-user and root-password)" .Values.minio.existingSecret -}}
{{- if or (hasSuffix ":latest" .Values.minio.image) (not (regexMatch "(@sha256:[a-f0-9]{64}|:[A-Za-z0-9_][A-Za-z0-9_.-]*)$" .Values.minio.image)) -}}{{- fail "minio.image requires a versioned immutable tag or sha256 digest" -}}{{- end -}}
{{- end -}}
{{- end -}}
{{- range $pair := list (list .Values.kafka.retention.localBytes .Values.kafka.retention.totalBytes) (list .Values.kafka.retention.localMs .Values.kafka.retention.totalMs) -}}
{{- $local := int64 (index $pair 0) -}}{{- $total := int64 (index $pair 1) -}}
{{- if and (ne $total (int64 -1)) (or (eq $local (int64 -1)) (gt $local $total)) -}}{{- fail "Local retention must not exceed total retention" -}}{{- end -}}
{{- end -}}
{{- if and .Values.external.enabled (empty .Values.external.allowedCidrs) -}}{{- fail "external.allowedCidrs is required for the optional private NLB listener" -}}{{- end -}}
{{- if and .Values.metrics.serviceMonitor.enabled (not .Values.metrics.enabled) -}}{{- fail "metrics.serviceMonitor.enabled requires metrics.enabled=true" -}}{{- end -}}
{{- end -}}
