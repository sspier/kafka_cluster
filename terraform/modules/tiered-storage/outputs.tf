output "bucket_name" {
  description = "Set S3_BUCKET to this value in the EKS Kafka environment."
  value       = aws_s3_bucket.tiered.bucket
}

output "aws_region" {
  description = "Set S3_REGION to this value."
  value       = var.aws_region
}

output "s3_prefix" {
  description = "Set S3_PREFIX to this exact value; the application adds the path separator."
  value       = var.s3_prefix
}

output "bucket_owner_account_id" {
  description = "Bucket owner account for deployment diagnostics and S3 request validation."
  value       = data.aws_caller_identity.current.account_id
}

output "role_arn" {
  description = "Kafka EKS Pod Identity role ARN; no IRSA service-account annotation is required."
  value       = aws_iam_role.kafka.arn
}

output "pod_identity_association_id" {
  description = "Association ID for troubleshooting workload credentials."
  value       = aws_eks_pod_identity_association.kafka.association_id
}
