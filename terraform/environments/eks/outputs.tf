output "bucket_name" {
  value = module.tiered_storage.bucket_name
}

output "aws_region" {
  value = module.tiered_storage.aws_region
}

output "s3_prefix" {
  value = module.tiered_storage.s3_prefix
}

output "bucket_owner_account_id" {
  value = module.tiered_storage.bucket_owner_account_id
}

output "role_arn" {
  value = module.tiered_storage.role_arn
}

output "pod_identity_association_id" {
  value = module.tiered_storage.pod_identity_association_id
}
