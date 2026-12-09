module "tiered_storage" {
  source = "../../modules/tiered-storage"

  cluster_name         = var.cluster_name
  aws_region           = var.aws_region
  namespace            = var.namespace
  service_account_name = var.service_account_name
  bucket_name          = var.bucket_name
  s3_prefix            = var.s3_prefix
  enable_versioning    = var.enable_versioning
  tags                 = var.tags
}
