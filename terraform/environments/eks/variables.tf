variable "cluster_name" {
  description = "Name of the existing EKS cluster."
  type        = string
}

variable "aws_region" {
  description = "Region of the existing EKS cluster and tiered-storage bucket."
  type        = string
}

variable "namespace" {
  description = "Kafka namespace."
  type        = string
  default     = "kafka"
}

variable "service_account_name" {
  description = "Kafka broker pod service account created by Strimzi."
  type        = string
  default     = "kafka-kafka"
}

variable "bucket_name" {
  description = "Globally unique name for the new tiered-storage S3 bucket."
  type        = string
}

variable "s3_prefix" {
  description = "Object key prefix without a leading or trailing slash. Must match S3_PREFIX."
  type        = string
  default     = "kafka"
}

variable "enable_versioning" {
  description = "Optional S3 versioning, with no automatic deletion of noncurrent versions."
  type        = bool
  default     = false
}

variable "tags" {
  description = "Additional AWS resource tags."
  type        = map(string)
  default     = {}
}
