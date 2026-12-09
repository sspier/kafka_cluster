variable "cluster_name" {
  description = "Existing EKS cluster in the provider's account and region. This module never manages the cluster."
  type        = string

  validation {
    condition     = can(regex("^[0-9A-Za-z][0-9A-Za-z_-]{0,99}$", var.cluster_name))
    error_message = "cluster_name must be a valid EKS cluster name (1-100 characters)."
  }
}

variable "aws_region" {
  description = "AWS region containing the existing EKS cluster and the new S3 bucket."
  type        = string

  validation {
    condition     = can(regex("^[a-z]{2}(-[a-z]+)+-[0-9]+$", var.aws_region))
    error_message = "aws_region must be an AWS region such as us-east-1."
  }
}

variable "namespace" {
  description = "Namespace of the Kafka broker service account."
  type        = string
  default     = "kafka"

  validation {
    condition     = can(regex("^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$", var.namespace))
    error_message = "namespace must be a Kubernetes DNS label (1-63 characters)."
  }
}

variable "service_account_name" {
  description = "Strimzi Kafka pod service account; the Kafka resource named kafka uses kafka-kafka."
  type        = string
  default     = "kafka-kafka"

  validation {
    condition     = length(var.service_account_name) <= 253 && can(regex("^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$", var.service_account_name))
    error_message = "service_account_name must be a Kubernetes DNS subdomain (1-253 characters)."
  }
}

variable "bucket_name" {
  description = "Globally unique name of a dedicated S3 tiered-storage bucket."
  type        = string

  validation {
    condition = (
      length(var.bucket_name) >= 3 && length(var.bucket_name) <= 63 &&
      can(regex("^[a-z0-9][a-z0-9-]*[a-z0-9]$", var.bucket_name)) &&
      !startswith(var.bucket_name, "xn--") && !startswith(var.bucket_name, "sthree-") &&
      !startswith(var.bucket_name, "amzn-s3-demo-") &&
      !endswith(var.bucket_name, "-s3alias") && !endswith(var.bucket_name, "--ol-s3") &&
      !endswith(var.bucket_name, ".mrap") && !endswith(var.bucket_name, "--x-s3") &&
      !endswith(var.bucket_name, "--table-s3")
    )
    error_message = "bucket_name must contain 3-63 lowercase letters, digits or hyphens and must not use an S3 reserved name."
  }
}

variable "s3_prefix" {
  description = "Nonempty object key prefix WITHOUT a leading/trailing slash. Match S3_PREFIX in the Kafka configuration."
  type        = string
  default     = "kafka"

  validation {
    condition = (
      length(var.s3_prefix) <= 512 &&
      can(regex("^[A-Za-z0-9][A-Za-z0-9._/-]*$", var.s3_prefix)) &&
      var.s3_prefix == trim(var.s3_prefix, "/") &&
      !contains(split("/", var.s3_prefix), "") &&
      !contains(split("/", var.s3_prefix), ".") &&
      !contains(split("/", var.s3_prefix), "..")
    )
    error_message = "s3_prefix must be a nonempty literal prefix without wildcards, empty/dot path components or leading/trailing slashes."
  }
}

variable "enable_versioning" {
  description = "Enable S3 versioning. Noncurrent versions are retained indefinitely: Kafka does not remove them."
  type        = bool
  default     = false
}

variable "tags" {
  description = "Additional resource tags."
  type        = map(string)
  default     = {}
}
