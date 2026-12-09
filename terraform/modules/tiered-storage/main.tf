data "aws_eks_cluster" "existing" {
  name = var.cluster_name
}

data "aws_caller_identity" "current" {}
data "aws_partition" "current" {}

locals {
  bucket_arn  = "arn:${data.aws_partition.current.partition}:s3:::${var.bucket_name}"
  object_arn  = "${local.bucket_arn}/${var.s3_prefix}/*"
  role_prefix = "${substr(var.cluster_name, 0, 30)}-kafka-tiered-"
  tags = merge(var.tags, {
    Application = "kafka-tiered-storage"
    EKSCluster  = var.cluster_name
    ManagedBy   = "Terraform"
  })
}

resource "aws_s3_bucket" "tiered" {
  bucket        = var.bucket_name
  force_destroy = false
  tags          = local.tags

  # Kafka owns remote retention. An infrastructure operation must not remove
  # its remote segments or make a topic unreadable.
  lifecycle {
    prevent_destroy = true
  }
}

resource "aws_s3_bucket_public_access_block" "tiered" {
  bucket = aws_s3_bucket.tiered.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "tiered" {
  bucket = aws_s3_bucket.tiered.id

  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "tiered" {
  bucket = aws_s3_bucket.tiered.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_versioning" "tiered" {
  bucket = aws_s3_bucket.tiered.id

  versioning_configuration {
    status = var.enable_versioning ? "Enabled" : "Suspended"
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "tiered" {
  bucket = aws_s3_bucket.tiered.id

  # Only unfinished multipart requests are removed. No expiration,
  # noncurrent-version expiration or storage-class transition is configured.
  rule {
    id     = "abort-incomplete-multipart-uploads"
    status = "Enabled"

    filter {
      prefix = "${var.s3_prefix}/"
    }

    abort_incomplete_multipart_upload {
      days_after_initiation = 7
    }
  }

  depends_on = [aws_s3_bucket_versioning.tiered]
}

resource "aws_s3_bucket_policy" "transport_security" {
  bucket = aws_s3_bucket.tiered.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid       = "DenyInsecureTransport"
      Effect    = "Deny"
      Principal = "*"
      Action    = "s3:*"
      Resource  = [local.bucket_arn, "${local.bucket_arn}/*"]
      Condition = {
        Bool = { "aws:SecureTransport" = "false" }
      }
    }]
  })

  depends_on = [aws_s3_bucket_public_access_block.tiered]
}

resource "aws_iam_policy" "tiered" {
  name_prefix = local.role_prefix
  description = "Kafka RemoteStorageManager access to ${var.bucket_name}/${var.s3_prefix}/ only"
  tags        = local.tags
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        # The pinned plugin addresses known keys directly. Prefix listing is
        # used by operational checks running with the broker's workload role.
        Sid      = "ListKafkaPrefix"
        Effect   = "Allow"
        Action   = ["s3:ListBucket"]
        Resource = local.bucket_arn
        Condition = {
          StringLike = {
            "s3:prefix" = [var.s3_prefix, "${var.s3_prefix}/", "${var.s3_prefix}/*"]
          }
        }
      },
      {
        Sid    = "KafkaRemoteSegments"
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:PutObject",
          "s3:DeleteObject",
          # PutObject authorizes create/upload/complete multipart calls.
          # The plugin aborts failed multipart uploads; it does not enumerate
          # multipart uploads or their parts.
          "s3:AbortMultipartUpload",
        ]
        Resource = local.object_arn
      }
    ]
  })
}

resource "aws_iam_role" "kafka" {
  name_prefix = local.role_prefix
  description = "EKS Pod Identity for Kafka remote log storage"
  tags        = local.tags
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid       = "KafkaPodIdentity"
      Effect    = "Allow"
      Principal = { Service = "pods.eks.amazonaws.com" }
      Action    = ["sts:AssumeRole", "sts:TagSession"]
      Condition = {
        StringEquals = {
          "aws:RequestTag/eks-cluster-arn"            = data.aws_eks_cluster.existing.arn
          "aws:RequestTag/kubernetes-namespace"       = var.namespace
          "aws:RequestTag/kubernetes-service-account" = var.service_account_name
        }
      }
    }]
  })
}

resource "aws_iam_role_policy_attachment" "tiered" {
  role       = aws_iam_role.kafka.name
  policy_arn = aws_iam_policy.tiered.arn
}

resource "aws_eks_pod_identity_association" "kafka" {
  cluster_name         = data.aws_eks_cluster.existing.name
  namespace            = var.namespace
  service_account      = var.service_account_name
  role_arn             = aws_iam_role.kafka.arn
  disable_session_tags = false
  tags                 = local.tags

  depends_on = [aws_iam_role_policy_attachment.tiered]
}
