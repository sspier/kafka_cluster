mock_provider "aws" {
  mock_data "aws_partition" {
    defaults = {
      partition = "aws"
    }
  }

  mock_data "aws_caller_identity" {
    defaults = {
      account_id = "123456789012"
    }
  }

  mock_data "aws_eks_cluster" {
    defaults = {
      arn  = "arn:aws:eks:us-east-1:123456789012:cluster/test-eks"
      name = "test-eks"
    }
  }
}

variables {
  cluster_name = "test-eks"
  aws_region   = "us-east-1"
  bucket_name  = "kafka-test-123456789012"
  s3_prefix    = "kafka"
}

run "security_and_retention" {
  command = plan

  assert {
    condition = (
      aws_s3_bucket_public_access_block.tiered.block_public_acls &&
      aws_s3_bucket_public_access_block.tiered.block_public_policy &&
      aws_s3_bucket_public_access_block.tiered.ignore_public_acls &&
      aws_s3_bucket_public_access_block.tiered.restrict_public_buckets &&
      !aws_s3_bucket.tiered.force_destroy
    )
    error_message = "The bucket must be private and never force-delete Kafka data."
  }

  assert {
    condition = (
      one(aws_s3_bucket_ownership_controls.tiered.rule).object_ownership == "BucketOwnerEnforced" &&
      one(one(aws_s3_bucket_server_side_encryption_configuration.tiered.rule).apply_server_side_encryption_by_default).sse_algorithm == "AES256"
    )
    error_message = "The bucket must disable ACLs and encrypt objects."
  }

  assert {
    condition = (
      length(aws_s3_bucket_lifecycle_configuration.tiered.rule) == 1 &&
      length(one(aws_s3_bucket_lifecycle_configuration.tiered.rule).expiration) == 0 &&
      length(one(aws_s3_bucket_lifecycle_configuration.tiered.rule).noncurrent_version_expiration) == 0 &&
      length(one(aws_s3_bucket_lifecycle_configuration.tiered.rule).transition) == 0 &&
      one(one(aws_s3_bucket_lifecycle_configuration.tiered.rule).abort_incomplete_multipart_upload).days_after_initiation == 7
    )
    error_message = "Lifecycle rules may only clean unfinished multipart uploads; Kafka controls remote retention."
  }

  assert {
    condition = (
      jsondecode(aws_s3_bucket_policy.transport_security.policy).Statement[0].Effect == "Deny" &&
      jsondecode(aws_s3_bucket_policy.transport_security.policy).Statement[0].Condition.Bool["aws:SecureTransport"] == "false"
    )
    error_message = "S3 access must require HTTPS."
  }

  assert {
    condition = (
      toset(jsondecode(aws_iam_policy.tiered.policy).Statement[1].Action) == toset(["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"]) &&
      jsondecode(aws_iam_policy.tiered.policy).Statement[1].Resource == "arn:aws:s3:::kafka-test-123456789012/kafka/*" &&
      jsondecode(aws_iam_policy.tiered.policy).Statement[0].Resource == "arn:aws:s3:::kafka-test-123456789012" &&
      toset(jsondecode(aws_iam_policy.tiered.policy).Statement[0].Condition.StringLike["s3:prefix"]) == toset(["kafka", "kafka/", "kafka/*"])
    )
    error_message = "Workload permissions must remain confined to the bucket's Kafka prefix and actual S3 operations."
  }

  assert {
    condition = (
      jsondecode(aws_iam_role.kafka.assume_role_policy).Statement[0].Principal.Service == "pods.eks.amazonaws.com" &&
      jsondecode(aws_iam_role.kafka.assume_role_policy).Statement[0].Condition.StringEquals["aws:RequestTag/eks-cluster-arn"] == "arn:aws:eks:us-east-1:123456789012:cluster/test-eks" &&
      jsondecode(aws_iam_role.kafka.assume_role_policy).Statement[0].Condition.StringEquals["aws:RequestTag/kubernetes-namespace"] == "kafka" &&
      jsondecode(aws_iam_role.kafka.assume_role_policy).Statement[0].Condition.StringEquals["aws:RequestTag/kubernetes-service-account"] == "kafka-kafka" &&
      !aws_eks_pod_identity_association.kafka.disable_session_tags
    )
    error_message = "Only the intended Kafka service account in the specified EKS cluster may assume the role."
  }

  assert {
    condition     = one(aws_s3_bucket_versioning.tiered.versioning_configuration).status == "Suspended"
    error_message = "Versioning should be explicitly optional."
  }
}

run "optional_versioning" {
  command = plan

  variables {
    enable_versioning = true
  }

  assert {
    condition     = one(aws_s3_bucket_versioning.tiered.versioning_configuration).status == "Enabled"
    error_message = "enable_versioning=true must enable versioning."
  }
}

run "reject_wildcard_prefix" {
  command = plan

  variables {
    s3_prefix = "*"
  }

  expect_failures = [var.s3_prefix]
}

run "reject_empty_prefix" {
  command = plan

  variables {
    s3_prefix = ""
  }

  expect_failures = [var.s3_prefix]
}

run "reject_prefix_with_trailing_slash" {
  command = plan

  variables {
    s3_prefix = "kafka/"
  }

  expect_failures = [var.s3_prefix]
}
