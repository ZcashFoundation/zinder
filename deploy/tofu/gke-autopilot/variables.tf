variable "project_id" {
  type        = string
  description = "GCP project ID."

  validation {
    condition     = length(trimspace(var.project_id)) > 0 && !can(regex("[[:space:][:cntrl:]]", var.project_id))
    error_message = "project_id must be non-empty and contain no whitespace or control characters."
  }
}

variable "region" {
  type        = string
  default     = "us-central1"
  description = "GCP region for the GKE Autopilot cluster."
}

variable "cluster_name" {
  type        = string
  default     = "zinder-autopilot"
  description = "GKE Autopilot cluster name."
}

variable "network_name" {
  type        = string
  default     = "default"
  description = "VPC network name for the GKE Autopilot cluster."
}

variable "subnetwork_name" {
  type        = string
  description = "VPC subnetwork name or self-link for the GKE Autopilot cluster."

  validation {
    condition     = length(trimspace(var.subnetwork_name)) > 0
    error_message = "subnetwork_name must not be empty."
  }
}

variable "release_channel" {
  type        = string
  default     = "REGULAR"
  description = "GKE Autopilot release channel: RAPID, REGULAR, or STABLE."

  validation {
    condition     = contains(["RAPID", "REGULAR", "STABLE"], var.release_channel)
    error_message = "release_channel must be RAPID, REGULAR, or STABLE."
  }
}

variable "namespace" {
  type        = string
  default     = "zcash"
  description = "Kubernetes namespace for the zcash-stack release."
}

variable "deployment_mode" {
  type        = string
  default     = "zebra-zinder"
  description = "Services to deploy: zebra, zinder, or zebra-zinder."

  validation {
    condition     = contains(["zebra", "zinder", "zebra-zinder"], var.deployment_mode)
    error_message = "deployment_mode must be one of: zebra, zinder, zebra-zinder."
  }
}

variable "zinder_mode" {
  type        = string
  default     = "singlePodStatefulSet"
  description = "Zinder chart mode: singlePodStatefulSet or readersDeployment."

  validation {
    condition = (
      contains(["singlePodStatefulSet", "readersDeployment"], var.zinder_mode) &&
      (var.deployment_mode != "zebra" || var.zinder_mode == "singlePodStatefulSet")
    )
    error_message = "zinder_mode must be singlePodStatefulSet or readersDeployment (readersDeployment requires Zinder enabled)."
  }
}

variable "network" {
  type        = string
  default     = "mainnet"
  description = "Zcash network: mainnet or testnet."

  validation {
    condition     = contains(["mainnet", "testnet"], var.network)
    error_message = "network must be mainnet or testnet."
  }
}

variable "zinder_preset" {
  type        = string
  default     = "wallet"
  description = "Zinder deployment preset: light-wallet, wallet, or explorer."

  validation {
    condition     = contains(["light-wallet", "wallet", "explorer"], var.zinder_preset)
    error_message = "zinder_preset must be light-wallet, wallet, or explorer."
  }
}

variable "machine_family" {
  type        = string
  default     = "c3"
  description = "GKE Autopilot Performance compute class machine family for Hyperdisk Balanced volumes."
}

variable "hyperdisk_iops" {
  type        = number
  default     = 12000
  description = "Provisioned IOPS on create for the zcash-hyperdisk-sync StorageClass."

  validation {
    condition     = var.hyperdisk_iops >= 3000
    error_message = "hyperdisk_iops must be at least 3000."
  }
}

variable "hyperdisk_throughput_mib" {
  type        = number
  default     = 400
  description = "Provisioned throughput in MiB/s on create for the zcash-hyperdisk-sync StorageClass."

  validation {
    condition     = var.hyperdisk_throughput_mib >= 140
    error_message = "hyperdisk_throughput_mib must be at least 140."
  }
}

variable "chart_repository" {
  type        = string
  default     = ""
  description = "Helm chart repository URL (leave empty when chart_name is a local path to a ZcashFoundation/zcash-stack checkout on the zf branch)."
}

variable "chart_name" {
  type        = string
  default     = "zcash-stack"
  description = "Helm chart name or local path (ZcashFoundation/zcash-stack zf branch with Zinder 1.0 support)."
}

variable "chart_version" {
  type        = string
  default     = null
  description = "Optional Helm chart version when installing from a remote repository."
}

variable "helm_wait" {
  type        = bool
  default     = false
  description = "Whether helm_release waits for all pods to report Ready (defaults to false so initial chain sync does not hit the 300s Helm timeout)."
}

variable "zebra_image_repository" {
  type        = string
  default     = "docker.io/zfnd/zebra"
  description = "Zebra container image repository."
}

variable "zebra_image_tag" {
  type        = string
  default     = "8.0.1"
  description = "Zebra container image tag."
}

variable "zebra_image_hash" {
  type        = string
  default     = "1b8419d93d1457eb21696d58d615ac1113ecab26c10208ce1768530408b609ad"
  description = "64-hex SHA-256 digest (without sha256: prefix) for zebra.image.hash."

  validation {
    condition     = can(regex("^[0-9a-f]{64}$", var.zebra_image_hash))
    error_message = "zebra_image_hash must be a 64-character lowercase hex digest without a sha256: prefix."
  }
}

variable "zinder_image_repository" {
  type        = string
  default     = "ghcr.io/zcashfoundation/zinder"
  description = "Zinder container image repository."
}

variable "zinder_image_tag" {
  type        = string
  default     = "v1.0.0-beta.4"
  description = "Zinder container image tag."
}

variable "zinder_image_hash" {
  type        = string
  default     = "168b4a1f89d1671c8b498969611aca32befb76e25e5ffe47949d3e19200c7b67"
  description = "64-hex SHA-256 digest (without sha256: prefix) for zinder.image.hash."

  validation {
    condition     = can(regex("^[0-9a-f]{64}$", var.zinder_image_hash))
    error_message = "zinder_image_hash must be a 64-character lowercase hex digest without a sha256: prefix."
  }
}

variable "rpc_username" {
  type        = string
  default     = "zinder"
  sensitive   = true
  description = "HTTP Basic auth username stored in zcash-rpc-credentials."

  validation {
    condition     = can(regex("^[A-Za-z0-9._-]{1,64}$", var.rpc_username))
    error_message = "rpc_username must match ^[A-Za-z0-9._-]{1,64}$."
  }
}

variable "rpc_password" {
  type        = string
  sensitive   = true
  description = "HTTP Basic auth password stored in zcash-rpc-credentials (minimum 16 characters, no newlines)."

  validation {
    condition     = length(trimspace(var.rpc_password)) >= 16 && !can(regex("[\r\n]", var.rpc_password))
    error_message = "rpc_password must be at least 16 characters with no newlines."
  }
}

variable "external_node_rpc_url" {
  type        = string
  default     = ""
  description = "Existing validator JSON-RPC URL (required when deployment_mode is zinder for singlePodStatefulSet, and for light-wallet or wallet readersDeployment)."

  validation {
    condition     = var.external_node_rpc_url == "" || can(regex("^https?://[A-Za-z0-9._~:/?#\\[\\]@!&()*+,;=%-]+$", var.external_node_rpc_url))
    error_message = "external_node_rpc_url must be empty or a strict ASCII http:// or https:// URL."
  }

  validation {
    condition = (
      var.deployment_mode != "zinder" ||
      (var.zinder_mode == "readersDeployment" && var.zinder_preset == "explorer") ||
      var.external_node_rpc_url != ""
    )
    error_message = "external_node_rpc_url is required when deployment_mode is zinder (except explorer-only readersDeployment)."
  }
}

variable "external_node_indexer_grpc_url" {
  type        = string
  default     = ""
  description = "Optional existing validator indexer gRPC URL when deployment_mode is zinder."

  validation {
    condition     = var.external_node_indexer_grpc_url == "" || can(regex("^https?://[A-Za-z0-9._~:/?#\\[\\]@!&()*+,;=%-]+$", var.external_node_indexer_grpc_url))
    error_message = "external_node_indexer_grpc_url must be empty or a strict ASCII http:// or https:// URL."
  }
}

variable "zebra_cpu_request" {
  type        = number
  default     = 2
  description = "Zebra vCPU request (GKE Autopilot requires 1:1 to 6.5:1 GiB memory per vCPU)."

  validation {
    condition     = var.zebra_cpu_request >= 0.5
    error_message = "zebra_cpu_request must be at least 0.5."
  }
}

variable "zebra_memory_request_gi" {
  type        = number
  default     = 8
  description = "Zebra memory request in GiB (must stay within 1:1 to 6.5:1 GiB per vCPU for GKE Autopilot)."

  validation {
    condition = (
      var.zebra_memory_request_gi / var.zebra_cpu_request >= 1.0 &&
      var.zebra_memory_request_gi / var.zebra_cpu_request <= 6.5
    )
    error_message = "zebra_memory_request_gi / zebra_cpu_request must be between 1.0 and 6.5 for GKE Autopilot."
  }
}

variable "zinder_cpu_request" {
  type        = number
  default     = 4
  description = "Zinder vCPU request (GKE Autopilot requires 1:1 to 6.5:1 GiB memory per vCPU)."

  validation {
    condition     = var.zinder_cpu_request >= 1
    error_message = "zinder_cpu_request must be at least 1."
  }
}

variable "zinder_memory_request_gi" {
  type        = number
  default     = 16
  description = "Zinder memory request in GiB (must stay within 1:1 to 6.5:1 GiB per vCPU for GKE Autopilot)."

  validation {
    condition = (
      var.zinder_memory_request_gi / var.zinder_cpu_request >= 1.0 &&
      var.zinder_memory_request_gi / var.zinder_cpu_request <= 6.5
    )
    error_message = "zinder_memory_request_gi / zinder_cpu_request must be between 1.0 and 6.5 for GKE Autopilot."
  }
}

variable "readers_replicas" {
  type        = number
  default     = 2
  description = "Replica count when zinder_mode is readersDeployment."

  validation {
    condition     = var.readers_replicas >= 1
    error_message = "readers_replicas must be at least 1."
  }
}

variable "postgres_secret_name" {
  type        = string
  default     = ""
  description = "Kubernetes Secret name containing PostgreSQL reader URL (required for readersDeployment)."

  validation {
    condition     = var.zinder_mode != "readersDeployment" || length(trimspace(var.postgres_secret_name)) > 0
    error_message = "postgres_secret_name is required when zinder_mode is readersDeployment."
  }
}

variable "segment_store_backend" {
  type        = string
  default     = ""
  description = "Settled segment store backend for readersDeployment: s3 or http."

  validation {
    condition = (
      (var.zinder_mode != "readersDeployment" && var.segment_store_backend == "") ||
      (var.zinder_mode == "readersDeployment" && contains(["s3", "http"], var.segment_store_backend))
    )
    error_message = "segment_store_backend must be s3 or http when zinder_mode is readersDeployment, and empty otherwise."
  }
}

variable "segment_store_public_base_url" {
  type        = string
  default     = ""
  description = "HTTPS base URL for segmentStore.publicBaseUrl when segment_store_backend is http."

  validation {
    condition     = var.segment_store_public_base_url == "" || can(regex("^https?://[A-Za-z0-9._~:/?#\\[\\]@!&()*+,;=%-]+$", var.segment_store_public_base_url))
    error_message = "segment_store_public_base_url must be empty or a strict ASCII http(s):// URL."
  }

  validation {
    condition     = var.segment_store_backend != "http" || var.segment_store_public_base_url != ""
    error_message = "segment_store_public_base_url is required when segment_store_backend is http."
  }
}

variable "segment_store_endpoint" {
  type        = string
  default     = ""
  description = "S3-compatible endpoint URL for segmentStore.endpoint when segment_store_backend is s3."

  validation {
    condition     = var.segment_store_endpoint == "" || can(regex("^https?://[A-Za-z0-9._~:/?#\\[\\]@!&()*+,;=%-]+$", var.segment_store_endpoint))
    error_message = "segment_store_endpoint must be empty or a strict ASCII http(s):// URL."
  }

  validation {
    condition     = var.segment_store_backend != "s3" || var.segment_store_endpoint != ""
    error_message = "segment_store_endpoint is required when segment_store_backend is s3."
  }
}

variable "segment_store_bucket" {
  type        = string
  default     = ""
  description = "S3 bucket name for segmentStore.bucket when segment_store_backend is s3."

  validation {
    condition     = var.segment_store_backend != "s3" || length(trimspace(var.segment_store_bucket)) > 0
    error_message = "segment_store_bucket is required when segment_store_backend is s3."
  }
}

variable "segment_store_existing_secret" {
  type        = string
  default     = ""
  description = "Kubernetes Secret name for S3 credentials when segment_store_backend is s3."

  validation {
    condition     = var.segment_store_backend != "s3" || length(trimspace(var.segment_store_existing_secret)) > 0
    error_message = "segment_store_existing_secret is required when segment_store_backend is s3."
  }
}

variable "segment_store_region" {
  type        = string
  default     = "auto"
  description = "Optional S3 region for segmentStore.region."
}

variable "segment_store_access_key_id_key" {
  type        = string
  default     = "access-key-id"
  description = "Secret key name for S3 access key ID."
}

variable "segment_store_secret_access_key_key" {
  type        = string
  default     = "secret-access-key"
  description = "Secret key name for S3 secret access key."
}

variable "enable_gateway_grpc_route" {
  type        = bool
  default     = false
  description = "Expose Zinder lightwalletd gRPC through gatewayApi.grpc.zinder. For multi-replica readersDeployment, configure source-address hashing (for example Envoy ring_hash) or L4 connection affinity on the Gateway."

  validation {
    condition = !(
      var.enable_gateway_grpc_route &&
      var.zinder_mode == "readersDeployment" &&
      var.zinder_preset == "explorer"
    )
    error_message = "enable_gateway_grpc_route cannot be true when zinder_mode is readersDeployment and zinder_preset is explorer."
  }
}

variable "gateway_hostname" {
  type        = string
  default     = ""
  description = "Public DNS hostname for gatewayApi.grpc.zinder.hostnames (required when enable_gateway_grpc_route is true)."

  validation {
    condition     = !var.enable_gateway_grpc_route || can(regex("^[A-Za-z0-9][A-Za-z0-9.-]{0,252}[A-Za-z0-9]$", var.gateway_hostname))
    error_message = "gateway_hostname must be a valid DNS hostname when enable_gateway_grpc_route is true."
  }
}

variable "gateway_parent_name" {
  type        = string
  default     = "zcash-gateway"
  description = "Parent Gateway name referenced by gatewayApi.parentRefs."
}

variable "gateway_parent_namespace" {
  type        = string
  default     = ""
  description = "Optional namespace of the parent Gateway (defaults to var.namespace)."
}
