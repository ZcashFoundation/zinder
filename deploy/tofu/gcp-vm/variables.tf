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
  description = "GCP region for the VM and static external IP."
}

variable "zone" {
  type        = string
  default     = "us-central1-a"
  description = "GCP zone for the VM and persistent data disk."
}

variable "instance_name" {
  type        = string
  default     = "zinder-node"
  description = "Compute Engine instance name and resource prefix (3-24 lowercase alphanumeric/hyphen chars)."

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{1,22}[a-z0-9]$", var.instance_name))
    error_message = "instance_name must be 3-24 lowercase alphanumeric characters or hyphens, starting with a letter and ending with a letter or digit."
  }
}

variable "machine_type" {
  type        = string
  default     = "n2-standard-8"
  description = "GCE machine type (8 vCPUs and 32 GiB RAM recommended for Mainnet)."
}

variable "network_name" {
  type        = string
  default     = "default"
  description = "VPC network name."
}

variable "subnetwork" {
  type        = string
  default     = null
  description = "Optional subnetwork self-link or name."
}

variable "deployment_mode" {
  type        = string
  default     = "zebra-zinder"
  description = "Services to run on the VM: zebra, zinder, or zebra-zinder."

  validation {
    condition     = contains(["zebra", "zinder", "zebra-zinder"], var.deployment_mode)
    error_message = "deployment_mode must be one of: zebra, zinder, zebra-zinder."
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
    error_message = "zinder_preset must be one of: light-wallet, wallet, explorer."
  }
}

variable "zebra_image" {
  type        = string
  default     = "docker.io/zfnd/zebra:8.0.1@sha256:1b8419d93d1457eb21696d58d615ac1113ecab26c10208ce1768530408b609ad"
  description = "Digest-pinned Zebra container image."

  validation {
    condition     = can(regex("@sha256:[0-9a-f]{64}$", var.zebra_image)) && !can(regex("[[:space:][:cntrl:]]", var.zebra_image))
    error_message = "zebra_image must be pinned with an @sha256:<64-hex> digest and contain no whitespace."
  }
}

variable "zinder_image" {
  type        = string
  default     = "ghcr.io/zcashfoundation/zinder:v1.0.0-beta.4@sha256:168b4a1f89d1671c8b498969611aca32befb76e25e5ffe47949d3e19200c7b67"
  description = "Digest-pinned Zinder container image."

  validation {
    condition     = can(regex("@sha256:[0-9a-f]{64}$", var.zinder_image)) && !can(regex("[[:space:][:cntrl:]]", var.zinder_image))
    error_message = "zinder_image must be pinned with an @sha256:<64-hex> digest and contain no whitespace."
  }
}

variable "nginx_image" {
  type        = string
  default     = "docker.io/library/nginx:stable-alpine@sha256:caf4e1e032a20f9c3c5e28fc7f25ffd768ad8677b4975c54193075997b3a97e3"
  description = "Digest-pinned NGINX container image used when tls_mode is nginx."

  validation {
    condition     = can(regex("@sha256:[0-9a-f]{64}$", var.nginx_image)) && !can(regex("[[:space:][:cntrl:]]", var.nginx_image))
    error_message = "nginx_image must be pinned with an @sha256:<64-hex> digest and contain no whitespace."
  }
}

variable "boot_disk_size_gb" {
  type        = number
  default     = 50
  description = "OS boot disk size in GiB."

  validation {
    condition     = var.boot_disk_size_gb >= 30
    error_message = "boot_disk_size_gb must be at least 30."
  }
}

variable "data_disk_size_gb" {
  type        = number
  default     = 600
  description = "Persistent SSD data disk size in GiB for node and indexer state."

  validation {
    condition     = var.data_disk_size_gb >= 100
    error_message = "data_disk_size_gb must be at least 100."
  }
}

variable "data_disk_type" {
  type        = string
  default     = "pd-ssd"
  description = "Persistent data disk type."

  validation {
    condition     = contains(["pd-ssd", "pd-balanced", "hyperdisk-balanced"], var.data_disk_type)
    error_message = "data_disk_type must be pd-ssd, pd-balanced, or hyperdisk-balanced."
  }
}

variable "rpc_username" {
  type        = string
  default     = "zinder"
  sensitive   = true
  description = "HTTP Basic auth username stored in GCP Secret Manager and shared by Zebra and Zinder."

  validation {
    condition     = can(regex("^[A-Za-z0-9._-]{1,64}$", var.rpc_username))
    error_message = "rpc_username must match ^[A-Za-z0-9._-]{1,64}$."
  }
}

variable "rpc_password" {
  type        = string
  sensitive   = true
  description = "HTTP Basic auth password stored in GCP Secret Manager (minimum 16 characters, no newlines)."

  validation {
    condition     = length(trimspace(var.rpc_password)) >= 16 && !can(regex("[\r\n]", var.rpc_password))
    error_message = "rpc_password must be at least 16 characters with no newlines."
  }
}

variable "external_node_rpc_url" {
  type        = string
  default     = ""
  description = "Existing validator JSON-RPC URL (required when deployment_mode is zinder)."

  validation {
    condition     = var.external_node_rpc_url == "" || can(regex("^https?://[A-Za-z0-9._~:/?#\\[\\]@!&()*+,;=%-]+$", var.external_node_rpc_url))
    error_message = "external_node_rpc_url must be empty or a strict ASCII http:// or https:// URL."
  }

  validation {
    condition     = var.deployment_mode != "zinder" || var.external_node_rpc_url != ""
    error_message = "external_node_rpc_url is required when deployment_mode is zinder."
  }
}

variable "external_node_indexer_grpc_url" {
  type        = string
  default     = ""
  description = "Optional existing validator indexer gRPC URL for mempool streaming when deployment_mode is zinder."

  validation {
    condition     = var.external_node_indexer_grpc_url == "" || can(regex("^https?://[A-Za-z0-9._~:/?#\\[\\]@!&()*+,;=%-]+$", var.external_node_indexer_grpc_url))
    error_message = "external_node_indexer_grpc_url must be empty or a strict ASCII http:// or https:// URL."
  }
}

variable "zebra_indexer_allowlist_cidrs" {
  type        = list(string)
  default     = []
  description = "Optional RFC1918 or RFC6598 IPv4 CIDRs allowed to reach Zebra indexer gRPC (8155) when deployment_mode is zebra."

  validation {
    condition = alltrue([
      for c in var.zebra_indexer_allowlist_cidrs : (
        can(cidrnetmask(c)) &&
        (
          (can(regex("^10\\.", c)) && tonumber(split("/", c)[1]) >= 8) ||
          (can(regex("^172\\.(1[6-9]|2[0-9]|3[0-1])\\.", c)) && tonumber(split("/", c)[1]) >= 12) ||
          (can(regex("^192\\.168\\.", c)) && tonumber(split("/", c)[1]) >= 16) ||
          (can(regex("^100\\.(6[4-9]|[7-9][0-9]|1[0-1][0-9]|12[0-7])\\.", c)) && tonumber(split("/", c)[1]) >= 10)
        )
      )
    ])
    error_message = "zebra_indexer_allowlist_cidrs must contain only RFC1918 (10.0.0.0/8, 172.16.0.0/12, 192.168.0.0/16) or RFC6598 (100.64.0.0/10) IPv4 CIDRs."
  }
}

variable "tls_mode" {
  type        = string
  default     = "direct"
  description = "Wallet TLS termination mode when Zinder runs: direct (default), nginx, or none."

  validation {
    condition     = contains(["direct", "nginx", "none"], var.tls_mode)
    error_message = "tls_mode must be direct, nginx, or none."
  }
}

variable "tls_server_name" {
  type        = string
  default     = ""
  description = "Public DNS hostname for the NGINX server_name directive (required when tls_mode is nginx)."

  validation {
    condition = (
      var.deployment_mode == "zebra" ||
      var.tls_mode != "nginx" ||
      can(regex("^[A-Za-z0-9][A-Za-z0-9.-]{0,252}[A-Za-z0-9]$", var.tls_server_name))
    )
    error_message = "tls_server_name must be a valid DNS hostname when Zinder runs with tls_mode = nginx."
  }
}

variable "tls_cert_pem" {
  type        = string
  default     = ""
  sensitive   = true
  description = "PEM certificate chain (leaf first), stored in GCP Secret Manager when Zinder runs with tls_mode direct or nginx."
}

variable "tls_key_pem" {
  type        = string
  default     = ""
  sensitive   = true
  description = "PEM private key, stored in GCP Secret Manager when Zinder runs with tls_mode direct or nginx."

  validation {
    condition = (
      var.deployment_mode == "zebra" ||
      var.tls_mode == "none" ||
      (length(trimspace(var.tls_cert_pem)) > 0 && length(trimspace(var.tls_key_pem)) > 0)
    )
    error_message = "When Zinder runs with tls_mode direct or nginx, both tls_cert_pem and tls_key_pem are required."
  }
}

variable "enable_public_status" {
  type        = bool
  default     = false
  description = "Optional: expose GET /status on the public wallet endpoint (ZINDER_LIGHTWALLETD__PUBLIC_STATUS=true in direct mode, or NGINX /status route in nginx mode)."
}

variable "allow_plaintext_vpc_grpc" {
  type        = bool
  default     = false
  description = "Allow plaintext gRPC on port 9067 from plaintext_vpc_grpc_source_ranges when tls_mode is none."

  validation {
    condition     = !var.allow_plaintext_vpc_grpc || (var.deployment_mode != "zebra" && var.tls_mode == "none")
    error_message = "allow_plaintext_vpc_grpc can only be true when Zinder runs with tls_mode = none."
  }
}

variable "plaintext_vpc_grpc_source_ranges" {
  type        = list(string)
  default     = []
  description = "RFC1918 or RFC6598 IPv4 CIDRs allowed to reach plaintext gRPC port 9067 when allow_plaintext_vpc_grpc is true."

  validation {
    condition = (
      (!var.allow_plaintext_vpc_grpc || length(var.plaintext_vpc_grpc_source_ranges) > 0) &&
      alltrue([
        for c in var.plaintext_vpc_grpc_source_ranges : (
          can(cidrnetmask(c)) &&
          (
            (can(regex("^10\\.", c)) && tonumber(split("/", c)[1]) >= 8) ||
            (can(regex("^172\\.(1[6-9]|2[0-9]|3[0-1])\\.", c)) && tonumber(split("/", c)[1]) >= 12) ||
            (can(regex("^192\\.168\\.", c)) && tonumber(split("/", c)[1]) >= 16) ||
            (can(regex("^100\\.(6[4-9]|[7-9][0-9]|1[0-1][0-9]|12[0-7])\\.", c)) && tonumber(split("/", c)[1]) >= 10)
          )
        )
      ])
    )
    error_message = "plaintext_vpc_grpc_source_ranges must be non-empty when allow_plaintext_vpc_grpc is true and contain only RFC1918 or RFC6598 IPv4 CIDRs."
  }
}

variable "ssh_source_ranges" {
  type        = list(string)
  default     = []
  description = "Optional IPv4 CIDRs (prefix >= /8, never 0.0.0.0/0) allowed to SSH to port 22. Empty disables the SSH firewall rule."

  validation {
    condition = alltrue([
      for c in var.ssh_source_ranges : (
        can(cidrnetmask(c)) &&
        c != "0.0.0.0/0" &&
        tonumber(split("/", c)[1]) >= 8
      )
    ])
    error_message = "ssh_source_ranges must contain valid IPv4 CIDRs with prefix length >= 8 and never 0.0.0.0/0."
  }
}

variable "snapshot_bootstrap_enabled" {
  type        = bool
  default     = false
  description = "Bootstrap Zinder's initial RocksDB store from an ADR-0024 signed snapshot before starting (requires deployment_mode = zinder against an already-synced validator)."

  validation {
    condition     = !var.snapshot_bootstrap_enabled || var.deployment_mode == "zinder"
    error_message = "snapshot_bootstrap_enabled requires deployment_mode = zinder (a fresh co-located Zebra starts at genesis and cannot attest a snapshot before Compose starts)."
  }
}

variable "snapshot_availability_url" {
  type        = string
  default     = ""
  description = "HTTPS availability URL for ADR-0024 signed snapshot bootstrap."

  validation {
    condition     = var.snapshot_availability_url == "" || can(regex("^https://[A-Za-z0-9._~:/?#\\[\\]@!&()*+,;=%-]+$", var.snapshot_availability_url))
    error_message = "snapshot_availability_url must be empty or a strict ASCII https:// URL."
  }

  validation {
    condition     = !var.snapshot_bootstrap_enabled || var.snapshot_availability_url != ""
    error_message = "snapshot_availability_url is required when snapshot_bootstrap_enabled is true."
  }
}

variable "snapshot_public_keys" {
  type        = list(string)
  default     = []
  description = "64-hex-character Ed25519 public keys trusted to verify ADR-0024 snapshots."

  validation {
    condition = (
      alltrue([for k in var.snapshot_public_keys : can(regex("^[0-9a-fA-F]{64}$", k))]) &&
      (!var.snapshot_bootstrap_enabled || length(var.snapshot_public_keys) > 0)
    )
    error_message = "snapshot_public_keys must contain 64-hex Ed25519 keys and be non-empty when snapshot_bootstrap_enabled is true."
  }
}

variable "zebra_memory_limit" {
  type        = string
  default     = "4g"
  description = "Docker memory limit for the Zebra container."
}

variable "zinder_memory_limit" {
  type        = string
  default     = "16g"
  description = "Docker memory limit for the Zinder container."
}
