locals {
  runs_zebra          = var.deployment_mode == "zebra" || var.deployment_mode == "zebra-zinder"
  runs_zinder         = var.deployment_mode == "zinder" || var.deployment_mode == "zebra-zinder"
  rpc_port            = var.network == "mainnet" ? 8232 : 18232
  zinder_network_name = var.network == "testnet" ? "zcash-testnet" : "zcash-mainnet"
  effective_rpc_url   = var.deployment_mode == "zebra-zinder" ? "http://zebra:${local.rpc_port}" : var.external_node_rpc_url
  effective_grpc_url = (
    var.deployment_mode == "zebra-zinder" && var.zinder_mode == "singlePodStatefulSet"
    ? "http://zebra:8155"
    : var.external_node_indexer_grpc_url
  )
  gateway_ns         = length(trimspace(var.gateway_parent_namespace)) > 0 ? var.gateway_parent_namespace : var.namespace
  storage_class_name = "zcash-hyperdisk-sync"
  rpc_secret_name    = "zcash-rpc-credentials"

  helm_values_base = {
    lightwalletd = {
      enabled = false
    }
    rpc = {
      credentials = {
        existingSecret = local.rpc_secret_name
      }
    }
    zebra = {
      enabled          = local.runs_zebra
      testnet          = var.network == "testnet"
      computeClass     = "Performance"
      storageClassName = local.storage_class_name
      nodeSelector = {
        "cloud.google.com/machine-family" = var.machine_family
      }
      image = {
        repository = var.zebra_image_repository
        tag        = var.zebra_image_tag
        hash       = var.zebra_image_hash
      }
      rpc = {
        staticAuth = {
          enabled = true
        }
        indexerListenAddr = "0.0.0.0:8155"
      }
      resources = {
        requests = {
          cpu    = tostring(var.zebra_cpu_request)
          memory = "${var.zebra_memory_request_gi}Gi"
        }
        limits = {
          memory = "${var.zebra_memory_request_gi}Gi"
        }
      }
    }
    zinder = {
      enabled = local.runs_zinder
      mode    = var.zinder_mode
      preset  = var.zinder_preset
      network = local.zinder_network_name
      image = {
        repository = var.zinder_image_repository
        tag        = var.zinder_image_tag
        hash       = var.zinder_image_hash
      }
      node = merge(
        length(trimspace(local.effective_rpc_url)) > 0 ? tomap({ rpcUrl = local.effective_rpc_url }) : tomap({}),
        length(trimspace(local.effective_grpc_url)) > 0 ? tomap({ indexerGrpcUrl = local.effective_grpc_url }) : tomap({}),
      )
      resources = {
        requests = {
          cpu    = tostring(var.zinder_cpu_request)
          memory = "${var.zinder_memory_request_gi}Gi"
        }
        limits = {
          memory = "${var.zinder_memory_request_gi}Gi"
        }
      }
    }
  }

  helm_values_single_pod = {
    zinder = {
      computeClass     = "Performance"
      storageClassName = local.storage_class_name
      nodeSelector = {
        "cloud.google.com/machine-family" = var.machine_family
      }
    }
  }

  helm_values_readers_http = {
    zinder = {
      replicas = var.readers_replicas
      postgres = {
        existingSecret = var.postgres_secret_name
      }
      segmentStore = {
        backend       = "http"
        publicBaseUrl = var.segment_store_public_base_url
      }
    }
  }

  helm_values_readers_s3 = {
    zinder = {
      replicas = var.readers_replicas
      postgres = {
        existingSecret = var.postgres_secret_name
      }
      segmentStore = {
        backend            = "s3"
        endpoint           = var.segment_store_endpoint
        bucket             = var.segment_store_bucket
        region             = var.segment_store_region
        existingSecret     = var.segment_store_existing_secret
        accessKeyIdKey     = var.segment_store_access_key_id_key
        secretAccessKeyKey = var.segment_store_secret_access_key_key
      }
    }
  }

  helm_values_gateway = {
    gatewayApi = {
      enabled = true
      parentRefs = [
        {
          name      = var.gateway_parent_name
          namespace = local.gateway_ns
        }
      ]
      grpc = {
        zinder = {
          enabled   = true
          hostnames = [var.gateway_hostname]
        }
      }
    }
  }

  helm_values_yaml = compact([
    yamlencode(local.helm_values_base),
    local.runs_zinder && var.zinder_mode == "singlePodStatefulSet" ? yamlencode(local.helm_values_single_pod) : "",
    local.runs_zinder && var.zinder_mode == "readersDeployment" && var.segment_store_backend == "http" ? yamlencode(local.helm_values_readers_http) : "",
    local.runs_zinder && var.zinder_mode == "readersDeployment" && var.segment_store_backend == "s3" ? yamlencode(local.helm_values_readers_s3) : "",
    local.runs_zinder && var.enable_gateway_grpc_route ? yamlencode(local.helm_values_gateway) : "",
  ])
}

resource "google_container_cluster" "autopilot" {
  name             = var.cluster_name
  location         = var.region
  enable_autopilot = true
  network          = var.network_name
  subnetwork       = var.subnetwork_name

  release_channel {
    channel = var.release_channel
  }

  gateway_api_config {
    channel = "CHANNEL_STANDARD"
  }
}

resource "kubernetes_namespace_v1" "zcash" {
  metadata {
    name = var.namespace
  }
}

resource "kubernetes_storage_class_v1" "hyperdisk_sync" {
  metadata {
    name = local.storage_class_name
  }

  storage_provisioner    = "pd.csi.storage.gke.io"
  reclaim_policy         = "Retain"
  volume_binding_mode    = "WaitForFirstConsumer"
  allow_volume_expansion = true

  parameters = {
    type                               = "hyperdisk-balanced"
    "provisioned-iops-on-create"       = tostring(var.hyperdisk_iops)
    "provisioned-throughput-on-create" = "${var.hyperdisk_throughput_mib}Mi"
  }
}

resource "kubernetes_secret_v1" "rpc_credentials" {
  metadata {
    name      = local.rpc_secret_name
    namespace = kubernetes_namespace_v1.zcash.metadata[0].name
  }

  data = {
    "rpc-user"     = trimspace(var.rpc_username)
    "rpc-password" = trimspace(var.rpc_password)
  }

  type = "Opaque"
}

resource "helm_release" "zcash_stack" {
  name       = "zcash-stack"
  namespace  = kubernetes_namespace_v1.zcash.metadata[0].name
  repository = length(trimspace(var.chart_repository)) > 0 ? var.chart_repository : null
  chart      = var.chart_name
  version    = var.chart_version
  wait       = var.helm_wait

  values = local.helm_values_yaml

  depends_on = [
    kubernetes_storage_class_v1.hyperdisk_sync,
    kubernetes_secret_v1.rpc_credentials,
  ]
}
