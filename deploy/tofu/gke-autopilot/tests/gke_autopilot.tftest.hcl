mock_provider "google" {}
mock_provider "kubernetes" {}
mock_provider "helm" {}

variables {
  project_id      = "example-project"
  subnetwork_name = "example-subnet"
  rpc_username    = "zinder-ops"
  rpc_password    = "0123456789abcdef0123456789abcdef"
}

run "default_zebra_zinder_single_pod" {
  command = plan

  assert {
    condition     = google_container_cluster.autopilot.enable_autopilot == true
    error_message = "GKE cluster must enable Autopilot"
  }

  assert {
    condition     = kubernetes_storage_class_v1.hyperdisk_sync.reclaim_policy == "Retain" && kubernetes_storage_class_v1.hyperdisk_sync.parameters["type"] == "hyperdisk-balanced" && kubernetes_storage_class_v1.hyperdisk_sync.parameters["provisioned-iops-on-create"] == "12000" && kubernetes_storage_class_v1.hyperdisk_sync.parameters["provisioned-throughput-on-create"] == "400Mi"
    error_message = "StorageClass must use hyperdisk-balanced with Retain policy and provisioned IOPS/throughput"
  }

  assert {
    condition     = helm_release.zcash_stack.wait == false
    error_message = "helm_release must default wait = false so initial chain sync does not time out"
  }

  assert {
    condition     = yamldecode(helm_release.zcash_stack.values[0]).lightwalletd.enabled == false
    error_message = "Helm values must disable legacy lightwalletd"
  }

  assert {
    condition     = yamldecode(helm_release.zcash_stack.values[0]).zebra.testnet == false && yamldecode(helm_release.zcash_stack.values[0]).zinder.network == "zcash-mainnet"
    error_message = "Mainnet must set zebra.testnet = false and zinder.network = zcash-mainnet"
  }

  assert {
    condition     = yamldecode(helm_release.zcash_stack.values[0]).zebra.image.hash == "1b8419d93d1457eb21696d58d615ac1113ecab26c10208ce1768530408b609ad" && yamldecode(helm_release.zcash_stack.values[0]).zinder.image.hash == "6d9134b0cdb79b30cdb93710377a981c6cbb4a1b05613b8f5f1493d43f1735e2"
    error_message = "Images must pass separate 64-hex hash fields without sha256: prefix"
  }

  assert {
    condition     = yamldecode(helm_release.zcash_stack.values[0]).zebra.rpc.staticAuth.enabled == true && yamldecode(helm_release.zcash_stack.values[0]).zebra.rpc.indexerListenAddr == "0.0.0.0:8155"
    error_message = "Zebra must enable staticAuth and numeric SocketAddr 0.0.0.0:8155"
  }

  assert {
    condition     = yamldecode(helm_release.zcash_stack.values[0]).zinder.node.rpcUrl == "http://zebra:8232" && yamldecode(helm_release.zcash_stack.values[0]).zinder.node.indexerGrpcUrl == "http://zebra:8155"
    error_message = "Mainnet zebra-zinder must set rpcUrl and indexerGrpcUrl"
  }

  assert {
    condition     = yamldecode(helm_release.zcash_stack.values[1]).zinder.computeClass == "Performance" && yamldecode(helm_release.zcash_stack.values[1]).zinder.storageClassName == "zcash-hyperdisk-sync"
    error_message = "singlePodStatefulSet must set Performance computeClass and zcash-hyperdisk-sync"
  }
}

run "zebra_only_testnet_mode" {
  command = plan

  variables {
    deployment_mode = "zebra"
    network         = "testnet"
  }

  assert {
    condition     = yamldecode(helm_release.zcash_stack.values[0]).zebra.testnet == true && yamldecode(helm_release.zcash_stack.values[0]).zinder.enabled == false
    error_message = "zebra-only testnet must set zebra.testnet = true and zinder.enabled = false"
  }
}

run "zinder_only_readers_s3_with_gateway_api" {
  command = plan

  variables {
    deployment_mode               = "zinder"
    zinder_mode                   = "readersDeployment"
    zinder_preset                 = "light-wallet"
    external_node_rpc_url         = "http://zebra.external.svc:8232"
    postgres_secret_name          = "zinder-postgres-reader"
    segment_store_backend         = "s3"
    segment_store_endpoint        = "https://s3.example.org"
    segment_store_bucket          = "zinder-segments"
    segment_store_existing_secret = "zinder-s3-creds"
    readers_replicas              = 3
    enable_gateway_grpc_route     = true
    gateway_hostname              = "lightwalletd.example.org"
  }

  assert {
    condition     = yamldecode(helm_release.zcash_stack.values[1]).zinder.postgres.existingSecret == "zinder-postgres-reader" && yamldecode(helm_release.zcash_stack.values[1]).zinder.segmentStore.bucket == "zinder-segments"
    error_message = "readersDeployment s3 must pass postgres and s3 segmentStore fields"
  }

  assert {
    condition     = yamldecode(helm_release.zcash_stack.values[2]).gatewayApi.enabled == true && yamldecode(helm_release.zcash_stack.values[2]).gatewayApi.grpc.zinder.hostnames[0] == "lightwalletd.example.org"
    error_message = "enable_gateway_grpc_route must configure gatewayApi.enabled and hostnames list"
  }
}

run "zinder_only_readers_http" {
  command = plan

  variables {
    deployment_mode               = "zinder"
    zinder_mode                   = "readersDeployment"
    zinder_preset                 = "light-wallet"
    external_node_rpc_url         = "http://zebra.external.svc:8232"
    postgres_secret_name          = "zinder-postgres-reader"
    segment_store_backend         = "http"
    segment_store_public_base_url = "https://segments.example.org/mainnet"
  }

  assert {
    condition     = yamldecode(helm_release.zcash_stack.values[1]).zinder.segmentStore.publicBaseUrl == "https://segments.example.org/mainnet"
    error_message = "readersDeployment http must pass segmentStore.publicBaseUrl"
  }
}

run "reject_invalid_autopilot_memory_ratio" {
  command = plan

  variables {
    zinder_cpu_request       = 2
    zinder_memory_request_gi = 16
  }

  expect_failures = [
    var.zinder_memory_request_gi,
  ]
}

run "reject_readers_deployment_without_postgres_secret" {
  command = plan

  variables {
    deployment_mode               = "zinder"
    zinder_mode                   = "readersDeployment"
    external_node_rpc_url         = "http://zebra.external.svc:8232"
    segment_store_backend         = "http"
    segment_store_public_base_url = "https://segments.example.org/mainnet"
  }

  expect_failures = [
    var.postgres_secret_name,
  ]
}

run "reject_readers_explorer_with_gateway_grpc_route" {
  command = plan

  variables {
    deployment_mode               = "zinder"
    zinder_mode                   = "readersDeployment"
    zinder_preset                 = "explorer"
    postgres_secret_name          = "zinder-postgres-reader"
    segment_store_backend         = "http"
    segment_store_public_base_url = "https://segments.example.org/mainnet"
    enable_gateway_grpc_route     = true
    gateway_hostname              = "explorer.example.org"
  }

  expect_failures = [
    var.enable_gateway_grpc_route,
  ]
}

run "reject_non_ascii_rpc_url_on_explorer_readers" {
  command = plan

  variables {
    deployment_mode               = "zinder"
    zinder_mode                   = "readersDeployment"
    zinder_preset                 = "explorer"
    external_node_rpc_url         = "https://é.example.org"
    postgres_secret_name          = "zinder-postgres-reader"
    segment_store_backend         = "http"
    segment_store_public_base_url = "https://segments.example.org/mainnet"
  }

  expect_failures = [
    var.external_node_rpc_url,
  ]
}

run "reject_gateway_api_without_hostname" {
  command = plan

  variables {
    enable_gateway_grpc_route = true
  }

  expect_failures = [
    var.gateway_hostname,
  ]
}
