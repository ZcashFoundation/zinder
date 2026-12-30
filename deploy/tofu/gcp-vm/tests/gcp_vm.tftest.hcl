mock_provider "google" {
  mock_resource "google_service_account" {
    defaults = {
      email  = "zinder-node-sa@example-project.iam.gserviceaccount.com"
      member = "serviceAccount:zinder-node-sa@example-project.iam.gserviceaccount.com"
    }
  }
}

variables {
  project_id   = "example-project"
  rpc_username = "zinder-ops"
  rpc_password = "p'ass$HOME0123456789abcdef"
  tls_cert_pem = "-----BEGIN CERTIFICATE-----\nFAKECERT\n-----END CERTIFICATE-----\n"
  tls_key_pem  = "-----BEGIN PRIVATE KEY-----\nFAKEKEYSECRET\n-----END PRIVATE KEY-----\n"
}

run "default_zebra_zinder_direct_tls" {
  command = plan

  assert {
    condition     = google_compute_firewall.deny_all_ingress.priority == 2000
    error_message = "tag-targeted deny-all ingress rule must exist at priority 2000"
  }

  assert {
    condition     = length(google_compute_firewall.zebra_p2p) == 1 && google_compute_firewall.zebra_p2p[0].priority == 1000
    error_message = "zebra-zinder must create priority-1000 Zebra P2P firewall rule"
  }

  assert {
    condition     = length(google_compute_firewall.zinder_tls) == 1 && google_compute_firewall.zinder_tls[0].priority == 1000
    error_message = "direct TLS mode must create priority-1000 port 443 firewall rule"
  }

  assert {
    condition     = length(google_compute_firewall.ssh) == 0
    error_message = "SSH firewall rule must not be created when ssh_source_ranges is empty"
  }

  assert {
    condition     = length(google_secret_manager_secret.tls_cert) == 1 && length(google_secret_manager_secret.tls_key) == 1
    error_message = "direct TLS mode must store TLS cert and key in Secret Manager"
  }

  assert {
    condition     = !strcontains(local.cloud_init_yaml, "FAKEKEYSECRET") && !strcontains(local.cloud_init_yaml, "p'ass$HOME0123456789abcdef")
    error_message = "VM user-data metadata must never contain RPC passwords or TLS private keys"
  }

  assert {
    condition     = yamldecode(local.compose_yaml).services.zebra.environment.ZEBRA_RPC__ENABLE_COOKIE_AUTH == "false"
    error_message = "Zebra must disable cookie auth and use static HTTP Basic auth"
  }

  assert {
    condition     = yamldecode(local.compose_yaml).services.zinder.environment.ZINDER_OPS__LISTEN_ADDR == "[::]:9108" && yamldecode(local.compose_yaml).services.zinder.environment.ZINDER_LIGHTWALLETD__LISTEN_ADDR == "[::]:9067"
    error_message = "Zinder container listeners must bind [::]:9108 and [::]:9067"
  }

  assert {
    condition     = yamldecode(local.direct_tls_override_yaml).services.zinder.environment.ZINDER_LIGHTWALLETD__TLS__CERT_PATH == "/run/lightwalletd-tls/fullchain.pem"
    error_message = "direct TLS override must set ZINDER_LIGHTWALLETD__TLS__CERT_PATH"
  }

  assert {
    condition     = yamldecode(local.compose_yaml).services.zebra.env_file[0].format == "raw" && yamldecode(local.compose_yaml).services.zinder.env_file[0].format == "raw"
    error_message = "Compose env_file entries must use format = raw"
  }

  assert {
    condition     = yamldecode(local.compose_yaml).services.zebra.volumes[0].bind.create_host_path == false && yamldecode(local.compose_yaml).services.zinder.volumes[0].bind.create_host_path == false
    error_message = "Zebra and Zinder data bind mounts must set create_host_path = false"
  }

  assert {
    condition     = anytrue([for f in local.write_files : f.path == "/etc/systemd/system/docker.service.d/zcash-mount.conf"]) && strcontains(local.docker_mount_dropin, "RequiresMountsFor=/var/lib/zinder-stack") && strcontains(local.bootstrap_script, "systemctl daemon-reload\nsystemctl enable --now docker.service")
    error_message = "docker.service drop-in must require /var/lib/zinder-stack mount and bootstrap must reload systemd before enabling docker.service"
  }

  assert {
    condition     = strcontains(local.refresh_secrets_script, "REFRESH_DEADLINE=$((SECONDS + 180))")
    error_message = "refresh-secrets helper must enforce a script-wide deadline"
  }

  assert {
    condition     = strcontains(local.systemd_unit, "RequiresMountsFor=/var/lib/zinder-stack") && strcontains(local.systemd_unit, "TimeoutStartSec=600") && strcontains(local.systemd_unit, "ExecStartPre=/usr/local/sbin/zcash-stack-refresh-secrets.sh")
    error_message = "systemd unit must guard /var/lib/zinder-stack mount, set TimeoutStartSec=600, and refresh secrets on start"
  }

  assert {
    condition     = !contains(keys(yamldecode(local.compose_yaml).services.zinder.environment), "ZINDER_LIGHTWALLETD__PUBLIC_STATUS")
    error_message = "ZINDER_LIGHTWALLETD__PUBLIC_STATUS must default to off"
  }
}

run "direct_tls_with_optional_public_status" {
  command = plan

  variables {
    enable_public_status = true
  }

  assert {
    condition     = yamldecode(local.compose_yaml).services.zinder.environment.ZINDER_LIGHTWALLETD__PUBLIC_STATUS == "true"
    error_message = "enable_public_status = true must set ZINDER_LIGHTWALLETD__PUBLIC_STATUS=true"
  }
}

run "nginx_tls_mode_default_no_status" {
  command = plan

  variables {
    tls_mode        = "nginx"
    tls_server_name = "lightwalletd.example.org"
  }

  assert {
    condition     = length(google_compute_firewall.zinder_tls) == 1
    error_message = "nginx TLS mode must create port 443 firewall rule"
  }

  assert {
    condition     = yamldecode(local.compose_yaml).services.zinder.environment.ZINDER_LIGHTWALLETD__TRUST_PROXY_CLIENT_ADDRESS == "true"
    error_message = "nginx mode must enable TRUST_PROXY_CLIENT_ADDRESS on Zinder"
  }

  assert {
    condition     = yamldecode(local.nginx_override_yaml).services.nginx.ulimits.nofile.soft == 65536
    error_message = "nginx container must set nofile 65536"
  }

  assert {
    condition     = !strcontains(local.nginx_conf, "location = /status")
    error_message = "nginx config must omit /status when enable_public_status is false"
  }
}

run "nginx_tls_mode_with_public_status" {
  command = plan

  variables {
    tls_mode             = "nginx"
    tls_server_name      = "lightwalletd.example.org"
    enable_public_status = true
  }

  assert {
    condition     = strcontains(local.nginx_conf, "location = /status")
    error_message = "nginx config must include /status when enable_public_status is true"
  }
}

run "zebra_only_mode" {
  command = plan

  variables {
    deployment_mode = "zebra"
    tls_cert_pem    = ""
    tls_key_pem     = ""
  }

  assert {
    condition     = length(google_compute_firewall.zebra_p2p) == 1
    error_message = "zebra-only mode must create P2P firewall rule"
  }

  assert {
    condition     = length(google_compute_firewall.zinder_tls) == 0
    error_message = "zebra-only mode must not open port 443"
  }

  assert {
    condition     = yamldecode(local.compose_yaml).services.zebra.environment.ZEBRA_RPC__INDEXER_LISTEN_ADDR == "127.0.0.1:8155"
    error_message = "zebra-only mode without allowlist must bind indexer gRPC on loopback"
  }
}

run "zinder_only_with_snapshot_bootstrap_and_none_tls" {
  command = plan

  variables {
    deployment_mode                  = "zinder"
    network                          = "testnet"
    external_node_rpc_url            = "http://10.0.0.10:18232"
    tls_mode                         = "none"
    tls_cert_pem                     = ""
    tls_key_pem                      = ""
    allow_plaintext_vpc_grpc         = true
    plaintext_vpc_grpc_source_ranges = ["10.0.0.0/24"]
    snapshot_bootstrap_enabled       = true
    snapshot_availability_url        = "https://snapshots.example.org/testnet/latest.json"
    snapshot_public_keys             = ["0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"]
  }

  assert {
    condition     = length(google_compute_firewall.zebra_p2p) == 0
    error_message = "zinder-only mode must not create Zebra P2P firewall rule"
  }

  assert {
    condition     = length(google_compute_firewall.zinder_tls) == 0
    error_message = "tls_mode = none must not open port 443"
  }

  assert {
    condition     = length(google_compute_firewall.zinder_vpc_grpc) == 1
    error_message = "allow_plaintext_vpc_grpc = true must create restricted 9067 firewall rule"
  }

  assert {
    condition     = strcontains(local.bootstrap_script, "snapshot bootstrap-from-snapshot") && strcontains(local.bootstrap_script, "/zinder/canonical/CURRENT")
    error_message = "snapshot_bootstrap_enabled must check canonical/CURRENT marker and render ADR-0024 bootstrap command"
  }
}

run "reject_shell_metacharacters_in_rpc_url" {
  command = plan

  variables {
    deployment_mode       = "zinder"
    external_node_rpc_url = "http://10.0.0.10:8232/$(whoami)"
  }

  expect_failures = [
    var.external_node_rpc_url,
  ]
}

run "reject_missing_tls_material_in_direct_mode" {
  command = plan

  variables {
    tls_mode     = "direct"
    tls_cert_pem = ""
    tls_key_pem  = ""
  }

  expect_failures = [
    var.tls_key_pem,
  ]
}

run "reject_public_ssh_cidr" {
  command = plan

  variables {
    ssh_source_ranges = ["0.0.0.0/0"]
  }

  expect_failures = [
    var.ssh_source_ranges,
  ]
}

run "reject_non_rfc1918_vpc_grpc_cidr" {
  command = plan

  variables {
    tls_mode                         = "none"
    tls_cert_pem                     = ""
    tls_key_pem                      = ""
    allow_plaintext_vpc_grpc         = true
    plaintext_vpc_grpc_source_ranges = ["8.8.8.0/24"]
  }

  expect_failures = [
    var.plaintext_vpc_grpc_source_ranges,
  ]
}

run "reject_snapshot_bootstrap_on_colocated_zebra_zinder" {
  command = plan

  variables {
    deployment_mode            = "zebra-zinder"
    snapshot_bootstrap_enabled = true
    snapshot_availability_url  = "https://snapshots.example.org/mainnet/latest.json"
    snapshot_public_keys       = ["0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"]
  }

  expect_failures = [
    var.snapshot_bootstrap_enabled,
  ]
}

run "reject_invalid_snapshot_public_key" {
  command = plan

  variables {
    deployment_mode            = "zinder"
    external_node_rpc_url      = "http://10.0.0.10:8232"
    snapshot_bootstrap_enabled = true
    snapshot_availability_url  = "https://snapshots.example.org/mainnet/latest.json"
    snapshot_public_keys       = ["not-a-64-hex-key"]
  }

  expect_failures = [
    var.snapshot_public_keys,
  ]
}
