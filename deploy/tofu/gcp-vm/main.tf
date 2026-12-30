locals {
  runs_zebra          = var.deployment_mode == "zebra" || var.deployment_mode == "zebra-zinder"
  runs_zinder         = var.deployment_mode == "zinder" || var.deployment_mode == "zebra-zinder"
  p2p_port            = var.network == "mainnet" ? 8233 : 18233
  rpc_port            = var.network == "mainnet" ? 8232 : 18232
  zebra_network_name  = var.network == "mainnet" ? "Mainnet" : "Testnet"
  zinder_network_name = var.network == "mainnet" ? "zcash-mainnet" : "zcash-testnet"
  expose_public_tls   = local.runs_zinder && (var.tls_mode == "direct" || var.tls_mode == "nginx")
  expose_vpc_grpc     = local.runs_zinder && var.tls_mode == "none" && var.allow_plaintext_vpc_grpc
  expose_zebra_grpc   = var.deployment_mode == "zebra" && length(var.zebra_indexer_allowlist_cidrs) > 0
  zebra_indexer_bind  = var.deployment_mode == "zebra-zinder" || local.expose_zebra_grpc ? "0.0.0.0:8155" : "127.0.0.1:8155"
  effective_rpc_url   = var.deployment_mode == "zebra-zinder" ? "http://zebra:${local.rpc_port}" : var.external_node_rpc_url
  effective_grpc_url  = var.deployment_mode == "zebra-zinder" ? "http://zebra:8155" : var.external_node_indexer_grpc_url
  vm_tag              = "${var.instance_name}-vm"

  rpc_user_secret_id = "${var.instance_name}-rpc-user"
  rpc_pass_secret_id = "${var.instance_name}-rpc-password"
  tls_cert_secret_id = "${var.instance_name}-tls-cert"
  tls_key_secret_id  = "${var.instance_name}-tls-key"

  zebra_service = {
    image     = var.zebra_image
    restart   = "unless-stopped"
    mem_limit = var.zebra_memory_limit
    ulimits = {
      nofile = {
        soft = 65536
        hard = 65536
      }
    }
    env_file = [
      {
        path   = "/etc/zcash-stack/secrets/zebra-auth.env"
        format = "raw"
      },
    ]
    environment = {
      ZEBRA_NETWORK__NETWORK         = local.zebra_network_name
      ZEBRA_STATE__CACHE_DIR         = "/var/lib/zebra"
      ZEBRA_RPC__LISTEN_ADDR         = "0.0.0.0:${local.rpc_port}"
      ZEBRA_RPC__INDEXER_LISTEN_ADDR = local.zebra_indexer_bind
      ZEBRA_RPC__ENABLE_COOKIE_AUTH  = "false"
      ZEBRA_RPC__RPC_PASSWORD_FILE   = "/run/secrets/zebra-rpc-password"
    }
    volumes = [
      {
        type   = "bind"
        source = "/var/lib/zinder-stack/zebra"
        target = "/var/lib/zebra"
        bind = {
          create_host_path = false
        }
      },
      {
        type      = "bind"
        source    = "/etc/zcash-stack/secrets/rpc.password"
        target    = "/run/secrets/zebra-rpc-password"
        read_only = true
      },
    ]
    ports = concat(
      [
        "${local.p2p_port}:${local.p2p_port}",
        "127.0.0.1:${local.rpc_port}:${local.rpc_port}",
      ],
      local.expose_zebra_grpc ? ["8155:8155"] : [],
    )
  }

  zinder_env_base = merge(
    {
      ZINDER_DEPLOYMENT__PRESET          = var.zinder_preset
      ZINDER_NETWORK__NAME               = local.zinder_network_name
      ZINDER_STORAGE__DATA_DIR           = "/var/lib/zinder"
      ZINDER_NODE__JSON_RPC_ADDR         = local.effective_rpc_url
      ZINDER_NODE__AUTH__METHOD          = "basic"
      ZINDER_OPS__LISTEN_ADDR            = "[::]:9108"
      ZINDER_LIGHTWALLETD__LISTEN_ADDR   = "[::]:9067"
      ZINDER_SECURITY__ALLOW_PUBLIC_BIND = "true"
    },
    local.effective_grpc_url != "" ? { ZINDER_NODE__INDEXER_GRPC_ADDR = local.effective_grpc_url } : {},
    var.tls_mode == "direct" && var.enable_public_status ? { ZINDER_LIGHTWALLETD__PUBLIC_STATUS = "true" } : {},
    var.tls_mode == "nginx" ? { ZINDER_LIGHTWALLETD__TRUST_PROXY_CLIENT_ADDRESS = "true" } : {},
  )

  zinder_service = {
    image             = var.zinder_image
    restart           = "unless-stopped"
    stop_grace_period = "30s"
    mem_limit         = var.zinder_memory_limit
    ulimits = {
      nofile = {
        soft = 65536
        hard = 65536
      }
    }
    command = ["serve"]
    env_file = [
      {
        path   = "/etc/zcash-stack/secrets/zinder-auth.env"
        format = "raw"
      },
    ]
    environment = local.zinder_env_base
    volumes = [
      {
        type   = "bind"
        source = "/var/lib/zinder-stack/zinder"
        target = "/var/lib/zinder"
        bind = {
          create_host_path = false
        }
      },
    ]
    ports = [
      "127.0.0.1:9108:9108",
      local.expose_vpc_grpc ? "9067:9067" : "127.0.0.1:9067:9067",
    ]
  }

  compose_services = merge(
    local.runs_zebra ? { zebra = local.zebra_service } : {},
    local.runs_zinder ? { zinder = local.zinder_service } : {},
  )

  compose_yaml = yamlencode({
    services = local.compose_services
  })

  direct_tls_override_yaml = yamlencode({
    services = {
      zinder = {
        ports = ["443:9067"]
        environment = {
          ZINDER_LIGHTWALLETD__TLS__CERT_PATH = "/run/lightwalletd-tls/fullchain.pem"
          ZINDER_LIGHTWALLETD__TLS__KEY_PATH  = "/run/lightwalletd-tls/privkey.pem"
        }
        volumes = [
          "/etc/zinder/lightwalletd-tls:/run/lightwalletd-tls:ro",
        ]
      }
    }
  })

  nginx_override_yaml = yamlencode({
    services = {
      zinder = {
        ports = ["443:443"]
      }
      nginx = {
        image        = var.nginx_image
        restart      = "unless-stopped"
        network_mode = "service:zinder"
        depends_on   = ["zinder"]
        ulimits = {
          nofile = {
            soft = 65536
            hard = 65536
          }
        }
        volumes = [
          "/etc/zinder/nginx/lightwalletd.nginx.conf:/etc/nginx/nginx.conf:ro",
          "/etc/zinder/lightwalletd-tls:/etc/nginx/certs:ro",
        ]
      }
    }
  })

  nginx_status_block = var.enable_public_status ? join("\n", [
    "        location = /status {",
    "            if ($request_method != GET) { return 404; }",
    "            limit_req zone=wallet_calls burst=160 nodelay;",
    "            proxy_pass http://reader_ops/status;",
    "        }",
  ]) : ""

  nginx_conf = join("\n", compact([
    "worker_processes 4;",
    "events { worker_connections 4096; }",
    "",
    "http {",
    "    access_log off;",
    "    error_log /dev/null emerg;",
    "    server_tokens off;",
    "    client_max_body_size 4m;",
    "    keepalive_timeout 620s;",
    "    keepalive_requests 10000;",
    "    limit_req_zone $binary_remote_addr zone=wallet_calls:4m rate=120r/s;",
    "    limit_conn_zone $binary_remote_addr zone=wallet_streams:4m;",
    "    limit_req_status 503;",
    "    limit_conn_status 503;",
    "",
    "    map $remote_addr $wallet_peer {",
    "        ~:      \"[$remote_addr]:$remote_port\";",
    "        default \"$remote_addr:$remote_port\";",
    "    }",
    "",
    "    upstream reader_ops {",
    "        server 127.0.0.1:9108;",
    "        keepalive 4;",
    "        keepalive_timeout 5s;",
    "    }",
    "",
    "    server {",
    "        listen 443 ssl;",
    "        http2 on;",
    "        server_name ${var.tls_server_name};",
    "        ssl_certificate /etc/nginx/certs/fullchain.pem;",
    "        ssl_certificate_key /etc/nginx/certs/privkey.pem;",
    "        ssl_protocols TLSv1.2 TLSv1.3;",
    "        if ($host != $server_name) { return 404; }",
    "",
    "        proxy_http_version 1.1;",
    "        proxy_pass_request_headers off;",
    "        proxy_pass_request_body off;",
    "        proxy_set_header Connection \"\";",
    "        proxy_set_header Content-Length \"\";",
    "        proxy_connect_timeout 1s;",
    "        proxy_read_timeout 2s;",
    "",
    "        location = /_ready {",
    "            internal;",
    "            proxy_method HEAD;",
    "            proxy_pass http://reader_ops/readyz;",
    "        }",
    local.nginx_status_block,
    "        location ~ ^/cash\\.z\\.wallet\\.sdk\\.rpc\\.CompactTxStreamer/(GetLatestBlock|GetBlock|GetBlockNullifiers|GetBlockRange|GetBlockRangeNullifiers|GetTransaction|SendTransaction|GetTaddressTxids|GetTaddressTransactions|GetTaddressBalance|GetTaddressBalanceStream|GetMempoolTx|GetMempoolStream|GetTreeState|GetLatestTreeState|GetSubtreeRoots|GetAddressUtxos|GetAddressUtxosStream|GetLightdInfo|GetStandardFee)$ {",
    "            if ($request_method !~ ^(POST|OPTIONS)$) { return 404; }",
    "            limit_req zone=wallet_calls burst=160 nodelay;",
    "            limit_conn wallet_streams 32;",
    "            auth_request /_ready;",
    "            error_page 401 403 500 502 504 =503 @unready;",
    "            grpc_set_header X-Zinder-Client-Address $wallet_peer;",
    "            grpc_set_header Forwarded \"\";",
    "            grpc_set_header X-Forwarded-For \"\";",
    "            grpc_set_header X-Real-IP \"\";",
    "            grpc_next_upstream off;",
    "            grpc_connect_timeout 3s;",
    "            grpc_read_timeout 1h;",
    "            grpc_send_timeout 1h;",
    "            grpc_pass grpc://127.0.0.1:9067;",
    "        }",
    "",
    "        location @unready { return 503; }",
    "        location / { return 404; }",
    "    }",
    "}",
    "",
  ]))

  compose_file_args = join(" ", compact([
    "-f /etc/zcash-stack/compose.yaml",
    local.runs_zinder && var.tls_mode == "direct" ? "-f /etc/zcash-stack/docker-compose.tls.yml" : "",
    local.runs_zinder && var.tls_mode == "nginx" ? "-f /etc/zcash-stack/docker-compose.nginx.yml" : "",
  ]))

  docker_mount_dropin = join("\n", [
    "[Unit]",
    "RequiresMountsFor=/var/lib/zinder-stack",
    "",
  ])

  systemd_unit = join("\n", [
    "[Unit]",
    "Description=Zinder stack (Docker Compose)",
    "Requires=docker.service",
    "After=docker.service network-online.target",
    "Wants=network-online.target",
    "RequiresMountsFor=/var/lib/zinder-stack",
    "",
    "[Service]",
    "Type=simple",
    "TimeoutStartSec=600",
    "WorkingDirectory=/etc/zcash-stack",
    "ExecStartPre=/usr/local/sbin/zcash-stack-refresh-secrets.sh",
    "ExecStart=/usr/bin/docker compose ${local.compose_file_args} up --no-build",
    "ExecStop=/usr/bin/docker compose ${local.compose_file_args} down",
    "Restart=on-failure",
    "RestartSec=30",
    "",
    "[Install]",
    "WantedBy=multi-user.target",
    "",
  ])

  snapshot_key_flags = join(" ", [for k in var.snapshot_public_keys : "--public-key '${k}'"])

  refresh_secrets_script_lines = concat(
    [
      "#!/usr/bin/env bash",
      "set -euo pipefail",
      "",
      "REFRESH_DEADLINE=$((SECONDS + 180))",
      "",
      "fetch_secret() {",
      "  local secret_id=\"$1\"",
      "  local dest_path=\"$2\"",
      "  local attempt=0 token",
      "  while true; do",
      "    attempt=$((attempt + 1))",
      "    if token=\"$(curl -fsS --connect-timeout 5 --max-time 10 -H 'Metadata-Flavor: Google' 'http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token' | python3 -c 'import json,sys; print(json.load(sys.stdin)[\"access_token\"])')\" && \\",
      "      curl -fsS --connect-timeout 5 --max-time 10 -H \"Authorization: Bearer $token\" \"https://secretmanager.googleapis.com/v1/projects/${var.project_id}/secrets/$secret_id/versions/latest:access\" \\",
      "        | python3 -c 'import base64,json,sys; sys.stdout.buffer.write(base64.b64decode(json.load(sys.stdin)[\"payload\"][\"data\"]))' > \"$dest_path.tmp\"; then",
      "      mv -f \"$dest_path.tmp\" \"$dest_path\"",
      "      return 0",
      "    fi",
      "    rm -f \"$dest_path.tmp\"",
      "    if [ \"$SECONDS\" -ge \"$REFRESH_DEADLINE\" ]; then",
      "      echo \"failed to fetch secret $secret_id within 180s refresh deadline (attempt $attempt)\" >&2",
      "      return 1",
      "    fi",
      "    echo \"retrying secret $secret_id (attempt $attempt)\" >&2",
      "    sleep 5",
      "  done",
      "}",
      "",
      "umask 077",
      "install -d -o root -g root -m 0750 /etc/zcash-stack/secrets",
      "fetch_secret '${local.rpc_user_secret_id}' /etc/zcash-stack/secrets/rpc.username",
      "fetch_secret '${local.rpc_pass_secret_id}' /etc/zcash-stack/secrets/rpc.password",
      "chown 10001:10001 /etc/zcash-stack/secrets/rpc.password",
      "chmod 0400 /etc/zcash-stack/secrets/rpc.username /etc/zcash-stack/secrets/rpc.password",
      "RPC_USER=\"$(cat /etc/zcash-stack/secrets/rpc.username)\"",
      "RPC_PASS=\"$(cat /etc/zcash-stack/secrets/rpc.password)\"",
      "printf 'ZEBRA_RPC__RPC_USER=%s\\n' \"$RPC_USER\" > /etc/zcash-stack/secrets/zebra-auth.env",
      "printf 'ZINDER_NODE__AUTH__USERNAME=%s\\nZINDER_NODE__AUTH__PASSWORD=%s\\n' \"$RPC_USER\" \"$RPC_PASS\" > /etc/zcash-stack/secrets/zinder-auth.env",
      "chmod 0600 /etc/zcash-stack/secrets/zebra-auth.env /etc/zcash-stack/secrets/zinder-auth.env",
    ],
    local.expose_public_tls ? [
      "install -d -o root -g 10001 -m 0750 /etc/zinder/lightwalletd-tls",
      "fetch_secret '${local.tls_cert_secret_id}' /etc/zinder/lightwalletd-tls/fullchain.pem",
      "fetch_secret '${local.tls_key_secret_id}' /etc/zinder/lightwalletd-tls/privkey.pem",
      "chown root:10001 /etc/zinder/lightwalletd-tls/fullchain.pem /etc/zinder/lightwalletd-tls/privkey.pem",
      "chmod 0444 /etc/zinder/lightwalletd-tls/fullchain.pem",
      "chmod 0440 /etc/zinder/lightwalletd-tls/privkey.pem",
    ] : [],
    [""],
  )

  refresh_secrets_script = join("\n", local.refresh_secrets_script_lines)

  bootstrap_script_lines = concat(
    [
      "#!/usr/bin/env bash",
      "set -euo pipefail",
      "",
      "DATA_DEV=\"/dev/disk/by-id/google-zinder-data\"",
      "DATA_MNT=\"/var/lib/zinder-stack\"",
      "",
      "if ! blkid \"$DATA_DEV\" >/dev/null 2>&1; then",
      "  mkfs.ext4 -m 1 -F \"$DATA_DEV\"",
      "fi",
      "mkdir -p \"$DATA_MNT\"",
      "if ! mountpoint -q \"$DATA_MNT\"; then",
      "  mount -o discard,defaults \"$DATA_DEV\" \"$DATA_MNT\"",
      "fi",
      "if ! grep -q \"$DATA_MNT\" /etc/fstab; then",
      "  echo \"$DATA_DEV $DATA_MNT ext4 discard,defaults,nofail 0 2\" >> /etc/fstab",
      "fi",
      "",
      "mkdir -p \"$DATA_MNT/zebra\" \"$DATA_MNT/zinder\"",
      "chown -R 10001:10001 \"$DATA_MNT/zebra\" \"$DATA_MNT/zinder\"",
      "",
      "if ! command -v docker >/dev/null 2>&1; then",
      "  install -m 0755 -d /etc/apt/keyrings",
      "  curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc",
      "  chmod a+r /etc/apt/keyrings/docker.asc",
      "  # shellcheck disable=SC1091",
      "  echo \"deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/ubuntu $(. /etc/os-release && echo \"$VERSION_CODENAME\") stable\" > /etc/apt/sources.list.d/docker.list",
      "  apt-get update",
      "  apt-get install -y docker-ce docker-ce-cli containerd.io docker-compose-plugin",
      "fi",
      "",
      "systemctl daemon-reload",
      "systemctl enable --now docker.service",
      "",
      "/usr/local/sbin/zcash-stack-refresh-secrets.sh",
    ],
    var.snapshot_bootstrap_enabled ? [
      "if [ ! -f \"$DATA_MNT/zinder/canonical/CURRENT\" ]; then",
      "  docker run --rm --env-file /etc/zcash-stack/secrets/zinder-auth.env \\",
      "    -e 'ZINDER_NETWORK__NAME=${local.zinder_network_name}' \\",
      "    -e 'ZINDER_STORAGE__DATA_DIR=/var/lib/zinder' \\",
      "    -e 'ZINDER_NODE__JSON_RPC_ADDR=${local.effective_rpc_url}' \\",
      "    -e 'ZINDER_NODE__AUTH__METHOD=basic' \\",
      "    -v \"$DATA_MNT/zinder:/var/lib/zinder\" \\",
      "    '${var.zinder_image}' \\",
      "    snapshot bootstrap-from-snapshot \\",
      "    --availability-url '${var.snapshot_availability_url}' \\",
      "    ${local.snapshot_key_flags}",
      "fi",
    ] : [],
    [
      "systemctl daemon-reload",
      "systemctl enable --now zinder-stack.service",
      "",
    ],
  )

  bootstrap_script = join("\n", local.bootstrap_script_lines)

  write_files = concat(
    [
      {
        path        = "/etc/zcash-stack/compose.yaml"
        permissions = "0644"
        owner       = "root:root"
        encoding    = "b64"
        content     = base64encode(local.compose_yaml)
      },
      {
        path        = "/etc/systemd/system/docker.service.d/zcash-mount.conf"
        permissions = "0644"
        owner       = "root:root"
        encoding    = "b64"
        content     = base64encode(local.docker_mount_dropin)
      },
      {
        path        = "/etc/systemd/system/zinder-stack.service"
        permissions = "0644"
        owner       = "root:root"
        encoding    = "b64"
        content     = base64encode(local.systemd_unit)
      },
      {
        path        = "/usr/local/sbin/zcash-stack-refresh-secrets.sh"
        permissions = "0700"
        owner       = "root:root"
        encoding    = "b64"
        content     = base64encode(local.refresh_secrets_script)
      },
      {
        path        = "/usr/local/sbin/zcash-stack-bootstrap.sh"
        permissions = "0700"
        owner       = "root:root"
        encoding    = "b64"
        content     = base64encode(local.bootstrap_script)
      },
    ],
    local.runs_zinder && var.tls_mode == "direct" ? [
      {
        path        = "/etc/zcash-stack/docker-compose.tls.yml"
        permissions = "0644"
        owner       = "root:root"
        encoding    = "b64"
        content     = base64encode(local.direct_tls_override_yaml)
      },
    ] : [],
    local.runs_zinder && var.tls_mode == "nginx" ? [
      {
        path        = "/etc/zcash-stack/docker-compose.nginx.yml"
        permissions = "0644"
        owner       = "root:root"
        encoding    = "b64"
        content     = base64encode(local.nginx_override_yaml)
      },
      {
        path        = "/etc/zinder/nginx/lightwalletd.nginx.conf"
        permissions = "0644"
        owner       = "root:root"
        encoding    = "b64"
        content     = base64encode(local.nginx_conf)
      },
    ] : [],
  )

  cloud_init_yaml = "#cloud-config\n${yamlencode({
    package_update = true
    packages       = ["ca-certificates", "curl", "gnupg", "python3"]
    write_files    = local.write_files
    runcmd         = [["/usr/local/sbin/zcash-stack-bootstrap.sh"]]
  })}"
}

resource "google_service_account" "vm" {
  account_id   = "${var.instance_name}-sa"
  display_name = "Zinder stack VM service account (${var.instance_name})"
}

resource "google_secret_manager_secret" "rpc_username" {
  secret_id = local.rpc_user_secret_id

  replication {
    auto {}
  }
}

resource "google_secret_manager_secret_version" "rpc_username" {
  secret      = google_secret_manager_secret.rpc_username.id
  secret_data = var.rpc_username
}

resource "google_secret_manager_secret_iam_member" "rpc_username_accessor" {
  secret_id = google_secret_manager_secret.rpc_username.secret_id
  role      = "roles/secretmanager.secretAccessor"
  member    = google_service_account.vm.member
}

resource "google_secret_manager_secret" "rpc_password" {
  secret_id = local.rpc_pass_secret_id

  replication {
    auto {}
  }
}

resource "google_secret_manager_secret_version" "rpc_password" {
  secret      = google_secret_manager_secret.rpc_password.id
  secret_data = var.rpc_password
}

resource "google_secret_manager_secret_iam_member" "rpc_password_accessor" {
  secret_id = google_secret_manager_secret.rpc_password.secret_id
  role      = "roles/secretmanager.secretAccessor"
  member    = google_service_account.vm.member
}

resource "google_secret_manager_secret" "tls_cert" {
  count     = local.expose_public_tls ? 1 : 0
  secret_id = local.tls_cert_secret_id

  replication {
    auto {}
  }
}

resource "google_secret_manager_secret_version" "tls_cert" {
  count       = local.expose_public_tls ? 1 : 0
  secret      = google_secret_manager_secret.tls_cert[0].id
  secret_data = var.tls_cert_pem
}

resource "google_secret_manager_secret_iam_member" "tls_cert_accessor" {
  count     = local.expose_public_tls ? 1 : 0
  secret_id = google_secret_manager_secret.tls_cert[0].secret_id
  role      = "roles/secretmanager.secretAccessor"
  member    = google_service_account.vm.member
}

resource "google_secret_manager_secret" "tls_key" {
  count     = local.expose_public_tls ? 1 : 0
  secret_id = local.tls_key_secret_id

  replication {
    auto {}
  }
}

resource "google_secret_manager_secret_version" "tls_key" {
  count       = local.expose_public_tls ? 1 : 0
  secret      = google_secret_manager_secret.tls_key[0].id
  secret_data = var.tls_key_pem
}

resource "google_secret_manager_secret_iam_member" "tls_key_accessor" {
  count     = local.expose_public_tls ? 1 : 0
  secret_id = google_secret_manager_secret.tls_key[0].secret_id
  role      = "roles/secretmanager.secretAccessor"
  member    = google_service_account.vm.member
}

resource "google_compute_disk" "data" {
  name = "${var.instance_name}-data"
  type = var.data_disk_type
  zone = var.zone
  size = var.data_disk_size_gb
}

resource "google_compute_address" "external" {
  name   = "${var.instance_name}-ip"
  region = var.region
}

resource "terraform_data" "vm_bootstrap_revision" {
  input = sha256(local.cloud_init_yaml)
}

resource "google_compute_instance" "vm" {
  name         = var.instance_name
  machine_type = var.machine_type
  zone         = var.zone
  tags         = [local.vm_tag]

  boot_disk {
    initialize_params {
      image = "ubuntu-os-cloud/ubuntu-2404-lts-amd64"
      size  = var.boot_disk_size_gb
      type  = "pd-ssd"
    }
  }

  attached_disk {
    source      = google_compute_disk.data.id
    device_name = "zinder-data"
  }

  network_interface {
    network    = var.network_name
    subnetwork = var.subnetwork

    access_config {
      nat_ip = google_compute_address.external.address
    }
  }

  service_account {
    email  = google_service_account.vm.email
    scopes = ["https://www.googleapis.com/auth/cloud-platform"]
  }

  metadata = {
    user-data = local.cloud_init_yaml
  }

  shielded_instance_config {
    enable_secure_boot          = true
    enable_vtpm                 = true
    enable_integrity_monitoring = true
  }

  lifecycle {
    replace_triggered_by = [
      terraform_data.vm_bootstrap_revision,
    ]
  }

  depends_on = [
    google_secret_manager_secret_version.rpc_username,
    google_secret_manager_secret_version.rpc_password,
    google_secret_manager_secret_version.tls_cert,
    google_secret_manager_secret_version.tls_key,
    google_secret_manager_secret_iam_member.rpc_username_accessor,
    google_secret_manager_secret_iam_member.rpc_password_accessor,
    google_secret_manager_secret_iam_member.tls_cert_accessor,
    google_secret_manager_secret_iam_member.tls_key_accessor,
  ]
}

resource "google_compute_firewall" "deny_all_ingress" {
  name          = "${var.instance_name}-deny-all-ingress"
  network       = var.network_name
  direction     = "INGRESS"
  priority      = 2000
  source_ranges = ["0.0.0.0/0"]
  target_tags   = [local.vm_tag]

  deny {
    protocol = "all"
  }
}

resource "google_compute_firewall" "zebra_p2p" {
  count = local.runs_zebra ? 1 : 0

  name          = "${var.instance_name}-zebra-p2p"
  network       = var.network_name
  direction     = "INGRESS"
  priority      = 1000
  source_ranges = ["0.0.0.0/0"]
  target_tags   = [local.vm_tag]

  allow {
    protocol = "tcp"
    ports    = [tostring(local.p2p_port)]
  }
}

resource "google_compute_firewall" "zinder_tls" {
  count = local.expose_public_tls ? 1 : 0

  name          = "${var.instance_name}-zinder-tls"
  network       = var.network_name
  direction     = "INGRESS"
  priority      = 1000
  source_ranges = ["0.0.0.0/0"]
  target_tags   = [local.vm_tag]

  allow {
    protocol = "tcp"
    ports    = ["443"]
  }
}

resource "google_compute_firewall" "zinder_vpc_grpc" {
  count = local.expose_vpc_grpc ? 1 : 0

  name          = "${var.instance_name}-zinder-vpc-grpc"
  network       = var.network_name
  direction     = "INGRESS"
  priority      = 1000
  source_ranges = var.plaintext_vpc_grpc_source_ranges
  target_tags   = [local.vm_tag]

  allow {
    protocol = "tcp"
    ports    = ["9067"]
  }
}

resource "google_compute_firewall" "zebra_indexer_grpc" {
  count = local.expose_zebra_grpc ? 1 : 0

  name          = "${var.instance_name}-zebra-indexer-grpc"
  network       = var.network_name
  direction     = "INGRESS"
  priority      = 1000
  source_ranges = var.zebra_indexer_allowlist_cidrs
  target_tags   = [local.vm_tag]

  allow {
    protocol = "tcp"
    ports    = ["8155"]
  }
}

resource "google_compute_firewall" "ssh" {
  count = length(var.ssh_source_ranges) > 0 ? 1 : 0

  name          = "${var.instance_name}-ssh"
  network       = var.network_name
  direction     = "INGRESS"
  priority      = 1000
  source_ranges = var.ssh_source_ranges
  target_tags   = [local.vm_tag]

  allow {
    protocol = "tcp"
    ports    = ["22"]
  }
}
