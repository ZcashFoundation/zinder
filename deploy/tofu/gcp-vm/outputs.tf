output "instance_name" {
  value       = google_compute_instance.vm.name
  description = "Compute Engine instance name."
}

output "external_ip" {
  value       = google_compute_address.external.address
  description = "Static external IPv4 address of the VM."
}

output "service_account_email" {
  value       = google_service_account.vm.email
  description = "Dedicated service account email attached to the VM."
}

output "deployment_mode" {
  value       = var.deployment_mode
  description = "Active deployment mode (zebra, zinder, or zebra-zinder)."
}

output "network" {
  value       = var.network
  description = "Configured Zcash network."
}

output "tls_mode" {
  value       = local.runs_zinder ? var.tls_mode : "none"
  description = "Configured wallet TLS mode."
}

output "firewall_rules" {
  value = compact([
    google_compute_firewall.deny_all_ingress.name,
    local.runs_zebra ? google_compute_firewall.zebra_p2p[0].name : "",
    local.expose_public_tls ? google_compute_firewall.zinder_tls[0].name : "",
    local.expose_vpc_grpc ? google_compute_firewall.zinder_vpc_grpc[0].name : "",
    local.expose_zebra_grpc ? google_compute_firewall.zebra_indexer_grpc[0].name : "",
    length(var.ssh_source_ranges) > 0 ? google_compute_firewall.ssh[0].name : "",
  ])
  description = "Firewall rules created for this VM."
}
