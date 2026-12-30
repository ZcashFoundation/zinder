output "cluster_name" {
  value       = google_container_cluster.autopilot.name
  description = "GKE Autopilot cluster name."
}

output "cluster_location" {
  value       = google_container_cluster.autopilot.location
  description = "GKE Autopilot cluster region."
}

output "namespace" {
  value       = kubernetes_namespace_v1.zcash.metadata[0].name
  description = "Kubernetes namespace hosting zcash-stack."
}

output "storage_class_name" {
  value       = kubernetes_storage_class_v1.hyperdisk_sync.metadata[0].name
  description = "Hyperdisk Balanced StorageClass created for node and indexer volumes."
}

output "helm_release_name" {
  value       = helm_release.zcash_stack.name
  description = "Helm release name for zcash-stack."
}

output "deployment_mode" {
  value       = var.deployment_mode
  description = "Active deployment mode (zebra, zinder, or zebra-zinder)."
}

output "zinder_mode" {
  value       = var.zinder_mode
  description = "Configured Zinder Helm chart mode."
}
