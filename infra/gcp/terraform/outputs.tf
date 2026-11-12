output "registry" {
  description = "Giá trị REGISTRY cho scripts/build-images.sh và cluster-up.sh prod"
  value       = "${var.region}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.images.repository_id}"
}

output "builder_service_account" {
  value = google_service_account.builder.id
}

output "get_credentials" {
  value = "gcloud container clusters get-credentials ${google_container_cluster.main.name} --zone ${var.zones[0]} --project ${var.project_id}"
}
