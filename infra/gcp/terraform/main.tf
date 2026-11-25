locals {
  services = [
    "compute.googleapis.com",
    "container.googleapis.com",
    "artifactregistry.googleapis.com",
    "cloudbuild.googleapis.com",
    "cloudbilling.googleapis.com",
    "billingbudgets.googleapis.com",
  ]
}

resource "google_project_service" "apis" {
  for_each           = toset(local.services)
  service            = each.value
  disable_on_destroy = false
}

resource "google_artifact_registry_repository" "images" {
  location      = var.region
  repository_id = "smart-money"
  format        = "DOCKER"
  description   = "Image tự build: hive-metastore, spark, spark-jobs, airflow, platform, simulator"
  depends_on    = [google_project_service.apis]
}

resource "google_service_account" "gke_nodes" {
  account_id   = "smart-money-gke-nodes"
  display_name = "GKE nodes — smart-money"
}

resource "google_project_iam_member" "gke_nodes" {
  for_each = toset([
    "roles/artifactregistry.reader",
    "roles/logging.logWriter",
    "roles/monitoring.metricWriter",
    "roles/monitoring.viewer",
    "roles/stackdriver.resourceMetadata.writer",
  ])
  project = var.project_id
  role    = each.value
  member  = "serviceAccount:${google_service_account.gke_nodes.email}"
}

resource "google_service_account" "builder" {
  account_id   = "smart-money-builder"
  display_name = "Cloud Build — smart-money images"
}

resource "google_artifact_registry_repository_iam_member" "builder_push" {
  location   = google_artifact_registry_repository.images.location
  repository = google_artifact_registry_repository.images.name
  role       = "roles/artifactregistry.writer"
  member     = "serviceAccount:${google_service_account.builder.email}"
}

resource "google_project_iam_member" "builder" {
  for_each = toset([
    "roles/logging.logWriter",
    "roles/storage.objectViewer",
  ])
  project = var.project_id
  role    = each.value
  member  = "serviceAccount:${google_service_account.builder.email}"
}

resource "google_container_cluster" "main" {
  name     = var.cluster_name
  location = var.zones[0]

  remove_default_node_pool = true
  initial_node_count       = 1
  deletion_protection      = false

  release_channel { channel = "REGULAR" }
  networking_mode = "VPC_NATIVE"
  ip_allocation_policy {}

  workload_identity_config { workload_pool = "${var.project_id}.svc.id.goog" }

  logging_config { enable_components = ["SYSTEM_COMPONENTS"] }
  monitoring_config { enable_components = ["SYSTEM_COMPONENTS"] }

  addons_config {
    gce_persistent_disk_csi_driver_config { enabled = true }
  }

  depends_on = [google_project_service.apis]
}

resource "google_container_node_pool" "data" {
  name           = "data"
  cluster        = google_container_cluster.main.id
  location       = var.zones[0]
  node_locations = var.zones
  node_count     = var.data_max_nodes_per_zone > var.data_nodes_per_zone ? null : var.data_nodes_per_zone

  dynamic "autoscaling" {
    for_each = var.data_max_nodes_per_zone > var.data_nodes_per_zone ? [1] : []
    content {
      min_node_count = var.data_nodes_per_zone
      max_node_count = var.data_max_nodes_per_zone
    }
  }

  management {
    auto_repair  = true
    auto_upgrade = true
  }

  node_config {
    machine_type    = var.data_machine_type
    disk_type       = "pd-balanced"
    disk_size_gb    = var.data_disk_gb
    service_account = google_service_account.gke_nodes.email
    oauth_scopes    = ["https://www.googleapis.com/auth/cloud-platform"]
    labels = {
      "smart-money.io/pool" = "data"
    }
    workload_metadata_config { mode = "GKE_METADATA" }
    shielded_instance_config { enable_secure_boot = true }
  }
}

resource "google_container_node_pool" "batch_spot" {
  count    = var.spot_pool_enabled ? 1 : 0
  name     = "batch-spot"
  cluster  = google_container_cluster.main.id
  location = var.zones[0]

  autoscaling {
    min_node_count = 0
    max_node_count = var.spot_max_nodes
  }

  node_config {
    machine_type    = var.spot_machine_type
    spot            = true
    disk_type       = "pd-balanced"
    disk_size_gb    = 50
    service_account = google_service_account.gke_nodes.email
    oauth_scopes    = ["https://www.googleapis.com/auth/cloud-platform"]
    labels = {
      "smart-money.io/pool" = "batch"
    }
    taint {
      key    = "smart-money.io/spot"
      value  = "true"
      effect = "NO_SCHEDULE"
    }
    workload_metadata_config { mode = "GKE_METADATA" }
  }
}

resource "google_billing_budget" "trial" {
  count           = var.billing_account_id == "" ? 0 : 1
  billing_account = var.billing_account_id
  display_name    = "smart-money ${var.budget_usd} USD"

  budget_filter { projects = ["projects/${data.google_project.this.number}"] }

  amount {
    specified_amount {
      currency_code = "USD"
      units         = tostring(var.budget_usd)
    }
  }
  threshold_rules { threshold_percent = 0.5 }
  threshold_rules { threshold_percent = 0.8 }
  threshold_rules { threshold_percent = 1.0 }
}

data "google_project" "this" {
  project_id = var.project_id
}
