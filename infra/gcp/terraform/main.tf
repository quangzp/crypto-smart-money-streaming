locals {
  services = [
    "compute.googleapis.com",
    "container.googleapis.com",
    "artifactregistry.googleapis.com",
    "cloudbuild.googleapis.com",
    "cloudbilling.googleapis.com",
    "billingbudgets.googleapis.com",
    "cloudscheduler.googleapis.com",
    "cloudresourcemanager.googleapis.com",
    "pubsub.googleapis.com",
    "cloudfunctions.googleapis.com",
    "run.googleapis.com",
    "eventarc.googleapis.com",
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
  display_name    = "smart-money ${var.budget_amount} ${var.budget_currency}"

  budget_filter { projects = ["projects/${data.google_project.this.number}"] }

  amount {
    specified_amount {
      currency_code = var.budget_currency
      units         = tostring(var.budget_amount)
    }
  }
  threshold_rules { threshold_percent = 0.25 }
  threshold_rules { threshold_percent = 0.5 }
  threshold_rules { threshold_percent = 0.8 }
  threshold_rules { threshold_percent = 1.0 }
  threshold_rules {
    threshold_percent = 1.0
    spend_basis       = "FORECASTED_SPEND"
  }

  dynamic "all_updates_rule" {
    for_each = local.budget_guard ? [1] : []
    content {
      pubsub_topic                   = google_pubsub_topic.budget[0].id
      disable_default_iam_recipients = false
    }
  }
}

locals {
  node_pool_api = "https://container.googleapis.com/v1/projects/${var.project_id}/locations/${var.zones[0]}/clusters/${google_container_cluster.main.name}/nodePools"
  auto_pause_all = {
    "1-data-autoscaling-off" = { minute = 0, path = "data:setAutoscaling", body = jsonencode({ autoscaling = { enabled = false } }) }
    "2-data-size-0"          = { minute = 5, path = "data:setSize", body = jsonencode({ nodeCount = 0 }) }
    "3-spot-max-0"           = { minute = 10, path = "batch-spot:setAutoscaling", body = jsonencode({ autoscaling = { enabled = true, minNodeCount = 0, maxNodeCount = 0 } }) }
  }
  auto_pause_jobs = {
    for k, v in local.auto_pause_all : k => v
    if var.auto_pause_hour >= 0 && (var.spot_pool_enabled || !startswith(k, "3-"))
  }
}

resource "google_service_account" "auto_pause" {
  count        = var.auto_pause_hour < 0 && !local.budget_guard ? 0 : 1
  account_id   = "smart-money-auto-pause"
  display_name = "Cloud Scheduler tự pause node pool"
}

resource "google_project_iam_member" "auto_pause" {
  count   = var.auto_pause_hour < 0 && !local.budget_guard ? 0 : 1
  project = var.project_id
  role    = "roles/container.clusterAdmin"
  member  = "serviceAccount:${google_service_account.auto_pause[0].email}"
}

resource "google_cloud_scheduler_job" "auto_pause" {
  for_each  = local.auto_pause_jobs
  name      = "smart-money-auto-pause-${each.key}"
  region    = var.region
  schedule  = "${each.value.minute} ${var.auto_pause_hour} * * *"
  time_zone = var.auto_pause_time_zone

  retry_config { retry_count = 3 }

  http_target {
    http_method = "POST"
    uri         = "${local.node_pool_api}/${each.value.path}"
    body        = base64encode(each.value.body)
    headers     = { "Content-Type" = "application/json" }
    oauth_token {
      service_account_email = google_service_account.auto_pause[0].email
      scope                 = "https://www.googleapis.com/auth/cloud-platform"
    }
  }

  depends_on = [google_project_service.apis, google_project_iam_member.auto_pause, google_container_node_pool.data]
}

data "google_project" "this" {
  project_id = var.project_id
}

locals {
  budget_guard = var.billing_account_id != "" && var.budget_auto_pause
}

resource "google_pubsub_topic" "budget" {
  count      = local.budget_guard ? 1 : 0
  name       = "smart-money-budget"
  depends_on = [google_project_service.apis]
}

resource "google_storage_bucket" "functions" {
  count                       = local.budget_guard ? 1 : 0
  name                        = "${var.project_id}-functions"
  location                    = var.region
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = true
}

data "archive_file" "budget_guard" {
  type        = "zip"
  source_dir  = "${path.module}/../functions/budget_guard"
  output_path = "${path.module}/.build/budget_guard.zip"
}

resource "google_storage_bucket_object" "budget_guard" {
  count  = local.budget_guard ? 1 : 0
  name   = "budget_guard-${data.archive_file.budget_guard.output_md5}.zip"
  bucket = google_storage_bucket.functions[0].name
  source = data.archive_file.budget_guard.output_path
}

resource "google_service_account" "fn_build" {
  count        = local.budget_guard ? 1 : 0
  account_id   = "smart-money-fn-build"
  display_name = "Cloud Build — Cloud Functions"
}

resource "google_project_iam_member" "fn_build" {
  for_each = local.budget_guard ? toset([
    "roles/logging.logWriter",
    "roles/artifactregistry.writer",
    "roles/storage.objectViewer",
  ]) : toset([])
  project = var.project_id
  role    = each.value
  member  = "serviceAccount:${google_service_account.fn_build[0].email}"
}

resource "google_project_iam_member" "budget_guard_invoker" {
  for_each = local.budget_guard ? toset([
    "roles/run.invoker",
    "roles/eventarc.eventReceiver",
    "roles/serviceusage.serviceUsageConsumer",
  ]) : toset([])
  project = var.project_id
  role    = each.value
  member  = "serviceAccount:${google_service_account.auto_pause[0].email}"
}

resource "google_cloudfunctions2_function" "budget_guard" {
  count    = local.budget_guard ? 1 : 0
  name     = "smart-money-budget-guard"
  location = var.region

  build_config {
    runtime         = "python312"
    entry_point     = "handle"
    service_account = google_service_account.fn_build[0].id
    source {
      storage_source {
        bucket = google_storage_bucket.functions[0].name
        object = google_storage_bucket_object.budget_guard[0].name
      }
    }
  }

  service_config {
    max_instance_count    = 1
    available_memory      = "256M"
    timeout_seconds       = 540
    service_account_email = google_service_account.auto_pause[0].email
    environment_variables = {
      CLUSTER   = "projects/${var.project_id}/locations/${var.zones[0]}/clusters/${google_container_cluster.main.name}"
      LOCATION  = "projects/${var.project_id}/locations/${var.zones[0]}"
      SPOT_POOL = tostring(var.spot_pool_enabled)
    }
  }

  event_trigger {
    trigger_region        = var.region
    event_type            = "google.cloud.pubsub.topic.v1.messagePublished"
    pubsub_topic          = google_pubsub_topic.budget[0].id
    retry_policy          = "RETRY_POLICY_DO_NOT_RETRY"
    service_account_email = google_service_account.auto_pause[0].email
  }

  depends_on = [google_project_iam_member.fn_build, google_project_iam_member.budget_guard_invoker]
}
