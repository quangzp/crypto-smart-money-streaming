locals {
  members_file = "${path.module}/../../team/members.yaml"
  members      = fileexists(local.members_file) ? yamldecode(file(local.members_file)).members : []

  role_sets = {
    developer = [
      "roles/container.developer",
      "roles/cloudbuild.builds.editor",
      "roles/artifactregistry.reader",
      "roles/logging.viewer",
      "roles/serviceusage.serviceUsageConsumer",
    ]
    viewer = [
      "roles/container.viewer",
      "roles/logging.viewer",
      "roles/monitoring.viewer",
    ]
  }

  bindings = {
    for pair in flatten([
      for m in local.members : [
        for role in local.role_sets[lookup(m, "role", "developer")] : {
          key   = "${m.name}/${role}"
          email = m.email
          role  = role
        }
      ]
    ]) : pair.key => pair
  }

  developers = [for m in local.members : m.email if lookup(m, "role", "developer") == "developer"]
}

resource "google_project_iam_member" "team" {
  for_each = local.bindings
  project  = var.project_id
  role     = each.value.role
  member   = "user:${each.value.email}"
}

resource "google_service_account_iam_member" "team_use_builder" {
  for_each           = toset(local.developers)
  service_account_id = google_service_account.builder.name
  role               = "roles/iam.serviceAccountUser"
  member             = "user:${each.value}"
}

output "team_members" {
  value = [for m in local.members : "${m.name} (${lookup(m, "role", "developer")})"]
}
