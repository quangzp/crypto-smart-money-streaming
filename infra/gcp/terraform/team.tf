# Quyền cho thành viên nhóm — đọc từ infra/team/members.yaml (gitignored; mẫu: members.example.yaml).
# Chủ project (Owner, người có credit) không khai ở đây. Thành viên KHÔNG cần thẻ/credit riêng:
# họ `gcloud auth login` bằng Gmail của mình và làm việc trên cùng project/cluster.
locals {
  members_file = "${path.module}/../../team/members.yaml"
  members      = fileexists(local.members_file) ? yamldecode(file(local.members_file)).members : []

  role_sets = {
    developer = [
      "roles/container.developer",      # kubectl/deploy mọi namespace trên cluster
      "roles/cloudbuild.builds.editor", # ./scripts/gcp.sh build
      "roles/artifactregistry.reader",  # kéo image
      "roles/logging.viewer",           # đọc log hệ thống GKE
      "roles/serviceusage.serviceUsageConsumer",
    ]
    viewer = [
      "roles/container.clusterViewer",
      "roles/logging.viewer",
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

# Developer chạy `gcloud builds submit --service-account=<builder>` → cần quyền "dùng" SA builder
resource "google_service_account_iam_member" "team_use_builder" {
  for_each           = toset(local.developers)
  service_account_id = google_service_account.builder.name
  role               = "roles/iam.serviceAccountUser"
  member             = "user:${each.value}"
}

output "team_members" {
  value = [for m in local.members : "${m.name} (${lookup(m, "role", "developer")})"]
}
