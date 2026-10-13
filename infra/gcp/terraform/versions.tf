terraform {
  required_version = ">= 1.6"
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 6.0"
    }
  }
  # State trên GCS (dùng chung cả nhóm, có khóa + versioning). Bucket tạo bởi `./scripts/gcp.sh state`,
  # cấu hình truyền lúc init: terraform init -backend-config="bucket=<project>-tfstate"
  backend "gcs" {
    prefix = "smart-money/infra"
  }
}

provider "google" {
  project = var.project_id
  region  = var.region
}
