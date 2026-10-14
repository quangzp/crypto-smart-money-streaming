terraform {
  required_version = ">= 1.6"
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 6.0"
    }
  }
  backend "gcs" {
    prefix = "smart-money/infra"
  }
}

provider "google" {
  project = var.project_id
  region  = var.region
}
