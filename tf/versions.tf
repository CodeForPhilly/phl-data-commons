terraform {
  required_version = ">= 1.6.0"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "7.23.0"
    }
    google-beta = {
      source  = "hashicorp/google-beta"
      version = "7.23.0"
    }
  }

  # State in a versioned bucket created once by hand (README, "Deploy"):
  #   tofu init -backend-config="bucket=phl-data-commons-tfstate"
  backend "gcs" {
    prefix = "tf"
  }
}

provider "google" {
  project = var.project_id
  region  = var.region
}

provider "google-beta" {
  project = var.project_id
  region  = var.region
}
