# The UI behind Google sign-in (Identity-Aware Proxy) on its own hostname, both off unless set in
# the git-ignored terraform.tfvars.
#
# IAP is on the Cloud Run service itself (the module's iap_allowed_domain): it guards the run.app
# URL and the hostname alike. The module grants the IAP service agent roles/run.invoker and the
# Workspace domain roles/iap.httpsResourceAccessor; this file adds the project number IAP needs,
# access for iap_members and ui_members, and the hostname. The IAP service agent must exist
# first: `gcloud beta services identity create --service=iap.googleapis.com` (README).
#
# The hostname is a Cloud Run domain mapping: free, no load balancer. Google marks domain mappings
# preview. The identity that applies must have verified the domain in Search Console, and a person
# adds the DNS record(s) in output dagster_dns_records.

locals {
  iap_enabled = var.iap_allowed_domain != null

  # Null when IAP is off, so nothing is read from the project.
  project_number = local.iap_enabled ? one(data.google_project.this[*].number) : null

  # With IAP on, the proxy's callers must pass IAP too.
  iap_extra_members = local.iap_enabled ? toset(concat(var.iap_members, var.ui_members)) : toset([])
}

data "google_project" "this" {
  count = local.iap_enabled ? 1 : 0

  project_id = var.project_id
}

resource "google_iap_web_cloud_run_service_iam_member" "extra" {
  for_each = local.iap_extra_members

  provider               = google-beta
  project                = local.project_number
  location               = var.region
  cloud_run_service_name = module.dagster.webserver_service_name
  role                   = "roles/iap.httpsResourceAccessor"
  member                 = each.value
}

resource "google_cloud_run_domain_mapping" "ui" {
  count = var.dagster_hostname != null ? 1 : 0

  name     = var.dagster_hostname
  location = var.region
  project  = var.project_id

  metadata {
    namespace = var.project_id
    labels    = var.labels
  }

  spec {
    route_name = module.dagster.webserver_service_name
  }

  lifecycle {
    # A hostname on a service that answers only run.invoker callers would answer no browser.
    precondition {
      condition     = local.iap_enabled
      error_message = "dagster_hostname is set without iap_allowed_domain."
    }
  }
}
