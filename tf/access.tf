# Who may open the UI, through `gcloud run services proxy`: run.invoker to call the service and
# run.viewer for the proxy command to look it up, on this service only. Given in a git-ignored
# terraform.tfvars; nobody by default.
locals {
  ui_grants = {
    for pair in setproduct(var.ui_members, ["roles/run.invoker", "roles/run.viewer"]) :
    "${pair[1]} ${pair[0]}" => { member = pair[0], role = pair[1] }
  }
}

resource "google_cloud_run_v2_service_iam_member" "ui" {
  for_each = local.ui_grants

  provider = google-beta
  project  = var.project_id
  location = var.region
  name     = module.dagster.webserver_service_name
  role     = each.value.role
  member   = each.value.member
}
