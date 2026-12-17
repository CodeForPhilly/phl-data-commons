output "webserver_url" {
  description = "The service's run.app URL (private: open it with ui_proxy_command)"
  value       = module.dagster.webserver_url
}

output "service_name" {
  value = module.dagster.webserver_service_name
}

output "ui_proxy_command" {
  description = "Open the UI at http://localhost:3000 while this runs"
  value       = "gcloud run services proxy ${module.dagster.webserver_service_name} --project ${var.project_id} --region ${var.region} --port 3000"
}

output "images" {
  description = "The image each input is planned with and where it came from: given, or read from what runs (live)"
  value       = module.dagster.images
}

output "image_repository" {
  value = "${var.region}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.images.repository_id}"
}

output "data_bucket" {
  description = "The first data bucket, which nothing writes to any more"
  value       = google_storage_bucket.data.name
}

output "public_bucket" {
  description = "The bucket the pipeline lands raw rows in and publishes to"
  value       = google_storage_bucket.public.name
}

output "public_base_url" {
  description = "HTTPS base URL of the published files when public_read is on"
  value       = "https://storage.googleapis.com/${google_storage_bucket.public.name}"
}

output "public_host_url" {
  description = "The same files at the bucket's own hostname: plain HTTP only, through a CNAME to c.storage.googleapis.com"
  value       = "http://${google_storage_bucket.public.name}"
}

output "deploy_workload_identity_provider" {
  description = "The DAGSTER_DEPLOY_WIF_PROVIDER repository variable"
  value       = module.dagster.deploy_workload_identity_provider
}

output "deploy_service_account_email" {
  description = "The DAGSTER_DEPLOY_SERVICE_ACCOUNT repository variable"
  value       = module.dagster.deploy_service_account_email
}

output "state_bucket_name" {
  value = module.dagster.state_bucket_name
}

output "logs_bucket_name" {
  value = module.dagster.logs_bucket_name
}

output "run_worker_job_names" {
  value = module.dagster.run_worker_job_names
}

output "schedule_scheduler_job_names" {
  value = module.dagster.schedule_scheduler_job_names
}

output "dagster_url" {
  description = "Where to open the UI: the hostname when set, else the run.app URL"
  value       = var.dagster_hostname != null ? "https://${var.dagster_hostname}" : module.dagster.webserver_url
}

output "dagster_dns_records" {
  description = "DNS records a person adds for dagster_hostname (empty until Cloud Run reports them)"
  value = var.dagster_hostname == null ? [] : [
    for r in try(google_cloud_run_domain_mapping.ui[0].status[0].resource_records, []) :
    { name = r.name, type = r.type, rrdata = r.rrdata }
  ]
}
