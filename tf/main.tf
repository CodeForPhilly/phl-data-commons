# Dagster on Cloud Run, from the public module's complete example
# (JarvusInnovations/terraform-google-dagster-cloud-run, examples/complete, v0.6.1), without its
# bucket sensor:
#
# - on-demand: one Cloud Run service (webserver, daemon sidecar, code server) that scales to zero,
#   never with a minimum instance; each run in its own Cloud Run Job execution.
# - No SQL database: Dagster's state in a private bucket the module creates (dagster-gcs-storage).
# - Google sign-in: IAP on the service for one Workspace domain and the UI on its own hostname
#   through a Cloud Run domain mapping (iap.tf), both set in the git-ignored terraform.tfvars.
#   Without them the service answers only callers with roles/run.invoker (access.tf).
# - Schedules fired by Cloud Scheduler through the module's tick Job, from the exported
#   schedules.auto.tfvars.json.
# - Deploy on merge: a keyless identity for .github/workflows/deploy-dagster.yml, and
#   images_from = "live", so a plan reads the images that workflow rolled.

locals {
  name_prefix = "phl-dagster"
  # The code location key: deploy/workspace.yaml's location_name and deploy/dagster.yaml's
  # job_name_by_code_location key.
  location = "commons"
}

module "dagster" {
  source = "github.com/JarvusInnovations/terraform-google-dagster-cloud-run?ref=v0.6.1"

  project_id  = var.project_id
  region      = var.region
  name_prefix = local.name_prefix
  labels      = var.labels

  deployment_mode = "on-demand"
  ondemand_daemon = "sidecar"

  # The code server's share of the instance. The module's default, 0.5 vCPU, loads the definitions
  # in 14 to 23 seconds, and the startup probe gave up at about 22 seconds on four deploys in three
  # days (the probe itself is fixed in the module). One vCPU halves the import time; the webserver
  # and daemon keep the module's defaults.
  consolidated_resources = {
    webserver   = { cpu = "250m", memory = "512Mi" }
    code_server = { cpu = "1", memory = "1Gi" }
    daemon      = { cpu = "250m", memory = "512Mi" }
  }

  state_bucket = {
    create = true
    prefix = "dagster"
  }

  # Google sign-in (IAP) on the service when iap_allowed_domain is set (iap.tf); otherwise the
  # service answers only callers with roles/run.invoker.
  iap_allowed_domain = var.iap_allowed_domain
  project_number     = local.project_number
  public_ingress     = false

  schedules = var.schedules

  images_from     = "live"
  webserver_image = var.webserver_image
  daemon_image    = var.daemon_image
  code_locations = {
    (local.location) = {
      image             = var.code_server_image
      module_name       = "phl_data_commons.definitions"
      port              = 3030
      run_worker_cpu    = var.run_worker_cpu
      run_worker_memory = var.run_worker_memory
    }
  }

  # Where the pipeline lands raw rows and publishes (src/phl_data_commons/lib/config.py): both in
  # the one public bucket, var.public_bucket (data.tf). The run worker's working files live in
  # /tmp, which is the Job's memory.
  extra_env = {
    PDC_DATA_ROOT  = "/tmp/pdc"
    PDC_RAW_URL    = "gs://${google_storage_bucket.public.name}/raw"
    PDC_PUBLIC_URL = "gs://${google_storage_bucket.public.name}"
  }

  # A ceiling, not a reservation. Three hours: the first refresh after the year tables landed
  # measured about 70 min of build and publish (every year of 50 new tables, with vector tiles)
  # after about 54 min of loads, over two hours; later nights skip unchanged years.
  run_timeout_seconds = 10800

  deploy_identity = var.github_repository == null ? null : {
    repository       = var.github_repository
    branches         = var.deploy_branches
    workflow         = ".github/workflows/deploy-dagster.yml"
    image_repository = google_artifact_registry_repository.images.repository_id
    # Lets the deploy workflow ask Dagster's GraphQL through IAP that the code location loaded.
    verify = var.iap_allowed_domain != null
  }
}

# Fail the plan if the names baked into the images drift from these.
resource "terraform_data" "config_coupling" {
  lifecycle {
    precondition {
      condition = yamldecode(file("${path.module}/../deploy/dagster.yaml")).run_launcher.config.job_name_by_code_location == {
        (local.location) = "${local.name_prefix}-run-worker-${local.location}"
      }
      error_message = "deploy/dagster.yaml job_name_by_code_location must be { ${local.location} = ${local.name_prefix}-run-worker-${local.location} }."
    }
    precondition {
      condition     = yamldecode(file("${path.module}/../deploy/dagster.yaml")).scheduler.config.name_prefix == local.name_prefix
      error_message = "deploy/dagster.yaml scheduler name_prefix must be ${local.name_prefix}."
    }
  }
}
