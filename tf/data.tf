# Two data buckets while the published files move to a bucket named for their hostname:
#
# - public (var.public_bucket, data.phl.io): where the pipeline lands raw rows (raw/) and publishes
#   everything (the catalog, each topic's collections, GeoParquet, PMTiles, snapshots). Object
#   versioning keeps each overwritten or deleted object for noncurrent_version_days.
# - data (var.data_bucket, phl-data-commons): the first bucket. Nothing writes to it any more; it
#   keeps its objects, public, until someone decides to remove it.
#
# Published means readable by anyone when public_read is true.

locals {
  # Browsers (map viewers reading PMTiles, DuckDB-Wasm reading Parquet) read by range request.
  # Cloud Storage uses response_header both for the response headers a page may read and for the
  # request headers a preflight allows, so the list carries Range and the conditional-request
  # headers (If-*) a reader sends to check that a file did not change between two ranged reads; the
  # Portolan profile's hosting rules ask for all of them (rashid's PTL-LIV-005).
  data_cors = {
    origin = ["*"]
    method = ["GET", "HEAD"]
    response_header = [
      "Content-Type", "Content-Length", "Content-Range", "Accept-Ranges", "ETag", "Range",
      "If-Match", "If-None-Match", "If-Modified-Since", "If-Unmodified-Since",
    ]
    max_age_seconds = 3600
  }
}

# A bucket named for a domain (data.phl.io) can be created only by an identity that verified the
# domain in Google Search Console. The hostname needs a DNS record `data.phl.io. CNAME
# c.storage.googleapis.com.`, which serves plain HTTP only; https://storage.googleapis.com/<bucket>/
# is the HTTPS form of the same objects.
resource "google_storage_bucket" "public" {
  name                        = var.public_bucket
  location                    = var.region
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  public_access_prevention    = var.public_read ? "inherited" : "enforced"
  force_destroy               = false
  labels                      = var.labels

  # The second line of defence for history: a replaced or deleted object stays as a noncurrent
  # version for noncurrent_version_days (the first is the publish step refusing to shrink a year).
  versioning {
    enabled = true
  }

  lifecycle_rule {
    action {
      type = "Delete"
    }
    condition {
      days_since_noncurrent_time = var.noncurrent_version_days
    }
  }

  cors {
    origin          = local.data_cors.origin
    method          = local.data_cors.method
    response_header = local.data_cors.response_header
    max_age_seconds = local.data_cors.max_age_seconds
  }
}

resource "google_storage_bucket_iam_member" "public_read_public" {
  count = var.public_read ? 1 : 0

  bucket = google_storage_bucket.public.name
  role   = "roles/storage.objectViewer"
  member = "allUsers"
}

# The run worker lands raw rows and publishes; nothing else writes here.
resource "google_storage_bucket_iam_member" "run_worker_writes_public" {
  for_each = module.dagster.run_worker_service_account_emails

  bucket = google_storage_bucket.public.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${each.value}"
}

# dlt's filesystem destination (gcsfs) reads the bucket's own metadata before it writes, which
# storage.objectAdmin does not allow (it reported "Bucket does not exist"). legacyBucketReader
# adds storage.buckets.get on this bucket only.
resource "google_storage_bucket_iam_member" "run_worker_bucket_reader_public" {
  for_each = module.dagster.run_worker_service_account_emails

  bucket = google_storage_bucket.public.name
  role   = "roles/storage.legacyBucketReader"
  member = "serviceAccount:${each.value}"
}

# --- the first bucket, kept as it was ----------------------------------------------------------

resource "google_storage_bucket" "data" {
  name                        = var.data_bucket
  location                    = var.region
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  public_access_prevention    = var.public_read ? "inherited" : "enforced"
  force_destroy               = false
  labels                      = var.labels

  cors {
    origin          = local.data_cors.origin
    method          = local.data_cors.method
    response_header = local.data_cors.response_header
    max_age_seconds = local.data_cors.max_age_seconds
  }
}

resource "google_storage_bucket_iam_member" "public_read" {
  count = var.public_read ? 1 : 0

  bucket = google_storage_bucket.data.name
  role   = "roles/storage.objectViewer"
  member = "allUsers"
}

# The run worker's grants on the first bucket stay until it is removed, so a run of an older image
# or a rollback still works.
resource "google_storage_bucket_iam_member" "run_worker_writes" {
  for_each = module.dagster.run_worker_service_account_emails

  bucket = google_storage_bucket.data.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${each.value}"
}

resource "google_storage_bucket_iam_member" "run_worker_bucket_reader" {
  for_each = module.dagster.run_worker_service_account_emails

  bucket = google_storage_bucket.data.name
  role   = "roles/storage.legacyBucketReader"
  member = "serviceAccount:${each.value}"
}
