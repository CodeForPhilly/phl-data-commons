# The data bucket: raw rows that dlt lands (raw/) and everything published (the catalog, each
# topic's collections, GeoParquet, PMTiles and earlier versions). Published means readable by
# anyone when public_read is true.
resource "google_storage_bucket" "data" {
  name                        = var.data_bucket
  location                    = var.region
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  public_access_prevention    = var.public_read ? "inherited" : "enforced"
  force_destroy               = false
  labels                      = var.labels

  # Browsers (map viewers reading PMTiles, DuckDB-Wasm reading Parquet) read by range request.
  cors {
    origin          = ["*"]
    method          = ["GET", "HEAD"]
    response_header = ["Content-Type", "Content-Length", "Content-Range", "Accept-Ranges", "ETag", "Range"]
    max_age_seconds = 3600
  }
}

resource "google_storage_bucket_iam_member" "public_read" {
  count = var.public_read ? 1 : 0

  bucket = google_storage_bucket.data.name
  role   = "roles/storage.objectViewer"
  member = "allUsers"
}

# The run worker lands raw rows and publishes; nothing else writes here.
resource "google_storage_bucket_iam_member" "run_worker_writes" {
  for_each = module.dagster.run_worker_service_account_emails

  bucket = google_storage_bucket.data.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${each.value}"
}

# dlt's filesystem destination (gcsfs) reads the bucket's own metadata before it writes, which
# storage.objectAdmin does not allow (it reported "Bucket does not exist"). legacyBucketReader
# adds storage.buckets.get on this bucket only.
resource "google_storage_bucket_iam_member" "run_worker_bucket_reader" {
  for_each = module.dagster.run_worker_service_account_emails

  bucket = google_storage_bucket.data.name
  role   = "roles/storage.legacyBucketReader"
  member = "serviceAccount:${each.value}"
}
