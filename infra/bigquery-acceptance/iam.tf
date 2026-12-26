locals {
  sa_specs = {
    loader          = { id = "rmp-bq-${var.run_id}-loader", display = "RMP Ephemeral Raw Loader (${var.run_id})" }
    builder         = { id = "rmp-bq-${var.run_id}-builder", display = "RMP Ephemeral dbt Builder (${var.run_id})" }
    regional_reader = { id = "rmp-bq-${var.run_id}-north", display = "RMP Ephemeral North Regional Reader (${var.run_id})" }
    exec_reader     = { id = "rmp-bq-${var.run_id}-exec", display = "RMP Ephemeral Executive Reader (${var.run_id})" }
  }

  # Datasets managed exclusively via google_bigquery_dataset_iam_member (never mixed with dataset_access).
  # Note: *_publish is managed EXCLUSIVELY via google_bigquery_dataset_access (both builder owner + authorized view)
  # to eliminate the documented Terraform google_bigquery_dataset_iam_member vs dataset_access conflict.
  builder_iam_write_datasets = toset(["build", "opt", "full"])
  reader_keys                = toset(["regional_reader", "exec_reader"])
}

# Zero google_service_account_key resources are declared: authentication uses short-lived impersonation only.
resource "google_service_account" "principals" {
  for_each = local.sa_specs

  account_id   = each.value.id
  display_name = each.value.display
  description  = "Ephemeral least-privilege principal for revenue-metrics-platform BigQuery acceptance ${var.run_id}"
}

resource "google_service_account_iam_member" "owner_impersonation" {
  for_each = google_service_account.principals

  service_account_id = each.value.name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = var.owner_principal
}

# Minimum project role required to submit BigQuery jobs (grants zero table data access).
resource "google_project_iam_member" "bq_job_user" {
  for_each = google_service_account.principals

  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${each.value.email}"
}

# Narrow custom role supplying ONLY own-job telemetry and cancellation permissions
# (bigquery.jobs.list is required for INFORMATION_SCHEMA.JOBS_BY_USER; avoids broad roles/bigquery.user,
# roles/bigquery.resourceViewer, bigquery.jobs.listAll, and bigquery.datasets.create).
resource "google_project_iam_custom_role" "bq_own_job_telemetry" {
  project     = var.project_id
  role_id     = "rmpBqOwnJobs_${var.run_id}"
  title       = "RMP Ephemeral Own-Job Telemetry (${var.run_id})"
  description = "Least-privilege own-job list/get/cancel permissions for INFORMATION_SCHEMA.JOBS_BY_USER"
  permissions = [
    "bigquery.jobs.get",
    "bigquery.jobs.list",
    "bigquery.jobs.update",
  ]
}

resource "google_project_iam_member" "bq_own_job_telemetry_binding" {
  for_each = google_service_account.principals

  project = var.project_id
  role    = google_project_iam_custom_role.bq_own_job_telemetry.name
  member  = "serviceAccount:${each.value.email}"
}

# Loader: least-privilege object read/write ONLY on the ephemeral staging bucket + dataEditor ONLY on *_raw.
resource "google_storage_bucket_iam_member" "loader_staging_objects" {
  bucket = google_storage_bucket.staging.name
  role   = "roles/storage.objectUser"
  member = "serviceAccount:${google_service_account.principals["loader"].email}"
}

resource "google_bigquery_dataset_iam_member" "loader_raw_editor" {
  dataset_id = google_bigquery_dataset.datasets["raw"].dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.principals["loader"].email}"
}

# Builder: read-only on *_raw; dataset-scoped dataOwner on *_build, *_opt, *_full via dataset_iam_member.
resource "google_bigquery_dataset_iam_member" "builder_raw_viewer" {
  dataset_id = google_bigquery_dataset.datasets["raw"].dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = "serviceAccount:${google_service_account.principals["builder"].email}"
}

resource "google_bigquery_dataset_iam_member" "builder_target_owner" {
  for_each = local.builder_iam_write_datasets

  dataset_id = google_bigquery_dataset.datasets[each.key].dataset_id
  role       = "roles/bigquery.dataOwner"
  member     = "serviceAccount:${google_service_account.principals["builder"].email}"
}

# Builder ownership on *_publish uses google_bigquery_dataset_access exclusively (paired with
# google_bigquery_dataset_access.consumer_authorized_view in main.tf) to prevent IAM/access drift.
resource "google_bigquery_dataset_access" "builder_publish_owner" {
  project       = var.project_id
  dataset_id    = google_bigquery_dataset.datasets["publish"].dataset_id
  role          = "OWNER"
  user_by_email = google_service_account.principals["builder"].email
}

# Readers: read-only ONLY on *_consumer (Authorized View dataset). ZERO IAM grants on *_publish, *_raw, *_build, *_opt, *_full, or GCS.
resource "google_bigquery_dataset_iam_member" "readers_consumer_viewer" {
  for_each = local.reader_keys

  dataset_id = google_bigquery_dataset.datasets["consumer"].dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = "serviceAccount:${google_service_account.principals[each.key].email}"
}
