locals {
  prefix = "rmp_bq_${var.run_id}"
  labels = {
    project    = "revenue-metrics-platform"
    run_id     = var.run_id
    managed_by = "terraform"
    ephemeral  = "true"
  }
  table_expiration_ms = var.table_expiration_hours * 3600 * 1000
  dataset_specs = {
    raw      = { id = "${local.prefix}_raw", description = "Ephemeral synthetic raw staging tables" }
    build    = { id = "${local.prefix}_build", description = "Ephemeral Arm A unoptimized dbt models" }
    opt      = { id = "${local.prefix}_opt", description = "Ephemeral Arm B partitioned/clustered/selective dbt models" }
    full     = { id = "${local.prefix}_full", description = "Ephemeral independent full-refresh parity dataset" }
    publish  = { id = "${local.prefix}_publish", description = "Ephemeral internal published metrics dataset (zero direct reader IAM)" }
    consumer = { id = "${local.prefix}_consumer", description = "Ephemeral consumer-facing dataset exposing Authorized View only" }
  }
}

# trivy:ignore:AVD-GCP-0066: Ephemeral <4-hour synthetic staging bucket on Free Trial; object versioning intentionally omitted so destroy leaves zero archived versions.
resource "google_storage_bucket" "staging" {
  name                        = "rmp-bq-${var.run_id}-stage"
  location                    = var.location
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = true
  labels                      = local.labels

  # Disable 7-day GCS soft-delete retention so ephemeral staging teardown leaves zero retained GCS objects.
  soft_delete_policy {
    retention_duration_seconds = 0
  }

  lifecycle_rule {
    action {
      type = "Delete"
    }
    condition {
      age = 1
    }
  }
}

resource "google_bigquery_dataset" "datasets" {
  for_each = local.dataset_specs

  dataset_id                  = each.value.id
  friendly_name               = each.value.id
  description                 = each.value.description
  location                    = var.location
  default_table_expiration_ms = local.table_expiration_ms
  # Minimum BigQuery time-travel window (48h) plus 7-day fail-safe = 9-day total retention envelope.
  max_time_travel_hours      = "48"
  delete_contents_on_destroy = true
  labels                     = local.labels
}

# Internal published table in *_publish (readers have ZERO IAM access to *_publish).
resource "google_bigquery_table" "published_metric_values" {
  dataset_id          = google_bigquery_dataset.datasets["publish"].dataset_id
  table_id            = "published_metric_values"
  deletion_protection = false
  labels              = local.labels

  schema = jsonencode([
    { name = "region", type = "STRING", mode = "NULLABLE" },
    { name = "metric_id", type = "STRING", mode = "NULLABLE" },
    { name = "value", type = "NUMERIC", mode = "NULLABLE" },
    { name = "numerator", type = "NUMERIC", mode = "NULLABLE" },
    { name = "denominator", type = "NUMERIC", mode = "NULLABLE" },
    { name = "excluded", type = "INT64", mode = "NULLABLE" },
    { name = "unit", type = "STRING", mode = "NULLABLE" },
    { name = "definition_version", type = "STRING", mode = "NULLABLE" },
    { name = "period_start", type = "DATE", mode = "NULLABLE" },
    { name = "period_end", type = "DATE", mode = "NULLABLE" },
  ])
}

# Consumer-facing view in separate *_consumer dataset projecting from *_publish.
resource "google_bigquery_table" "v_published_metric_values" {
  dataset_id          = google_bigquery_dataset.datasets["consumer"].dataset_id
  table_id            = "v_published_metric_values"
  deletion_protection = false
  labels              = local.labels

  view {
    query          = "SELECT region, metric_id, value, numerator, denominator, excluded, unit, definition_version, period_start, period_end FROM `${var.project_id}.${google_bigquery_dataset.datasets["publish"].dataset_id}.${google_bigquery_table.published_metric_values.table_id}`"
    use_legacy_sql = false
  }
}

# Genuine BigQuery Authorized View binding on *_publish permitting *_consumer.v_published_metric_values
# to read *_publish without granting readers direct access to *_publish tables.
resource "google_bigquery_dataset_access" "consumer_authorized_view" {
  project    = var.project_id
  dataset_id = google_bigquery_dataset.datasets["publish"].dataset_id

  view {
    project_id = var.project_id
    dataset_id = google_bigquery_dataset.datasets["consumer"].dataset_id
    table_id   = google_bigquery_table.v_published_metric_values.table_id
  }
}
