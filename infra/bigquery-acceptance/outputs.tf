output "staging_bucket" {
  value = google_storage_bucket.staging.name
}

output "datasets" {
  value = { for k, ds in google_bigquery_dataset.datasets : k => ds.dataset_id }
}

output "authorized_view" {
  value = {
    source_dataset   = google_bigquery_dataset.datasets["publish"].dataset_id
    source_table     = google_bigquery_table.published_metric_values.table_id
    consumer_dataset = google_bigquery_dataset.datasets["consumer"].dataset_id
    consumer_view    = google_bigquery_table.v_published_metric_values.table_id
  }
}

output "service_accounts" {
  value = { for k, sa in google_service_account.principals : k => sa.email }
}

output "custom_telemetry_role" {
  value = google_project_iam_custom_role.bq_own_job_telemetry.name
}

output "labels" {
  value = local.labels
}
