mock_provider "google" {}

variables {
  project_id      = "rmp-offline-test-proj"
  run_id          = "ab12cd"
  location        = "us-central1"
  owner_principal = "user:operator@example.com"
}

run "verify_least_privilege_authorized_view_no_iam_conflict_and_telemetry_role" {
  command = plan

  assert {
    condition     = google_storage_bucket.staging.uniform_bucket_level_access == true
    error_message = "Staging bucket must enforce uniform bucket-level access."
  }

  assert {
    condition     = google_storage_bucket.staging.public_access_prevention == "enforced"
    error_message = "Staging bucket must enforce public_access_prevention."
  }

  assert {
    condition     = google_storage_bucket.staging.soft_delete_policy[0].retention_duration_seconds == 0
    error_message = "Ephemeral staging bucket must disable 7-day GCS soft-delete retention."
  }

  assert {
    condition     = google_storage_bucket.staging.location == "us-central1"
    error_message = "Staging bucket must be co-located in us-central1."
  }

  assert {
    condition     = length(google_bigquery_dataset.datasets) == 6
    error_message = "Exactly six scoped ephemeral datasets (raw, build, opt, full, publish, consumer) must be declared."
  }

  assert {
    condition     = alltrue([for ds in google_bigquery_dataset.datasets : ds.default_table_expiration_ms == 86400000])
    error_message = "Every ephemeral dataset must enforce a 24-hour fallback table TTL."
  }

  assert {
    condition     = alltrue([for ds in google_bigquery_dataset.datasets : ds.max_time_travel_hours == "48"])
    error_message = "Every ephemeral dataset must minimize BigQuery time-travel retention to 48 hours."
  }

  assert {
    condition     = google_bigquery_table.published_metric_values.dataset_id == "rmp_bq_ab12cd_publish"
    error_message = "Published table must reside in internal *_publish dataset."
  }

  assert {
    condition     = google_bigquery_table.v_published_metric_values.dataset_id == "rmp_bq_ab12cd_consumer"
    error_message = "Consumer view must reside in separate *_consumer dataset."
  }

  assert {
    condition     = google_bigquery_dataset_access.consumer_authorized_view.dataset_id == "rmp_bq_ab12cd_publish"
    error_message = "Authorized view grant must attach to the internal *_publish dataset."
  }

  assert {
    condition     = google_bigquery_dataset_access.consumer_authorized_view.view[0].dataset_id == "rmp_bq_ab12cd_consumer"
    error_message = "Authorized view grant must reference the *_consumer view."
  }

  assert {
    condition     = google_bigquery_dataset_access.builder_publish_owner.dataset_id == "rmp_bq_ab12cd_publish" && google_bigquery_dataset_access.builder_publish_owner.role == "OWNER"
    error_message = "Builder *_publish ownership must use google_bigquery_dataset_access (never mixed with dataset_iam_member)."
  }

  assert {
    condition     = !contains(keys(google_bigquery_dataset_iam_member.builder_target_owner), "publish")
    error_message = "*_publish must not also be managed by google_bigquery_dataset_iam_member."
  }

  assert {
    condition     = length(google_service_account.principals) == 4
    error_message = "Exactly four distinct least-privilege service accounts must be declared."
  }

  assert {
    condition     = alltrue([for m in google_project_iam_member.bq_job_user : m.role == "roles/bigquery.jobUser"])
    error_message = "Standard project IAM must be restricted strictly to roles/bigquery.jobUser."
  }

  assert {
    condition     = toset(google_project_iam_custom_role.bq_own_job_telemetry.permissions) == toset(["bigquery.jobs.get", "bigquery.jobs.list", "bigquery.jobs.update"])
    error_message = "Custom telemetry role must grant ONLY own-job get/list/update permissions (no listAll or dataset creation)."
  }

  assert {
    condition     = google_storage_bucket_iam_member.loader_staging_objects.role == "roles/storage.objectUser"
    error_message = "Loader staging grant must be bucket-scoped roles/storage.objectUser."
  }

  assert {
    condition     = google_bigquery_dataset_iam_member.loader_raw_editor.dataset_id == "rmp_bq_ab12cd_raw"
    error_message = "Loader dataEditor grant must be scoped strictly to *_raw."
  }

  assert {
    condition     = alltrue([for m in google_bigquery_dataset_iam_member.readers_consumer_viewer : m.dataset_id == "rmp_bq_ab12cd_consumer"])
    error_message = "Reader grants must be scoped strictly to *_consumer (zero direct *_publish access)."
  }
}
