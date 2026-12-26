# Ephemeral BigQuery Acceptance Infrastructure (Terraform)

Provisions strictly isolated, run-labeled, ephemeral Google Cloud resources for
`revenue-metrics-platform` native BigQuery scale acceptance in `us-central1`:

- **1 private GCS staging bucket** (`rmp-bq-<run_id>-stage`) with uniform bucket-level
  access, enforced public access prevention, **disabled soft-delete retention (`retention_duration_seconds = 0`)**,
  and 1-day lifecycle delete fallback.
- **6 private BigQuery datasets** (`raw`, `build`, `opt`, `full`, `publish`, `consumer`) with
  **48-hour minimum time-travel window**, 24-hour fallback table TTL, and explicit run labels.
- **Genuine BigQuery Authorized View boundary (zero IAM/access conflict):** internal
  `*_publish.published_metric_values` table (zero direct reader IAM) manages all access exclusively
  via `google_bigquery_dataset_access` (`builder_publish_owner` + `authorized_consumer_view`),
  exposing `*_consumer.v_published_metric_values` with Row-Access Policies applied on `*_publish`.
- **4 least-privilege Service Accounts** (`loader`, `builder`, `north`, `exec`) + **1 narrowly scoped
  custom own-job telemetry role** (`rmpBqOwnJobs_<run_id>` with only `bigquery.jobs.get`,
  `bigquery.jobs.list`, `bigquery.jobs.update`), zero project-wide `dataOwner`/`resourceViewer`/`bigquery.user`,
  and **zero downloadable JSON keys** (short-lived impersonation via `roles/iam.serviceAccountTokenCreator`).

## Offline validation (zero cloud access)

```text
terraform fmt -check -recursive
terraform init -backend=false
terraform validate
terraform test
trivy config . --severity HIGH,CRITICAL --exit-code 1
```

## Ephemeral lifecycle (only after explicit Gate 3 / Gate 4 authorization)

Never leave acceptance resources provisioned idle. Immediately after evidence capture—or after
any failed or interrupted run—execute:

```text
python scripts/teardown_bigquery.py --plan .local/bq-plan.json --approved-sha256 <PLAN_SHA256> --run-intent .local/bq-run/run-intent.json --owner-principal user:you@example.com --output .local/bq-teardown-audit.json
```
