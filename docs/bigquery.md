# Native BigQuery Scale Acceptance (`revenue-metrics-platform`)

**Status: Native BigQuery acceptance PASSED across all three scale tiers — Fixture (`g3fix03`), Enterprise (`g4ent02`, 12.47M fact rows), and Stress (`g4str02`, 37.38M fact rows) — with independently verified zero-residual 404 teardown, exact-cent financial parity, and CA$4.1707 cumulative ledger exposure under the unchanged CA$15.00 Free Trial ceiling.** See the consolidated sanitized evidence package in [docs/evidence/bigquery/README.md](evidence/bigquery/README.md) and [campaign-summary.json](evidence/bigquery/campaign-summary.json).

## Purpose & Preservation Boundary

This extension adds an isolated, strictly additive **native BigQuery** execution lane (`bigquery_dbt/`, `src/revenue_platform/bigquery_*.py`, `infra/bigquery-acceptance/`, `scripts/*bigquery*.py`) executing the exact same 15-model commercial revenue graph, 30 dbt tests, and synthetic USD metric contract across:

- **Fixture (`g3fix03` — PASSED)** (362 `fct_opportunity_daily` rows — Gate 3 smoke acceptance, **CA$0.4245** cumulative Gate 3 exposure across 3 runs vs. **CA$1.00** Gate 3 ceiling)
- **Enterprise (`g4ent02` — PASSED)** (60,000 accounts; 2,434,554 source rows; 12,470,664 `fct_opportunity_daily` rows; 5,395,893 `mart_pipeline` rows — Gate 4A, **CA$0.8204** run exposure; **CA$0.2880** confirmed query billing)
- **Stress (`g4str02` — PASSED)** (180,000 accounts; 7,303,918 source rows; 37,375,442 `fct_opportunity_daily` rows; 16,188,545 `mart_pipeline` rows — Gate 4B, **CA$2.1059** run exposure; **CA$0.8086** confirmed query billing; **CA$4.1707** total 6-run campaign exposure vs. **CA$15.00** ceiling)

All existing **DuckDB**, **Snowflake**, local performance benchmarks, lockfiles (`requirements.lock`, `requirements-performance.lock`), `dbt/` SQL, and historical evidence under `docs/evidence/` remain **byte-for-byte preserved** and are enforced offline by `scripts/check_bigquery_preservation.py` (187 preserved file checks). Three earlier fail-closed runs (`g3fix01`, `g3fix02`, `g4ent01`) are preserved transparently under [docs/evidence/bigquery/prior-failed-attempts/](evidence/bigquery/README.md#4-prior-failed-attempts-register-not-presented-as-acceptance) and retained in full inside the cumulative campaign ledger.

## BigQuery SQL Precision & Incremental Correctness (P0-02, P0-03)

`bigquery_dbt/` preserves identical financial semantics to `dbt/` while satisfying BigQuery GoogleSQL requirements:

1. **Zero parameterized decimal `CAST` expressions & zero double rounding:** BigQuery rejects `CAST(x AS DECIMAL(p, s))` / `NUMERIC(p, s)` and truncates/rounds intermediate `NUMERIC` division to 9 decimal places (which double-rounds boundary fractions such as `1/31`: `0.0322580645... -> 0.032258065 -> 0.03225807` instead of contractual `0.03225806`). All division and scaling macros (`cents_to_dollars`, `cast_numeric_scale`, `ratio_decimal`, `annualized_cents`) perform intermediate arithmetic in 38-scale `BIGNUMERIC` followed by a **single** contractual `ROUND(..., 2)` / `ROUND(..., 8)` cast to `NUMERIC` (BigQuery `ROUND` on `BIGNUMERIC`/`NUMERIC` uses half-away-from-zero financial rounding). `mart_metric_values` emits pre-rounded values without re-rounding, and null numeric columns use `CAST(NULL AS NUMERIC)`.
2. **Date arithmetic & key casting:** `add_days` compiles to `date_add(column, interval N day)`; key casting uses `{{ dbt.type_string() }}`.
3. **Symmetric deletion-aware change detection across BOTH Arm A and Arm B (`_rmp_opportunity_keys`):** Before applying late or deletion corrections, the runner materializes an exact 9-column snapshot of `stg_opportunities` (`event_id`, `opportunity_id`, `account_id`, `created_date`, `effective_date`, `stage`, `amount_cents`, `origin`, `ingest_seq`) for **both** Arm A (`*_build._rmp_opportunity_keys`) and Arm B (`*_opt._rmp_opportunity_keys`). Both `fct_opportunity_daily` (Arm A & Arm B) and selective `mart_pipeline` (Arm B) discover changed opportunities and accounts via symmetric `EXCEPT DISTINCT` between current `stg_opportunities` and `_rmp_opportunity_keys`—correctly handling forward-date moves beyond `period_end`, disappearing opportunities, partial event deletions (e.g., deleting `E11` from `O6` with zero new `ingest_seq` rows), deletion-only corrections, account reassignments, and repeated idempotent replays.

## Least-Privilege Authorized View, Staging & Telemetry (P0-04)

No `Owner` execution, no downloadable Service Account JSON keys, no project-wide `dataOwner`/`resourceViewer`/`bigquery.user`, and zero Terraform dataset IAM/access conflicts:

| Principal | Exact Scope | Required Verification |
|---|---|---|
| `rmp-bq-<run>-loader` | `roles/storage.objectUser` on staging bucket only; `roles/bigquery.dataEditor` on `*_raw` only; `roles/bigquery.jobUser` + `rmpBqOwnJobs_<run>` custom role | Uploads staged CSVs & runs \$0 batch loads; denied `*_build` and `*_publish` |
| `rmp-bq-<run>-builder` | `roles/bigquery.dataViewer` on `*_raw`; `roles/bigquery.dataOwner` on `*_build`, `*_opt`, `*_full`; `OWNER` on `*_publish` via `google_bigquery_dataset_access`; `roles/bigquery.jobUser` + `rmpBqOwnJobs_<run>` | Runs dbt (`query-comment` `job-label: true`), DML-promotes `*_publish.published_metric_values`, applies RLS; denied `*_raw` writes and GCS staging |
| `rmp-bq-<run>-north` | `roles/bigquery.dataViewer` on `*_consumer` ONLY + Row-Access Policy `region = 'North'` on `*_publish` + `roles/bigquery.jobUser` + `rmpBqOwnJobs_<run>` | Allowed `*_consumer.v_published_metric_values` (**North rows only**); **403 denied** on direct `*_publish.published_metric_values`, `*_raw`, `*_build`, DML, and GCS |
| `rmp-bq-<run>-exec` | `roles/bigquery.dataViewer` on `*_consumer` ONLY + Row-Access Policy `TRUE` on `*_publish` + `roles/bigquery.jobUser` + `rmpBqOwnJobs_<run>` | Allowed `*_consumer.v_published_metric_values` (all regions matching independent DuckDB oracle); **403 denied** on direct `*_publish.published_metric_values`, `*_raw`, `*_build`, DML, and GCS |

- **Zero Terraform IAM/Access Conflict on `*_publish`:** `*_publish` manages all access exclusively through `google_bigquery_dataset_access` (both `builder_publish_owner` and `authorized_consumer_view`), never mixing `google_bigquery_dataset_iam_member` on the same dataset.
- **Narrow Own-Job Telemetry & dbt Query-Comment Job Labeling:** Custom project role `rmpBqOwnJobs_<run_id>` grants **only** `bigquery.jobs.get`, `bigquery.jobs.list`, and `bigquery.jobs.update` so each principal can query its own `INFORMATION_SCHEMA.JOBS_BY_USER` rows and cancel its own jobs without project-wide `roles/bigquery.user` or `resourceViewer`. `bigquery_dbt/dbt_project.yml` configures pinned `dbt-bigquery==1.9.2` `query-comment` with `job-label: true` reading `RMP_BQ_RUN_ID` and `RMP_BQ_PHASE` so every dbt model, pre-hook, and test job carries provider `run_id` and `phase` labels.

## Budget Enforcement, Submission Guard, Preflight Binding & Teardown (P0-01, P0-06)

- **ONE Authoritative Campaign Ledger (`ExpenditureLedger`):** Persisted at a single project-scoped path outside per-run output directories (`.local/bigquery-campaign-state/campaign-ledger-<project_hash>.json`, rejecting symlinks) with cross-process exclusive file locking (`msvcrt.locking` on Windows / `fcntl.flock` on POSIX). Neither `verify_bigquery.py execute` nor `bigquery_guard` accepts `--ledger` overrides. Separate output directories, retries, Gate 3 (CA\$1.00 cumulative), and Gate 4 (CA\$15.00 cumulative) share one authoritative ledger. Duplicate profile selections are rejected.
- **Billable Job-Submission Boundary Guard (`BigQuerySubmissionGuard`):** Every Python query and every dbt build (invoked via `python -m revenue_platform.bigquery_guard`) is intercepted at the actual `google.cloud.bigquery.Client` submission boundary (`query`, `query_and_wait`, `create_job`, and `QueryJob.result`). Automatic SDK retries are forcibly disabled (`retry=None, job_retry=None`), every individual billable job (including any 56th job) acquires a pre-submission reservation before hitting BigQuery, and ANY individual run, Gate 3, cumulative campaign, or per-phase job-cap breach immediately halts the campaign ledger (`ledger_halted = true`) and aborts execution before submission.
- **Cryptographic Preflight & Teardown Authorization Binding:** `scripts/preflight_bigquery.py` requires the approved `plan_sha256` in every passing preflight report (blocking without `--plan`), checks permission-denied / 403 / auth markers **before** `not found` (`AMBIGUOUS`), and seals `binding` (`project_hash`, `run_id`, `location`, `plan_sha256`) under `preflight_sha256`. `scripts/teardown_bigquery.py` verifies both plan digest integrity and `run-intent.json` campaign binding (`verify_teardown_authorization()`) BEFORE any destructive action.
- **Independent Provider Job-Termination Audit:** `scripts/check_bigquery_teardown.py` accepts no caller-supplied job counts; it verifies plan/run-intent binding, independently queries BigQuery `list_jobs(all_users=True)` (`RUNNING`/`PENDING`) and `get_job()` across every recorded job ID (failing closed with `PermissionError` on 403), verifies 404 across all 6 datasets, 1 bucket, 4 service accounts, and custom role deletion, and seals `provider_observations` + `run_intent_sha256` under `teardown_audit_sha256`.

## Independent Evidence Integrity & Phase-Bound Completeness (P0-05)

- **Independent Exact-Cent DuckDB Oracle (Zero Floating-Point Tolerance):** BigQuery outputs are compared with strict zero-tolerance `Decimal` equality against an **independent local DuckDB execution of untouched `dbt/`** (`oracle_engine = "duckdb_untouched_dbt"`), never against BigQuery itself. Monetary references are derived directly from DuckDB's cent-grain tables (`mart_pipeline`, `mart_flows`, `mart_arr`) using exact `Decimal(cents) / Decimal("100")` arithmetic, and any sub-micro-cent drift in untouched DuckDB's published `mart_metric_values` is verified deterministically against DuckDB's `CAST(CAST(exact_cents AS DOUBLE)/100.0 AS DECIMAL(18,8))` output (catching DuckDB's `DOUBLE` promotion at `$150M+` Enterprise and `$568M+` Stress scales without introducing any generic epsilon tolerance).
- **Provider Billing Compatibility:** Verified metadata-only Row-Access Policy DDL (`CREATE/DROP_ROW_ACCESS_POLICY`, 0 bytes processed, 0 slot ms), legitimate BigQuery LOAD jobs, and denied negative-probe jobs are reconciled explicitly. Where BigQuery intentionally redacts billing statistics on RLS-protected reader queries, `scripts/verify_bigquery.py` inspects owner-visible BigQuery job metadata (`jobs.get`, explicitly distinct from Cloud Audit Logs) and retains 100% of the pre-authorized query reservation as conservative expenditure exposure—never inferring zero bytes.
- `Decimal` and `date`/`datetime` values are serialized without lossy `float` coercion.
- `scripts/export_bigquery_evidence.py` binds every dbt build to its exact phase, settled `reservation_ids`, all 45 `node_job_bindings` (15 models + 30 tests, rejecting any missing `job_id`), provider job inventory, and execution outcome; rejects reuse of the same provider `job_id` across unrelated phases or pruning probes; explicitly distinguishes legitimate non-query operations (`LOAD`, `gcs_upload`, `bq_rls_policy_ddl`, denied probes) from missing query evidence; and independently verifies `run-intent.json`, `teardown_audit_sha256`, `provider_observations`, and recomputed run/Gate-3/cumulative CAD ceilings.

## Offline Verification & Reproducible Execution

```text
# Offline BigQuery regression (47 tests) & preservation checks (187 preserved checks, 0 cloud calls)
python -m pytest tests/test_bigquery_controls.py tests/test_bigquery_parity.py tests/test_bigquery_acceptance.py -v
python scripts/check_bigquery_preservation.py
python scripts/check_package.py
python scripts/check_performance.py

# Generate an offline SHA-256-sealed execution plan (0 cloud calls)
python scripts/verify_bigquery.py plan --project <gcp-project-id> --run-id <run-id> --profiles enterprise --location us-central1 --max-cad 1.50 --output .local/plan.json
```
