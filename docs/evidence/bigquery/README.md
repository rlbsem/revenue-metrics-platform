# Native BigQuery Scale Acceptance Evidence

Executed natively on Google Cloud BigQuery (`us-central1`, un-upgraded Free Trial welcome credits only) on December 26, 2026. All three profiles—**Fixture (`g3fix03`)**, **Enterprise (`g4ent02`, 12.47M fact rows)**, and **Stress (`g4str02`, 37.38M fact rows)**—passed end-to-end financial parity, incremental reconciliation, idempotent replay, partition/clustering pruning, Authorized View + Row-Level Security enforcement, complete provider job telemetry reconciliation, and independently verified zero-residual 404 teardown.

> **Important distinctions:**
> - **Synthetic USD commercial figures vs. real cloud spend:** All commercial metrics (e.g., USD $754.39M Enterprise ARR, USD $2.26B Stress ARR) are deterministic synthetic test magnitudes, completely separate from actual Google Cloud expenditure (reported in conservative CAD).
> - **Confirmed billed bytes vs. conservative reservations:** BigQuery confirmed query billing (`INFORMATION_SCHEMA.JOBS_BY_USER`) is reported separately from conservative retained reservations (BigQuery RLS billing-redacted authorized reader queries and one held `g3fix02` Row-Access Policy DDL reservation) and non-query storage reserves (accounting for 48h time travel + 7d fail-safe = 9-day physical retention and 0s GCS soft-delete, before Always Free allowances). Owner BigQuery `jobs.get` metadata inspection is explicitly distinct from Cloud Audit Logs.
> - **Prior failed attempts preserved transparently:** Three earlier fail-closed attempts (`g3fix01`, `g3fix02`, `g4ent01`) are preserved in [prior-failed-attempts/](prior-failed-attempts/g3fix01/teardown-audit.json) and retained in full inside the cumulative campaign ledger. They are **not** presented as passed acceptance.
> - **Historical preservation:** Original DuckDB (`dbt/`), Snowflake (`docs/evidence/snowflake/`), and local performance (`docs/evidence/performance/`) implementations and archived evidence remain byte-for-byte unchanged.

Machine-readable consolidated summary: [campaign-summary.json](campaign-summary.json).

---

## 1. Passed Native BigQuery Acceptance Runs

| Tier | Run ID | Scale (`fct_opportunity_daily` / `mart_pipeline`) | dbt Builds (6 × 15m/30t) | 15-Model Parity | Exact-Cent DuckDB Oracle | RBAC/RLS Probes | Provider Jobs Reconciled | Teardown (`404` / `0` active) | Artifacts |
|---|---|---:|---:|---|---|---|---|---|---|
| **Fixture (Gate 3)** | `g3fix03` | `362` / `295` | 90/90 · 180/180 | 15/15 exact | 24/24 exact (`0` drift) | 4 pos / 14 neg | `510 / 510` | `zero_residual_confirmed: true` | [fixture/](fixture/artifact-sha256.json) |
| **Enterprise (Gate 4A)** | `g4ent02` | `12,470,664` / `5,395,893` | 90/90 · 180/180 | 15/15 exact | 36/36 exact (`0` drift) | 4 pos / 14 neg | `528 / 528` | `zero_residual_confirmed: true` | [enterprise/](enterprise/artifact-sha256.json) |
| **Stress (Gate 4B)** | `g4str02` | `37,375,442` / `16,188,545` | 90/90 · 180/180 | 15/15 exact | 36/36 exact (`0` drift) | 4 pos / 14 neg | `528 / 528` | `zero_residual_confirmed: true` | [stress/](stress/artifact-sha256.json) |

### Exact Financial Precision & Independent Oracle Proof

All BigQuery monetary and ratio calculations execute in 38-scale `BIGNUMERIC` with a single contractual `ROUND` (eliminating parameterized decimal casts and intermediate `NUMERIC` double rounding). BigQuery outputs are verified with **strict zero-tolerance `Decimal` equality** against an independent local DuckDB execution of untouched `dbt/` whose monetary reference is derived directly from DuckDB's cent-grain tables (`mart_pipeline`, `mart_flows`, `mart_arr`).

At Enterprise and Stress monetary magnitudes, untouched DuckDB's `mart_metric_values` (`arr / 100.0`, `bookings / 100.0`, `invoiced / 100.0`) silently promoted `DECIMAL(38,2)/100.0` and large `HUGEINT/100.0` expressions to IEEE-754 `DOUBLE`, producing deterministic sub-micro-cent artifacts (`+0.00000002` USD on 3 Enterprise regional `period_end_arr` rows; `+0.00000008` USD on Stress `net_bookings:ALL` and `net_invoiced:ALL`). Native BigQuery `BIGNUMERIC` matched the exact cent totals with zero drift across all 36 metric rows on both Enterprise and Stress (`mismatches: 0`, `zero_tolerance_enforced: true`, zero generic floating-point epsilon).

| Synthetic USD Metric (`ALL`) | Enterprise (`g4ent02`, 60k accounts) | Stress (`g4str02`, 180k accounts) | BigQuery vs. Exact-Cent Oracle Drift |
|---|---:|---:|---:|
| `period_end_arr` | `$754,389,953.40` | `$2,262,648,315.60` | `0` |
| `open_pipeline` | `$222,336,753.02` | `$664,671,352.97` | `0` |
| `net_bookings` | `$197,458,588.59` | `$587,172,001.70` | `0` |
| `net_invoiced` | `$189,422,794.55` | `$568,221,198.58` | `0` |
| `cash_received` | `$174,611,954.38` | `$526,680,697.79` | `0` |
| `cohort_win_rate` (8-decimal ratio) | `0.18669806` (`15,700 / 84,093`) | `0.18580729` (`46,892 / 252,369`) | `0` |

---

## 2. Enterprise vs. Stress Measured Native BigQuery Performance

Across a **3.00×** data increase (`60,000 → 180,000` accounts; `12.47M → 37.38M` `fct_opportunity_daily` rows; `5.40M → 16.19M` `mart_pipeline` rows; `901 → 2,713` late correction rows):

### A. Build Latency & Billed Bytes (6 dbt Builds per Tier, `dbt_threads = 1`)

| Build Phase | Enterprise (`g4ent02`) | Stress (`g4str02`) | Scaling Ratio (3.00× Rows) |
|---|---:|---:|---:|
| `arm_a_initial` (unoptimized full) | `88.50s` · `1.997 GiB` | `113.38s` · `5.490 GiB` | **1.28× time** · **2.75× bytes** |
| `arm_b_initial` (partitioned/clustered full) | `93.19s` · `1.655 GiB` | `114.15s` · `4.383 GiB` | **1.22× time** · **2.65× bytes** |
| `arm_a_incremental` (unoptimized +late rows) | `94.24s` · `4.569 GiB` | `124.52s` · `13.198 GiB` | **1.32× time** · **2.89× bytes** |
| `arm_b_incremental` (selective MERGE +late rows) | `106.20s` · `4.302 GiB` | `141.52s` · `12.311 GiB` | **1.33× time** · **2.86× bytes** |
| `arm_b_replay` (idempotent replay) | `96.57s` · `3.402 GiB` | `127.82s` · `9.614 GiB` | **1.32× time** · **2.83× bytes** |
| `independent_full` (clean full rebuild) | `86.91s` · `1.997 GiB` | `109.87s` · `5.490 GiB` | **1.26× time** · **2.75× bytes** |
| **Total Run Telemetry** | `4,353,653 slot_ms` · `0 B` spill | `9,661,744 slot_ms` · `0 B` spill | **2.22× slot_ms** · **`0 B` spill** |

### B. Uncached Partition Pruning & Clustering Probes (`use_query_cache = false`)

| Analytical Probe | Enterprise (`g4ent02`, Unopt → Opt) | Stress (`g4str02`, Unopt → Opt) |
|---|---|---|
| `period_end_pipeline_snapshot` (`mart_pipeline`, 1 day) | `119.79 → 1.33 MB` proc (**-98.89%**); `120.59 → 10.49 MB` billed (**-91.30%**); `246 → 46 slot_ms` | `359.39 → 4.00 MB` proc (**-98.89%**); `359.66 → 10.49 MB` billed (**-97.08%**); `472 → 28 slot_ms` (**-94.1%**) |
| `seven_day_window_pipeline` (`mart_pipeline`, 7 days) | `119.79 → 9.32 MB` proc (**-92.22%**); `120.59 → 10.49 MB` billed (**-91.30%**); `286 → 89 slot_ms` | `359.39 → 27.97 MB` proc (**-92.22%**); `359.66 → 28.31 MB` billed (**-92.13%**); `477 → 148 slot_ms` (**-69.0%**) |
| `single_account_opportunity_history` (`fct_opportunity_daily`, `A000200`) | `379.57 → 313.26 MB` proc (**-17.47%**); `379.58 → 313.52 MB` billed (**-17.40%**); `618 → 2,572 slot_ms` | `1,137.58 → 538.57 MB` proc (**-52.66%**); `1,137.70 → 538.97 MB` billed (**-52.63%**); `5,485 → 2,975 slot_ms` (**-45.8%**) |

**Measured Tradeoffs:** Daily partitioning + clustering delivered massive read-side savings (**-98.89%** processed bytes on single-day snapshots; clustering reduction on `fct_opportunity_daily` jumped from **-17.40%** at Enterprise to **-52.63%** at Stress once per-partition storage exceeded BigQuery's multi-block clustering threshold). On incremental writes, selective `mart_pipeline` MERGE reduced billed bytes by **5.8%–6.7%** (`287 MB` Enterprise, `953 MB` Stress) at a `+12.0s` to `+17.0s` MERGE/pre-hook wall-time tradeoff—corroborating the controlled local DuckDB finding rather than making an unverified optimization claim.

---

## 3. Cumulative Campaign Expenditure Accounting (Unchanged CA$15.00 Ceiling)

All 6 runs (3 passed + 3 prior failed attempts) share ONE authoritative project-scoped ledger (`within_budget: true`, `ledger_halted: false`, `active_reservations: {}`). Prices use conservative list rates (**US$6.25/TiB**, **1.45 CAD/USD**) **before** Always Free allowances.

| Run ID | Profile & Outcome | Confirmed Billed Query Bytes / CAD | Conservative RLS-Redacted / Held Bytes / CAD | Non-Query Reserve (Actual Est.) | Total Ledger Exposure |
|---|---|---:|---:|---:|---:|
| `g3fix01` | Fixture — **FAILED** (telemetry lag) | `775,946,240 B` / `CA$0.0064` | `0 B` / `CA$0.0000` | `CA$0.10` (`CA$0.0000`) | `CA$0.1064` |
| `g3fix02` | Fixture — **FAILED** (RLS DDL metadata) | `6,952,058,880 B` / `CA$0.0573` | `100,000,000 B` held / `CA$0.0008` | `CA$0.10` (`CA$0.0000`) | `CA$0.1581` |
| `g3fix03` | Fixture — **PASSED** (Gate 3) | `7,077,888,000 B` / `CA$0.0583` | `200,000,000 B` RLS / `CA$0.0016` | `CA$0.10` (`CA$0.0004`) | `CA$0.1600` |
| `g4ent01` | Enterprise — **FAILED** (DuckDB `DOUBLE` oracle) | `34,880,880,640 B` / `CA$0.2875` | `10,000,000,000 B` RLS / `CA$0.0824` | `CA$0.45` (`CA$0.0568`) | `CA$0.8199` |
| `g4ent02` | Enterprise — **PASSED** (Gate 4A) | `34,939,600,896 B` / `CA$0.2880` | `10,000,000,000 B` RLS / `CA$0.0824` | `CA$0.45` (`CA$0.0568`) | `CA$0.8204` |
| `g4str02` | Stress — **PASSED** (Gate 4B) | `98,106,867,712 B` / `CA$0.8086` | `30,000,000,000 B` RLS / `CA$0.2473` | `CA$1.05` (`CA$0.1745`) | `CA$2.1059` |
| **Campaign Total** | **3 PASSED · 3 prior FAILED preserved** | **`182,733,242,368 B` / `CA$1.5061`** | **`50,300,000,000 B` / `CA$0.4146`** | **`CA$2.25` (`CA$0.2885`)** | **`CA$4.1707` / `CA$15.00`** |

- **Gate 3 Cumulative Exposure (`g3fix01`–`g3fix03`):** `CA$0.4245` / `CA$1.00` ceiling.
- **Total Campaign Exposure (`6` runs):** `CA$4.1707` / `CA$15.00` ceiling (**27.8%** used; **CA$10.8293** remaining). Actual pre-Free-Tier confirmed query + 9-day storage spend across all 6 runs was **CA$1.7946**.

---

## 4. Prior Failed Attempts Register (Not Presented as Acceptance)

All three unsuccessful runs failed closed as designed, retained 100% of their expenditure in the cumulative ledger without reset, and completed independently verified zero-residual 404 teardowns before any subsequent run was authorized:

| Run ID | Profile | Run Status | Zero-Residual Teardown Proof | Root Cause & Scoped Resolution |
|---|---|---|---|---|
| `g3fix01` | Fixture | `failed` (not accepted) | [teardown-audit.json](prior-failed-attempts/g3fix01/teardown-audit.json) (`55/55` jobs `DONE`) | BigQuery `JOBS_BY_USER` ~1s propagation lag during `arm_a_initial`; added bounded ledger-accounted polling (`g3fix02`). |
| `g3fix02` | Fixture | `halted_budget_breach` (not accepted) | [teardown-audit.json](prior-failed-attempts/g3fix02/teardown-audit.json) (`487/487` jobs `DONE`) | Metadata-only `CREATE ROW ACCESS POLICY ... FILTER USING (TRUE)` omitted `totalBytesBilled` (100 MB held); added verified RLS DDL & RLS-redacted reader handling (`g3fix03`). |
| `g4ent01` | Enterprise | `failed` (not accepted) | [teardown-audit.json](prior-failed-attempts/g4ent01/teardown-audit.json) (`524/524` jobs `DONE`) | Untouched DuckDB `DECIMAL(38,2)/100.0 -> DOUBLE` artifact (`+0.00000002` USD on 3 regional ARR rows) while BigQuery was exact; derived exact-cent DuckDB oracle reference with deterministic `DOUBLE` auditing (`g4ent02`). |

---

## 5. Security, Provenance & Reproducibility

- **Least-Privilege Verification:** Every passed run provisioned 4 ephemeral Service Accounts (`loader`, `builder`, `regional_reader`, `exec_reader`), a narrow custom own-job telemetry role (`rmpBqOwnJobs_<run_id>`), zero downloadable SA keys, an Authorized View (`*_consumer.v_published_metric_values` → `*_publish.published_metric_values`), and Row-Access Policies (`North` vs `TRUE`), passing all **4 positive** and **14 negative** (`11` BigQuery `Forbidden` + `3` GCS `Forbidden`) probes.
- **Sanitization & SHA-256 Seals:** Every exported bundle (`fixture/`, `enterprise/`, `stress/`) contains `acceptance.json`, `jobs-telemetry.json`, `expenditure-ledger.json`, `teardown-audit.json`, and `artifact-sha256.json` with project IDs, owner emails, and local paths redacted and SHA-256 provenance recorded in [campaign-summary.json](campaign-summary.json).
- **Reproduce offline verification (zero cloud spend):** See [docs/bigquery.md](../../bigquery.md) for offline regression, preservation, and plan-generation commands.
